package scheduledrun

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"testing"
	"time"

	a2atype "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/types"

	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	sessionsvc "github.com/kagent-dev/kagent/go/core/internal/service/session"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
)

type controllerTestStore struct {
	controllerStore
	session *apiv1.Session
}

func (s controllerTestStore) GetSession(context.Context, string, string) (*apiv1.Session, error) {
	if s.session == nil {
		return nil, database.ErrNotFound
	}
	return s.session, nil
}

type controllerTestCleanup struct {
	controllerWorkflow
	a2asrv.RequestHandler
	task             *a2atype.Task
	canceledTask     *a2atype.Task
	err              error
	deletes, expires int
}

func (c *controllerTestCleanup) Delete(_ context.Context, session *apiv1.Session, _ bool) (*apiv1.Session, error) {
	c.deletes++
	return session, c.err
}

func (c *controllerTestCleanup) CancelTask(_ context.Context, request *a2atype.CancelTaskRequest) (*a2atype.Task, error) {
	c.expires++
	if c.err != nil {
		return nil, c.err
	}
	if c.canceledTask != nil {
		return c.canceledTask, nil
	}
	if c.task != nil {
		return c.task, nil
	}
	now := time.Now()
	return &a2atype.Task{ID: request.ID, Status: a2atype.TaskStatus{State: a2atype.TaskStateCanceled, Timestamp: &now}}, nil
}

func (c *controllerTestCleanup) GetTask(context.Context, *a2atype.GetTaskRequest) (*a2atype.Task, error) {
	if c.task != nil {
		return c.task, nil
	}
	return nil, a2atype.ErrTaskNotFound
}

func (c *controllerTestCleanup) Suspend(_ context.Context, session *apiv1.Session) (*apiv1.Session, error) {
	c.expires++
	return session, c.err
}

func TestControllerRecoversCleanupWithoutReplacingSession(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state apiv1.RuntimeState
	}{
		{"creating timeout", apiv1.RuntimeState_RUNTIME_STATE_CREATING},
		{"running timeout", apiv1.RuntimeState_RUNTIME_STATE_READY},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deadline := time.Now().Add(-time.Minute)
			execution := &apiv1.ScheduledRunExecution{Id: "execution", SessionId: "original", TaskId: "original-task", State: apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_PENDING, Deadline: timestamppb.New(deadline)}
			store := controllerTestStore{session: &apiv1.Session{Id: "original", State: tc.state}}
			cleanup := &controllerTestCleanup{err: errors.New("Substrate unavailable")}
			controller := NewController(store, cleanup, cleanup, time.Second)
			require.Error(t, controller.reconcile(t.Context(), database.LeasedScheduledRunExecution{Execution: execution}))
			require.Equal(t, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_PENDING, execution.State)
			cleanup.err = nil
			require.NoError(t, controller.reconcile(t.Context(), database.LeasedScheduledRunExecution{Execution: execution}))
			require.Equal(t, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT, execution.State)
			require.Equal(t, "original", execution.SessionId)
			require.Equal(t, 2, cleanup.deletes+cleanup.expires)
		})
	}
	// No reserve method is supplied: a missing historical session must never
	// call it, even when the execution was still PENDING when deletion happened.
	execution := &apiv1.ScheduledRunExecution{Id: "execution", SessionId: "deleted", Deadline: timestamppb.New(time.Now().Add(time.Minute))}
	require.NoError(t, NewController(controllerTestStore{}, nil, nil, time.Second).reconcile(t.Context(), database.LeasedScheduledRunExecution{Execution: execution}))
	require.Equal(t, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_FAILED, execution.State)
	require.Equal(t, "deleted", execution.SessionId)
}

func TestControllerKeepsCompletedOutcomeAfterDeadline(t *testing.T) {
	completedAt := time.Now().Add(-2 * time.Minute)
	execution := &apiv1.ScheduledRunExecution{Id: "execution", SessionId: "original", TaskId: "original-task", Deadline: timestamppb.New(completedAt.Add(time.Minute))}
	store := controllerTestStore{session: &apiv1.Session{Id: "original"}}
	gateway := &controllerTestCleanup{task: &a2atype.Task{ID: "original-task", Status: a2atype.TaskStatus{State: a2atype.TaskStateCompleted, Timestamp: &completedAt}}}
	require.NoError(t, NewController(store, nil, gateway, time.Second).reconcile(t.Context(), database.LeasedScheduledRunExecution{Execution: execution}))
	require.Equal(t, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_SUCCEEDED, execution.State)
}

func TestControllerDeadlineCancellationOutcome(t *testing.T) {
	deadline := time.Now().Add(-time.Minute)
	before := deadline.Add(-time.Second)
	after := deadline.Add(time.Second)
	for _, tc := range []struct {
		name      string
		state     a2atype.TaskState
		timestamp *time.Time
		want      apiv1.ScheduledRunExecutionState
	}{
		{"canceled with a slow runtime clock", a2atype.TaskStateCanceled, &before, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT},
		{"canceled at deadline", a2atype.TaskStateCanceled, &deadline, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT},
		{"canceled after deadline", a2atype.TaskStateCanceled, &after, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT},
		{"canceled without timestamp", a2atype.TaskStateCanceled, nil, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT},
		{"completed before cancellation", a2atype.TaskStateCompleted, &before, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_SUCCEEDED},
		{"completed after deadline", a2atype.TaskStateCompleted, &after, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			execution := &apiv1.ScheduledRunExecution{Id: "execution", SessionId: "original", TaskId: "original-task", Deadline: timestamppb.New(deadline)}
			store := controllerTestStore{session: &apiv1.Session{Id: "original"}}
			gateway := &controllerTestCleanup{
				task:         &a2atype.Task{ID: "original-task", Status: a2atype.TaskStatus{State: a2atype.TaskStateWorking}},
				canceledTask: &a2atype.Task{ID: "original-task", Status: a2atype.TaskStatus{State: tc.state, Timestamp: tc.timestamp}},
			}
			require.NoError(t, NewController(store, nil, gateway, time.Second).reconcile(t.Context(), database.LeasedScheduledRunExecution{Execution: execution}))
			require.Equal(t, 1, gateway.expires)
			require.Equal(t, tc.want, execution.State)
		})
	}
}

type taskLookupGateway struct {
	a2asrv.RequestHandler
	getTask   func(*a2atype.GetTaskRequest) (*a2atype.Task, error)
	listTasks func(*a2atype.ListTasksRequest) (*a2atype.ListTasksResponse, error)
}

func (g taskLookupGateway) GetTask(_ context.Context, request *a2atype.GetTaskRequest) (*a2atype.Task, error) {
	return g.getTask(request)
}

func (g taskLookupGateway) ListTasks(_ context.Context, request *a2atype.ListTasksRequest) (*a2atype.ListTasksResponse, error) {
	return g.listTasks(request)
}

func TestExecutionTaskUsesLinkedIdentity(t *testing.T) {
	task := &a2atype.Task{ID: "original-task"}
	lookupErr := errors.New("task lookup unavailable")
	for _, tc := range []struct {
		name    string
		task    *a2atype.Task
		err     error
		wantErr error
	}{
		{name: "found", task: task},
		{name: "missing", err: a2atype.ErrTaskNotFound},
		{name: "lookup failure", err: lookupErr, wantErr: lookupErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			gateway := taskLookupGateway{getTask: func(request *a2atype.GetTaskRequest) (*a2atype.Task, error) {
				calls++
				require.Equal(t, task.ID, request.ID)
				require.NotNil(t, request.HistoryLength)
				require.Zero(t, *request.HistoryLength)
				return tc.task, tc.err
			}}
			// ListTasks is deliberately absent: linked tasks, including missing
			// ones, must never fall back to scanning for a different identity.
			execution := &apiv1.ScheduledRunExecution{Id: "execution", TaskId: string(task.ID)}
			got, err := NewController(nil, nil, gateway, time.Second).executionTask(t.Context(), execution)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.task, got)
			require.Equal(t, 1, calls)
			require.Equal(t, string(task.ID), execution.GetTaskId())
		})
	}
}

func TestExecutionTaskRecoversUnlinkedIdentity(t *testing.T) {
	task := &a2atype.Task{ID: "recovered-task", History: []*a2atype.Message{{ID: "scheduled-run/execution"}}}
	lookupErr := errors.New("history lookup unavailable")
	for _, tc := range []struct {
		name string
		task *a2atype.Task
		err  error
	}{
		{name: "found on later page", task: task},
		{name: "missing"},
		{name: "lookup failure", err: lookupErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			gateway := taskLookupGateway{listTasks: func(request *a2atype.ListTasksRequest) (*a2atype.ListTasksResponse, error) {
				calls++
				require.Equal(t, 100, request.PageSize)
				require.Nil(t, request.HistoryLength)
				if calls == 1 {
					require.Empty(t, request.PageToken)
					return &a2atype.ListTasksResponse{
						Tasks:         []*a2atype.Task{{ID: "other-task", History: []*a2atype.Message{{ID: "scheduled-run/other-execution"}}}},
						NextPageToken: "next-page",
					}, nil
				}
				require.Equal(t, "next-page", request.PageToken)
				if tc.err != nil {
					return nil, tc.err
				}
				page := &a2atype.ListTasksResponse{}
				if tc.task != nil {
					page.Tasks = []*a2atype.Task{tc.task}
				}
				return page, nil
			}}
			execution := &apiv1.ScheduledRunExecution{Id: "execution"}
			got, err := NewController(nil, nil, gateway, time.Second).executionTask(t.Context(), execution)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.task, got)
			require.Equal(t, 2, calls)
		})
	}
}

func TestControllerDoesNotRepeatAnUncertainDispatch(t *testing.T) {
	execution := &apiv1.ScheduledRunExecution{
		Id: "execution", SessionId: "session",
		State:    apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_RUNNING,
		Deadline: timestamppb.New(time.Now().Add(time.Minute)),
	}
	store := controllerTestStore{session: &apiv1.Session{
		Id: "session", State: apiv1.RuntimeState_RUNTIME_STATE_READY,
		Operation: apiv1.RuntimeOperation_RUNTIME_OPERATION_NONE,
	}}
	reads := 0
	gateway := taskLookupGateway{listTasks: func(*a2atype.ListTasksRequest) (*a2atype.ListTasksResponse, error) {
		reads++
		return &a2atype.ListTasksResponse{}, nil
	}}
	// Neither dispatch nor workflow methods are supplied: even an empty history
	// after a lost response must never trigger another send.
	controller := NewController(store, nil, gateway, time.Second)
	require.NoError(t, controller.reconcile(t.Context(), database.LeasedScheduledRunExecution{Execution: execution}))
	require.Equal(t, 1, reads)
	require.Empty(t, execution.TaskId)
	require.Equal(t, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_RUNNING, execution.State)
}

// This policy grants only the Session operations exercised by durable dispatch.
// It recognizes the in-process session type, never a human claim or stored owner.
type controllerSessionPolicy struct{ calls []auth.Verb }

func (p *controllerSessionPolicy) Check(ctx context.Context, principal auth.Principal, verb auth.Verb, resource auth.Resource) error {
	identity, _ := auth.AuthSessionFrom(ctx)
	if _, ok := identity.(auth.ControlPlaneSession); !ok {
		return errors.New("internal identity required")
	}
	if principal.ID != "" || len(principal.Claims) != 0 || resource.Type != "Session" || (verb != auth.VerbGet && verb != auth.VerbCreate && verb != auth.VerbUpdate) {
		return errors.New("operation denied")
	}
	p.calls = append(p.calls, verb)
	return nil
}

type scopedControllerStore struct {
	*database.Client
	session  *apiv1.Session
	leased   bool
	reserved bool
}

func (s *scopedControllerStore) LeaseScheduledRunExecutions(context.Context, int) ([]database.LeasedScheduledRunExecution, error) {
	if s.leased {
		return nil, nil
	}
	s.leased = true
	return []database.LeasedScheduledRunExecution{{Execution: &apiv1.ScheduledRunExecution{Id: "execution", Creator: "owner", SessionId: s.session.Id, Deadline: timestamppb.New(time.Now().Add(time.Minute))}}}, nil
}
func (s *scopedControllerStore) GetSession(_ context.Context, id, owner string) (*apiv1.Session, error) {
	if id != s.session.Id || owner != "owner" {
		return nil, database.ErrNotFound
	}
	return s.session, nil
}
func (s *scopedControllerStore) GetSessionByID(_ context.Context, id string) (*apiv1.Session, error) {
	if id != s.session.Id {
		return nil, database.ErrNotFound
	}
	return s.session, nil
}
func (s *scopedControllerStore) ListAgentTasks(context.Context, []string, string, a2atype.TaskState, *time.Time, int, *int) ([]*a2atype.Task, int, error) {
	return nil, 0, nil
}
func (s *scopedControllerStore) ReserveSessionDispatch(context.Context, string, uuid.UUID, string) error {
	s.reserved = true
	return nil
}
func (*scopedControllerStore) ClaimScheduledRunDispatch(context.Context, database.ScheduledRunExecutionLease) error {
	return nil
}
func (*scopedControllerStore) UpdateScheduledRunExecution(context.Context, database.ScheduledRunExecutionLease, database.ScheduledRunExecutionProgress) error {
	return nil
}

type scopedControllerGateway struct {
	a2asrv.RequestHandler
	interactions *sessionsvc.InteractionService
	cancel       context.CancelFunc
	agent        types.NamespacedName
}

func (g scopedControllerGateway) ListTasks(ctx context.Context, request *a2atype.ListTasksRequest) (*a2atype.ListTasksResponse, error) {
	return g.interactions.ListTasks(ctx, g.agent, request)
}
func (g scopedControllerGateway) SendStreamingMessage(ctx context.Context, request *a2atype.SendMessageRequest) iter.Seq2[a2atype.Event, error] {
	return func(yield func(a2atype.Event, error) bool) {
		_, err := g.interactions.PrepareSend(ctx, g.agent, request)
		g.cancel()
		yield(&a2atype.Task{ID: "task", Status: a2atype.TaskStatus{State: a2atype.TaskStateCompleted}}, err)
	}
}
func TestControllerDispatchUsesBoundedInProcessAuthority(t *testing.T) {
	id := "11111111-1111-4111-8111-111111111111"
	store := &scopedControllerStore{session: &apiv1.Session{Id: id, ContextId: id, Creator: "owner", Agent: &apiv1.AgentProvenance{Ref: &apiv1.ResourceReference{Namespace: "team", Name: "assistant"}}, State: apiv1.RuntimeState_RUNTIME_STATE_READY, Operation: apiv1.RuntimeOperation_RUNTIME_OPERATION_NONE}}
	policy := &controllerSessionPolicy{}
	sessions := sessionsvc.NewService(store, policy, nil)
	interactions := sessionsvc.NewInteractionService(store, nil, sessions, false, false)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	gateway := scopedControllerGateway{interactions: interactions, cancel: cancel, agent: types.NamespacedName{Namespace: "team", Name: "assistant"}}
	controller := NewController(store, nil, gateway, time.Millisecond)
	require.NoError(t, controller.Start(ctx))
	require.True(t, store.reserved)
	require.Equal(t, []auth.Verb{auth.VerbGet, auth.VerbCreate}, policy.calls)
	// Human principals cannot acquire internal authority by copying the creator ID.
	forged := auth.AuthSessionTo(t.Context(), controllerHumanSession{})
	_, err := sessions.Get(forged, id)
	require.Error(t, err)
}

type controllerHumanSession struct{}

func (controllerHumanSession) Principal() auth.Principal {
	return auth.Principal{ID: "owner", Claims: map[string]any{"control_plane": true}}
}

type dispatchTestStore struct {
	controllerStore
	session  *apiv1.Session
	leased   []database.LeasedScheduledRunExecution
	claims   int
	requeued []time.Time
	updates  []database.ScheduledRunExecutionProgress
}

func (s *dispatchTestStore) GetSession(context.Context, string, string) (*apiv1.Session, error) {
	return s.session, nil
}

func (s *dispatchTestStore) LeaseScheduledRunExecutions(context.Context, int) ([]database.LeasedScheduledRunExecution, error) {
	leased := s.leased
	s.leased = nil
	return leased, nil
}

func (s *dispatchTestStore) ClaimScheduledRunDispatch(context.Context, database.ScheduledRunExecutionLease) error {
	s.claims++
	return nil
}

func (s *dispatchTestStore) RequeueScheduledRunDispatch(_ context.Context, _ database.ScheduledRunExecutionLease, retryAt time.Time) error {
	s.requeued = append(s.requeued, retryAt)
	return nil
}

func (s *dispatchTestStore) UpdateScheduledRunExecution(_ context.Context, _ database.ScheduledRunExecutionLease, progress database.ScheduledRunExecutionProgress) error {
	s.updates = append(s.updates, progress)
	return nil
}

// dispatchTestGateway answers each send with the next queued outcome.
type dispatchTestGateway struct {
	a2asrv.RequestHandler
	outcomes []error
	sends    int
}

func (g *dispatchTestGateway) ListTasks(context.Context, *a2atype.ListTasksRequest) (*a2atype.ListTasksResponse, error) {
	return &a2atype.ListTasksResponse{}, nil
}

func (g *dispatchTestGateway) SendStreamingMessage(_ context.Context, request *a2atype.SendMessageRequest) iter.Seq2[a2atype.Event, error] {
	err := g.outcomes[g.sends]
	g.sends++
	return func(yield func(a2atype.Event, error) bool) {
		if err != nil {
			yield(nil, err)
			return
		}
		yield(&a2atype.Task{ID: "task", ContextID: request.Message.ContextID, Status: a2atype.TaskStatus{State: a2atype.TaskStateWorking}}, nil)
	}
}

func pendingDispatch(age, timeout time.Duration) database.LeasedScheduledRunExecution {
	created := time.Now().Add(-age)
	return database.LeasedScheduledRunExecution{Execution: &apiv1.ScheduledRunExecution{
		Id: "execution", SessionId: "session", Prompt: "report",
		State:     apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_PENDING,
		CreatedAt: timestamppb.New(created), Deadline: timestamppb.New(created.Add(timeout)),
	}}
}

func readyDispatchSession() *apiv1.Session {
	return &apiv1.Session{
		Id: "session", State: apiv1.RuntimeState_RUNTIME_STATE_READY, Operation: apiv1.RuntimeOperation_RUNTIME_OPERATION_NONE,
		Agent: &apiv1.AgentProvenance{Ref: &apiv1.ResourceReference{Namespace: "team", Name: "assistant"}},
	}
}

func TestControllerRetriesDispatchTheRuntimeNeverAccepted(t *testing.T) {
	store := &dispatchTestStore{session: readyDispatchSession()}
	gateway := &dispatchTestGateway{outcomes: []error{sessionsvc.ErrSendNotAccepted, nil}}
	controller := NewController(store, nil, gateway, time.Second)

	// The worker pool was full: the router gave up and the gateway revoked
	// the dispatch before any task existed.
	leased := pendingDispatch(20*time.Second, 15*time.Minute)
	before := time.Now()
	require.ErrorIs(t, controller.reconcile(t.Context(), leased), errDispatchRequeued)
	require.Equal(t, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_PENDING, leased.Execution.State)
	require.Empty(t, leased.Execution.TaskId)
	require.Len(t, store.requeued, 1)
	require.WithinRange(t, store.requeued[0], before.Add(5*time.Second), time.Now().Add(10*time.Second))

	// A worker frees up; the next lease sends the same input again.
	require.NoError(t, controller.reconcile(t.Context(), leased))
	require.Equal(t, 2, store.claims)
	require.Equal(t, 2, gateway.sends)
	require.Equal(t, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_RUNNING, leased.Execution.State)
	require.Equal(t, "task", leased.Execution.TaskId)
	require.Len(t, store.requeued, 1)
}

// Every proven rejection retries, whatever ended the attempt: the session
// service and the gateway report one only for a dispatch never reserved, or
// revoked before the runtime saved anything.
func TestControllerRetriesEveryProvenRejection(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"attempt deadline while the session was busy", fmt.Errorf("%w: %w", sessionsvc.ErrSendNotAccepted, context.DeadlineExceeded)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &dispatchTestStore{session: readyDispatchSession()}
			gateway := &dispatchTestGateway{outcomes: []error{tc.err}}
			leased := pendingDispatch(time.Minute, 15*time.Minute)
			require.ErrorIs(t, NewController(store, nil, gateway, time.Second).reconcile(t.Context(), leased), errDispatchRequeued)
			require.Len(t, store.requeued, 1)
		})
	}
}

// What a send that may have been accepted returns. The proof of a rejection is
// the gateway's revoke, not the kind of failure: a cancellation of an attempt
// the runtime may have saved arrives as the A2A client's error for a
// cancelled call, without KAGENT_SEND_NOT_ACCEPTED, and keeps the claim.
func TestControllerNeverRetriesDispatchThatMayHaveBeenAccepted(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"lost connection", a2atype.ErrInternalError},
		{"session conflict", a2atype.NewError(a2atype.ErrUnsupportedOperation, "resource conflict")},
		// a2a-go maps gRPC Canceled to context.Canceled with the status message.
		{"canceled after the runtime may have saved the input", a2atype.NewError(context.Canceled, "context canceled")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &dispatchTestStore{session: readyDispatchSession()}
			gateway := &dispatchTestGateway{outcomes: []error{tc.err}}
			leased := pendingDispatch(time.Minute, 15*time.Minute)
			err := NewController(store, nil, gateway, time.Second).reconcile(t.Context(), leased)
			require.ErrorIs(t, err, tc.err)
			require.NotErrorIs(t, err, errDispatchRequeued)
			require.Empty(t, store.requeued)
			require.Equal(t, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_RUNNING, leased.Execution.State)
		})
	}
}

func TestControllerTickLeavesRequeuedDispatchPersisted(t *testing.T) {
	store := &dispatchTestStore{session: readyDispatchSession()}
	store.leased = []database.LeasedScheduledRunExecution{pendingDispatch(time.Second, 15*time.Minute)}
	gateway := &dispatchTestGateway{outcomes: []error{sessionsvc.ErrSendNotAccepted}}
	require.NoError(t, NewController(store, nil, gateway, time.Second).tick(t.Context()))
	require.Len(t, store.requeued, 1)
	require.Empty(t, store.updates, "the requeue released the lease; a progress write would conflict")
}

func TestDispatchRetryDelayBackoff(t *testing.T) {
	for _, tc := range []struct {
		age      time.Duration
		min, max time.Duration
	}{
		{age: 0, min: minDispatchRetryDelay / 2, max: minDispatchRetryDelay},
		{age: 10 * time.Second, min: 2500 * time.Millisecond, max: 5 * time.Second},
		{age: 40 * time.Second, min: 10 * time.Second, max: 20 * time.Second},
		{age: time.Hour, min: maxDispatchRetryDelay / 2, max: maxDispatchRetryDelay},
	} {
		for range 100 {
			delay := dispatchRetryDelay(tc.age)
			require.GreaterOrEqual(t, delay, tc.min, tc.age)
			require.LessOrEqual(t, delay, tc.max, tc.age)
		}
	}
}
