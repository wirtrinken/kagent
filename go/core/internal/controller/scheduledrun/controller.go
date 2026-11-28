package scheduledrun

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	a2atype "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/google/uuid"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	"github.com/kagent-dev/kagent/go/core/internal/scheduling"
	sessionsvc "github.com/kagent-dev/kagent/go/core/internal/service/session"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
	"github.com/kagent-dev/kagent/go/pkg/logging"
)

type controllerStore interface {
	ReserveScheduledRunExecutionSession(context.Context, uuid.UUID, string) (*apiv1.ScheduledRunExecution, error)
	ClaimScheduledRunDispatch(context.Context, database.ScheduledRunExecutionLease) error
	RequeueScheduledRunDispatch(context.Context, database.ScheduledRunExecutionLease, time.Time) error
	LeaseScheduledRunExecutions(context.Context, int) ([]database.LeasedScheduledRunExecution, error)
	UpdateScheduledRunExecution(context.Context, database.ScheduledRunExecutionLease, database.ScheduledRunExecutionProgress) error
	GetSession(context.Context, string, string) (*apiv1.Session, error)
}

type controllerWorkflow interface {
	Create(context.Context, *apiv1.Session) (*apiv1.Session, error)
	Suspend(context.Context, *apiv1.Session) (*apiv1.Session, error)
	Delete(context.Context, *apiv1.Session, bool) (*apiv1.Session, error)
}

// Controller reconciles executions on every replica. SQL leases fence status
// writes; a durable dispatch claim prevents resending after an uncertain result.
// Only a send proven unaccepted returns to PENDING and is retried.
type Controller struct {
	store        controllerStore
	workflow     controllerWorkflow
	gateway      a2asrv.RequestHandler
	pollInterval time.Duration
}

var _ manager.LeaderElectionRunnable = (*Controller)(nil)
var _ manager.Runnable = (*Controller)(nil)

func NewController(store controllerStore, workflow controllerWorkflow, gateway a2asrv.RequestHandler, pollInterval time.Duration) *Controller {
	return &Controller{store: store, workflow: workflow, gateway: gateway, pollInterval: pollInterval}
}

func (*Controller) NeedLeaderElection() bool { return false }

func (c *Controller) Start(ctx context.Context) error {
	if c.pollInterval <= 0 {
		return fmt.Errorf("scheduled run execution poll interval must be positive")
	}
	ctx = auth.AuthSessionTo(ctx, auth.ControlPlaneSession{})
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()
	for {
		if err := c.tick(ctx); err != nil && ctx.Err() == nil {
			logging.FromContext(ctx).ErrorContext(ctx, "failed to reconcile scheduled executions", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (c *Controller) tick(ctx context.Context) error {
	leases, err := c.store.LeaseScheduledRunExecutions(ctx, 8)
	if err != nil {
		return err
	}
	var wg sync.WaitGroup
	for _, lease := range leases {
		wg.Go(func() {
			// Leave room in the 30-second lease for persisting the result.
			attemptCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := c.reconcile(attemptCtx, lease)
			cancel()
			if errors.Is(err, errDispatchRequeued) {
				// The requeue already persisted the execution and ended the lease.
				return
			}
			if err != nil && ctx.Err() == nil {
				logging.FromContext(ctx).ErrorContext(ctx, "failed to advance scheduled execution", "execution_id", lease.Execution.GetId(), "error", err)
			}
			if ctx.Err() != nil || lease.Execution.GetCompletedAt() != nil {
				return
			}
			persistCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := c.store.UpdateScheduledRunExecution(persistCtx, lease.Lease, database.ScheduledRunExecutionProgress{State: lease.Execution.GetState(), TaskID: lease.Execution.GetTaskId(), FailureReason: lease.Execution.GetFailureReason()}); err != nil {
				logging.FromContext(ctx).ErrorContext(ctx, "failed to persist scheduled execution", "execution_id", lease.Execution.GetId(), "error", err)
			}
		})
	}
	wg.Wait()
	return nil
}

func (c *Controller) reconcile(ctx context.Context, leased database.LeasedScheduledRunExecution) error {
	execution := leased.Execution
	expired := !time.Now().Before(execution.GetDeadline().AsTime())
	if execution.GetSessionId() == "" {
		if expired {
			finishExecution(execution, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT, "Execution deadline elapsed")
			return nil
		}
		linked, err := c.store.ReserveScheduledRunExecutionSession(ctx, leased.Lease.ExecutionID, execution.GetCreator())
		if err != nil {
			return err
		}
		execution.SessionId = linked.GetSessionId()
		if linked.GetState() == apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT {
			// Reservation already persisted expiry under its row lock.
			finishExecution(execution, linked.GetState(), linked.GetFailureReason())
			execution.CompletedAt = linked.GetCompletedAt()
			return nil
		}
	}
	session, err := c.store.GetSession(ctx, execution.GetSessionId(), execution.GetCreator())
	if errors.Is(err, database.ErrNotFound) {
		finishExecution(execution, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_FAILED, "Session was deleted")
		return nil
	}
	if err != nil {
		return err
	}
	ctx = a2atype.AttachTenant(ctx, session.GetAgent().GetRef().GetNamespace()+"/"+session.GetAgent().GetRef().GetName())
	// A lost response may precede persisting the returned task ID. Recover it
	// from the original message, including at expiry when sending is forbidden.
	task, err := c.executionTask(ctx, execution)
	if err != nil {
		return err
	}
	if task != nil {
		execution.TaskId = string(task.ID)
		if task.Status.State.Terminal() {
			observeTask(execution, task)
			return nil
		}
	}
	if expired {
		stopped, err := c.stop(ctx, execution, session, task)
		if err != nil {
			return err
		}
		// Cancellation requested for this deadline is a timeout even if the
		// runtime clock trails ours. Preserve other outcomes that won the race.
		if stopped != nil && stopped.Status.State.Terminal() && stopped.Status.State != a2atype.TaskStateCanceled && stopped.Status.Timestamp != nil && !stopped.Status.Timestamp.After(execution.GetDeadline().AsTime()) {
			observeTask(execution, stopped)
			return nil
		}
		finishExecution(execution, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT, "Execution deadline elapsed")
		return nil
	}
	if execution.GetTaskId() != "" || execution.GetState() == apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_RUNNING {
		// The runtime persists independently. Reconciliation only needs the
		// stored outcome and never opens a stream to keep execution alive. A
		// claimed send without a task ID remains uncertain until history appears
		// or the deadline expires; sending again could duplicate native work.
		// A send proven unaccepted was already returned to PENDING.
		return nil
	}
	dispatchCtx, cancel := context.WithDeadline(ctx, execution.GetDeadline().AsTime())
	defer cancel()
	if session.GetState() == apiv1.RuntimeState_RUNTIME_STATE_CREATING {
		session, err = c.workflow.Create(dispatchCtx, session)
		if err != nil {
			return err
		}
	}
	if session.GetState() != apiv1.RuntimeState_RUNTIME_STATE_READY || session.GetOperation() != apiv1.RuntimeOperation_RUNTIME_OPERATION_NONE {
		return fmt.Errorf("scheduled session %s is not ready for dispatch", session.GetId())
	}
	if err := c.store.ClaimScheduledRunDispatch(ctx, leased.Lease); err != nil {
		return err
	}
	execution.State = apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_RUNNING
	message := a2atype.NewMessage(a2atype.MessageRoleUser, a2atype.NewTextPart(execution.GetPrompt()))
	message.ID = scheduling.MessageIDPrefix + execution.GetId()
	message.ContextID = session.GetId()
	events := c.gateway.SendStreamingMessage(dispatchCtx, &a2atype.SendMessageRequest{Message: message})
	// The runtime assigns the task ID. Return after its first event; a lost
	// response is recovered by the original message on the next reconciliation.
	for event, err := range events {
		if event != nil && event.TaskInfo().TaskID != "" {
			execution.TaskId = string(event.TaskInfo().TaskID)
			execution.State = apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_RUNNING
		}
		if task, ok := event.(*a2atype.Task); ok {
			observeTask(execution, task)
		}
		if errors.Is(err, sessionsvc.ErrSendNotAccepted) {
			return c.requeue(ctx, leased)
		}
		return err
	}
	return nil
}

// errDispatchRequeued reports that reconcile returned the execution to PENDING
// and persisted it; the lease is gone, so there is no progress left to record.
var errDispatchRequeued = errors.New("scheduled dispatch was not accepted and is retried")

// Retries of a send the runtime never accepted back off with the execution's
// age, so a busy worker pool is polled often at first and gently later.
const (
	minDispatchRetryDelay = time.Second
	maxDispatchRetryDelay = 30 * time.Second
)

// requeue retries a dispatch the session service proved unaccepted: it was
// rejected before reservation or revoked before the runtime saved any task, so
// resending cannot duplicate work. This is the common outcome of a send that
// waited for a worker while the pool was full. Retries stop at the deadline,
// where ordinary expiry applies.
func (c *Controller) requeue(ctx context.Context, leased database.LeasedScheduledRunExecution) error {
	execution := leased.Execution
	delay := dispatchRetryDelay(time.Since(execution.GetCreatedAt().AsTime()))
	// Persist even if the attempt's context ran out while waiting for a worker.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := c.store.RequeueScheduledRunDispatch(persistCtx, leased.Lease, time.Now().Add(delay)); err != nil {
		return fmt.Errorf("requeue unaccepted scheduled dispatch: %w", err)
	}
	execution.State = apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_PENDING
	logging.FromContext(ctx).InfoContext(ctx, "scheduled dispatch was not accepted; retrying", "execution_id", execution.GetId(), "session_id", execution.GetSessionId(), "retry_after", delay)
	return errDispatchRequeued
}

// dispatchRetryDelay is half the execution's age within the delay bounds,
// jittered between half and all of that so simultaneous runs spread out.
func dispatchRetryDelay(age time.Duration) time.Duration {
	delay := min(max(age/2, minDispatchRetryDelay), maxDispatchRetryDelay)
	return delay/2 + rand.N(delay/2+1)
}

// executionTask only reads persisted history. Once linked, the stored task ID
// is the sole execution identity.
// Unlinked executions are recovered by finding their original message in history.
func (c *Controller) executionTask(ctx context.Context, execution *apiv1.ScheduledRunExecution) (*a2atype.Task, error) {
	if taskID := execution.GetTaskId(); taskID != "" {
		zero := 0
		task, err := c.gateway.GetTask(ctx, &a2atype.GetTaskRequest{ID: a2atype.TaskID(taskID), HistoryLength: &zero})
		if errors.Is(err, a2atype.ErrTaskNotFound) {
			return nil, nil
		}
		return task, err
	}
	request := &a2atype.ListTasksRequest{PageSize: 100, ContextID: execution.GetSessionId()}
	for {
		page, err := c.gateway.ListTasks(ctx, request)
		if err != nil {
			return nil, err
		}
		for _, task := range page.Tasks {
			for _, message := range task.History {
				if message.ID == scheduling.MessageIDPrefix+execution.GetId() {
					return task, nil
				}
			}
		}
		if page.NextPageToken == "" {
			return nil, nil
		}
		request.PageToken = page.NextPageToken
	}
}

func (c *Controller) stop(ctx context.Context, execution *apiv1.ScheduledRunExecution, session *apiv1.Session, task *a2atype.Task) (*a2atype.Task, error) {
	if task != nil && (task.Status.State.Terminal() || task.Status.State == a2atype.TaskStateInputRequired || task.Status.State == a2atype.TaskStateAuthRequired) {
		return task, nil
	}
	if execution.GetTaskId() != "" {
		return c.gateway.CancelTask(ctx, &a2atype.CancelTaskRequest{ID: a2atype.TaskID(execution.GetTaskId())})
	}
	// No invocation was accepted; clean up the ordinary session lifecycle.
	if session.GetState() == apiv1.RuntimeState_RUNTIME_STATE_CREATING {
		_, err := c.workflow.Delete(ctx, session, false)
		return nil, err
	}
	_, err := c.workflow.Suspend(ctx, session)
	return nil, err
}

func observeTask(execution *apiv1.ScheduledRunExecution, task *a2atype.Task) {
	execution.TaskId = string(task.ID)
	switch {
	case task.Status.State.Terminal() && task.Status.Timestamp != nil && task.Status.Timestamp.After(execution.GetDeadline().AsTime()):
		finishExecution(execution, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_TIMED_OUT, "Execution deadline elapsed")
	case task.Status.State == a2atype.TaskStateCompleted:
		finishExecution(execution, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_SUCCEEDED, "")
	case task.Status.State.Terminal():
		finishExecution(execution, apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_FAILED, "A2A task "+string(task.Status.State))
	default:
		execution.State = apiv1.ScheduledRunExecutionState_SCHEDULED_RUN_EXECUTION_STATE_RUNNING
	}
}

func finishExecution(execution *apiv1.ScheduledRunExecution, state apiv1.ScheduledRunExecutionState, reason string) {
	execution.State, execution.FailureReason = state, reason
}
