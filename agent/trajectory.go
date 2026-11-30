package agent

import (
	"fmt"
	"time"
)

// TrajectorySpec is what an agent provides when it starts a task.
type TrajectorySpec struct {
	ID string
	// Tenant is the department / team / customer the task belongs to. The
	// PriorityGate policy uses it to find the tier, weight and budget.
	Tenant string
	// BasePriority is a positive weight: larger means more important. TAS
	// divides remaining work by it. Zero is replaced by 1.
	BasePriority float64
	// EstimatedTotalCalls is the agent's guess of how many calls the whole
	// task needs. Zero means unknown. It can be revised later.
	EstimatedTotalCalls int
	// MaxInFlight caps how many calls of this trajectory may run at the same
	// time under TAS. Zero means "use the engine default" (1: a sequential
	// agent). The request-level baselines ignore it, as request-level
	// schedulers have no notion of a trajectory.
	MaxInFlight int
}

// Trajectory is one agent task: a growing sequence of calls.
type Trajectory struct {
	ID           string
	Tenant       string
	BasePriority float64
	MaxInFlight  int

	CreatedAt time.Time
	UpdatedAt time.Time
	EndedAt   time.Time

	Status          Status
	CompletionState string // why it ended: "completed", an error text, "cancelled"

	// Progress counters.
	SubmittedCalls int // every call ever added, retries included
	CompletedCalls int // succeeded
	FailedCalls    int // failed or cancelled
	LLMCalls       int // submitted calls of each type, used to guess the mix
	ToolCalls      int // of future calls

	// The agent's own estimate of total calls (0 = unknown).
	EstimatedTotalCalls int

	// Filled in by Estimator.Update after every change.
	EstimatedRemainingCalls float64
	EstimatedRemainingWork  float64 // milliseconds
	RemainingWorkFromCounts bool    // true while no time estimate exists (cold start)

	AccumulatedExecTime time.Duration
	AccumulatedWaitTime time.Duration // sum of queue waits of dispatched calls
	MaxCallWait         time.Duration

	// Pending is this trajectory's own FIFO queue of calls not yet dispatched.
	// Calls are dispatched in submission order, which preserves the agent's
	// dependency order.
	Pending []*Call
	// Active holds calls currently running in a worker.
	Active []*Call
}

// NewTrajectory builds a trajectory in state CREATED.
func NewTrajectory(spec TrajectorySpec, defaultMaxInFlight int, now time.Time) *Trajectory {
	prio := spec.BasePriority
	if prio <= 0 {
		prio = 1
	}
	limit := spec.MaxInFlight
	if limit <= 0 {
		limit = defaultMaxInFlight
	}
	if limit <= 0 {
		limit = 1
	}
	return &Trajectory{
		ID:                  spec.ID,
		Tenant:              spec.Tenant,
		BasePriority:        prio,
		MaxInFlight:         limit,
		CreatedAt:           now,
		UpdatedAt:           now,
		Status:              StatusCreated,
		EstimatedTotalCalls: spec.EstimatedTotalCalls,
	}
}

// Runnable reports whether TAS may dispatch a call of this trajectory now:
// it is alive, has a queued call, and is under its in-flight limit.
func (t *Trajectory) Runnable() bool {
	if t.Status.Terminal() {
		return false
	}
	if len(t.Pending) == 0 {
		return false
	}
	return len(t.Active) < t.MaxInFlight
}

// FinishedCalls counts calls that will never run again.
func (t *Trajectory) FinishedCalls() int {
	return t.CompletedCalls + t.FailedCalls
}

// Progress = completed calls / estimated total calls, in [0, 1].
// With no usable estimate the denominator is the number of calls seen so far.
func (t *Trajectory) Progress() float64 {
	total := t.EstimatedTotalCalls
	if total < t.SubmittedCalls {
		total = t.SubmittedCalls
	}
	if total <= 0 {
		return 0
	}
	p := float64(t.CompletedCalls) / float64(total)
	if p > 1 {
		p = 1
	}
	return p
}

// derivedStatus is the state implied by the queues, for a live trajectory.
func (t *Trajectory) derivedStatus() Status {
	if len(t.Active) > 0 {
		return StatusRunning
	}
	if len(t.Pending) > 0 {
		return StatusReady
	}
	if t.SubmittedCalls == 0 {
		return StatusCreated
	}
	return StatusWaiting
}

// refreshStatus moves a live trajectory to the state its queues imply.
func (t *Trajectory) refreshStatus(now time.Time) error {
	if t.Status.Terminal() {
		return nil
	}
	next := t.derivedStatus()
	// RUNNING -> RUNNING and READY -> READY are fine; a fresh call added
	// while RUNNING keeps it RUNNING.
	if next == t.Status {
		return nil
	}
	if !CanTransition(t.Status, next) {
		return &TransitionError{TrajectoryID: t.ID, From: t.Status, To: next}
	}
	t.Status = next
	t.UpdatedAt = now
	return nil
}

// AddCall appends a new call to the trajectory's queue. Calls can be added at
// any time while the trajectory is alive, including while another call runs.
func (t *Trajectory) AddCall(c *Call, now time.Time) error {
	if t.Status.Terminal() {
		return &TransitionError{TrajectoryID: t.ID, From: t.Status, To: StatusReady, Reason: "trajectory has ended"}
	}
	c.TrajectoryID = t.ID
	c.Seq = t.SubmittedCalls
	c.Status = CallPending
	c.EnqueuedAt = now
	t.SubmittedCalls++
	if c.Type == LLM {
		t.LLMCalls++
	} else {
		t.ToolCalls++
	}
	t.Pending = append(t.Pending, c)
	t.UpdatedAt = now
	return t.refreshStatus(now)
}

// Dispatch moves a call from the queue to the running set. It refuses to
// dispatch a call out of submission order: an agent's later call depends on
// the result of the earlier one.
func (t *Trajectory) Dispatch(c *Call, now time.Time) error {
	if t.Status.Terminal() {
		return &TransitionError{TrajectoryID: t.ID, From: t.Status, To: StatusRunning, Reason: "trajectory has ended"}
	}
	if len(t.Pending) == 0 || t.Pending[0] != c {
		return fmt.Errorf("trajectory %s: call %s dispatched out of order", t.ID, c.ID)
	}
	t.Pending = t.Pending[1:]
	t.Active = append(t.Active, c)
	c.Status = CallRunning
	c.DispatchedAt = now
	wait := c.QueueWait()
	t.AccumulatedWaitTime += wait
	if wait > t.MaxCallWait {
		t.MaxCallWait = wait
	}
	t.UpdatedAt = now
	return t.refreshStatus(now)
}

// Finish records the outcome of a running call.
func (t *Trajectory) Finish(c *Call, output any, err error, now time.Time) error {
	index := -1
	for i := 0; i < len(t.Active); i++ {
		if t.Active[i] == c {
			index = i
			break
		}
	}
	if index < 0 {
		return fmt.Errorf("trajectory %s: call %s is not running", t.ID, c.ID)
	}
	// remove from Active, keeping order
	t.Active = append(t.Active[:index], t.Active[index+1:]...)

	c.FinishedAt = now
	c.ActualExecTime = now.Sub(c.DispatchedAt)
	c.Output = output
	c.Err = err
	t.AccumulatedExecTime += c.ActualExecTime
	if err == nil {
		c.Status = CallSucceeded
		t.CompletedCalls++
	} else {
		c.Status = CallFailed
		t.FailedCalls++
	}
	t.UpdatedAt = now
	return t.refreshStatus(now)
}

// Complete is the agent saying "this task is done". It is only allowed when
// no call is queued or running, otherwise work would be silently dropped.
func (t *Trajectory) Complete(now time.Time) error {
	if len(t.Pending) > 0 || len(t.Active) > 0 {
		return &TransitionError{TrajectoryID: t.ID, From: t.Status, To: StatusCompleted, Reason: "calls are still queued or running"}
	}
	if !CanTransition(t.Status, StatusCompleted) {
		return &TransitionError{TrajectoryID: t.ID, From: t.Status, To: StatusCompleted}
	}
	t.Status = StatusCompleted
	t.CompletionState = "completed"
	t.UpdatedAt = now
	t.EndedAt = now
	return nil
}

// End moves the trajectory to FAILED or CANCELLED and returns the calls that
// were still queued or running, so the engine can notify their waiters and
// stop their backend work.
func (t *Trajectory) End(to Status, reason string, now time.Time) (queued []*Call, running []*Call, err error) {
	if to != StatusFailed && to != StatusCancelled {
		return nil, nil, fmt.Errorf("End only accepts FAILED or CANCELLED, got %s", to)
	}
	if !CanTransition(t.Status, to) {
		return nil, nil, &TransitionError{TrajectoryID: t.ID, From: t.Status, To: to}
	}
	queued = t.Pending
	running = t.Active
	t.Pending = nil
	// Active is kept: the running calls will still come back from the
	// backend (cancelled), and Finish must find them.
	for i := 0; i < len(queued); i++ {
		queued[i].Status = CallCancelled
		queued[i].FinishedAt = now
		queued[i].Err = ErrCancelled
		t.FailedCalls++
	}
	t.Status = to
	t.CompletionState = reason
	t.UpdatedAt = now
	t.EndedAt = now
	return queued, running, nil
}

// DropPending removes every queued call without ending the trajectory (used
// at engine shutdown: running calls may still finish, queued ones never
// start). The dropped calls are returned so their waiters can be told.
func (t *Trajectory) DropPending(reason error, now time.Time) []*Call {
	dropped := t.Pending
	t.Pending = nil
	for i := 0; i < len(dropped); i++ {
		dropped[i].Status = CallCancelled
		dropped[i].FinishedAt = now
		dropped[i].Err = reason
		t.FailedCalls++
	}
	if len(dropped) > 0 {
		t.UpdatedAt = now
		// READY -> WAITING is not a normal transition, but nothing is left
		// to run; record it directly unless calls are still running.
		if !t.Status.Terminal() && len(t.Active) == 0 {
			t.Status = StatusWaiting
		}
	}
	return dropped
}

// FinishAfterEnd records a running call that came back after its trajectory
// had already ended (failed or cancelled). The status stays terminal.
func (t *Trajectory) FinishAfterEnd(c *Call, output any, err error, now time.Time) {
	for i := 0; i < len(t.Active); i++ {
		if t.Active[i] == c {
			t.Active = append(t.Active[:i], t.Active[i+1:]...)
			break
		}
	}
	c.FinishedAt = now
	c.ActualExecTime = now.Sub(c.DispatchedAt)
	c.Output = output
	t.AccumulatedExecTime += c.ActualExecTime
	if err == nil {
		// it did finish, but nobody can use the result any more
		err = ErrCancelled
	}
	c.Err = err
	c.Status = CallCancelled
	t.FailedCalls++
}
