package executor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
	"github.com/akshatdalakoti-stack/agentware/scheduler"
)

// Errors returned by the engine.
var (
	ErrClosed              = errors.New("engine is shut down")
	ErrNotStarted          = errors.New("engine not started")
	ErrAlreadyStarted      = errors.New("engine already started")
	ErrUnknownTrajectory   = errors.New("unknown trajectory")
	ErrDuplicateTrajectory = errors.New("trajectory ID already exists")
	ErrQueueFull           = errors.New("call queue is full")
	ErrTooManyTrajectories = errors.New("too many live trajectories")
)

// Config is the engine configuration. Zero values get the defaults noted.
type Config struct {
	Workers int // worker goroutines = maximum concurrent backend calls (default 4)
	// MaxQueuedCalls bounds calls waiting across all trajectories, so queues
	// cannot grow without limit. Submit returns ErrQueueFull beyond it.
	// Default 100000.
	MaxQueuedCalls int
	// MaxLiveTrajectories bounds trajectories that have not ended.
	// Default 100000.
	MaxLiveTrajectories int
	// DefaultMaxInFlight is the per-trajectory in-flight limit used when a
	// TrajectorySpec leaves it at 0. Default 1 (sequential agent).
	DefaultMaxInFlight int
	Estimator          agent.EstimatorConfig
}

func (c Config) withDefaults() Config {
	if c.Workers <= 0 {
		c.Workers = 4
	}
	if c.MaxQueuedCalls <= 0 {
		c.MaxQueuedCalls = 100000
	}
	if c.MaxLiveTrajectories <= 0 {
		c.MaxLiveTrajectories = 100000
	}
	if c.DefaultMaxInFlight <= 0 {
		c.DefaultMaxInFlight = 1
	}
	return c
}

// Stats are cumulative engine counters.
type Stats struct {
	Workers               int
	Decisions             int64         // calls handed to workers
	PolicyTime            time.Duration // total time spent inside policy methods
	PolicyInvocations     int64         // number of policy method calls timed
	BusyTime              time.Duration // total backend time summed over workers
	CallsSubmitted        int64
	CallsSucceeded        int64
	CallsFailed           int64
	CallsCancelled        int64
	TrajectoriesCreated   int64
	TrajectoriesCompleted int64
	TrajectoriesFailed    int64
	TrajectoriesCancelled int64
	PolicyStats           map[string]float64
}

// TrajectoryInfo is a read-only copy of a trajectory's state.
type TrajectoryInfo struct {
	ID                      string
	Tenant                  string
	Status                  agent.Status
	CompletionState         string
	BasePriority            float64
	CreatedAt, EndedAt      time.Time
	SubmittedCalls          int
	CompletedCalls          int
	FailedCalls             int
	PendingCalls            int
	ActiveCalls             int
	EstimatedTotalCalls     int
	EstimatedRemainingCalls float64
	EstimatedRemainingWork  float64
	Progress                float64
	AccumulatedExecTime     time.Duration
	AccumulatedWaitTime     time.Duration
	MaxCallWait             time.Duration
}

type trajState struct {
	t      *agent.Trajectory
	ctx    context.Context // cancelled when the trajectory fails or is cancelled
	cancel context.CancelFunc
}

// Engine is the trajectory manager plus the worker pool.
//
// Concurrency model: one mutex (mu) guards all trajectory state, the
// estimator and the policy. Workers hold it only to pick a call and to record
// its result; the backend call itself runs unlocked, so a slow call never
// blocks scheduling. Idle workers sleep on a condition variable and are woken
// when work arrives (no polling, no busy waiting).
type Engine struct {
	cfg     Config
	policy  scheduler.Policy
	backend Backend
	est     *agent.Estimator

	mu      sync.Mutex
	cond    *sync.Cond
	trajs   map[string]*trajState
	live    int
	queued  int
	started bool
	closed  bool
	nextSeq uint64
	nextID  uint64
	stats   Stats

	baseCtx     context.Context
	cancelAll   context.CancelFunc
	workers     sync.WaitGroup
	stopWatch   chan struct{}
	watchDone   chan struct{}
	stopOnce    sync.Once
	shutdownErr error
}

// New builds an engine. Call Start before submitting work.
func New(cfg Config, policy scheduler.Policy, backend Backend) *Engine {
	cfg = cfg.withDefaults()
	base, cancel := context.WithCancel(context.Background())
	e := &Engine{
		cfg:       cfg,
		policy:    policy,
		backend:   backend,
		est:       agent.NewEstimator(cfg.Estimator),
		trajs:     map[string]*trajState{},
		baseCtx:   base,
		cancelAll: cancel,
		stopWatch: make(chan struct{}),
		watchDone: make(chan struct{}),
	}
	e.cond = sync.NewCond(&e.mu)
	e.stats.Workers = cfg.Workers
	return e
}

// Start launches the workers. If ctx is cancelled the engine aborts: queued
// calls are dropped and running calls are cancelled.
func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrClosed
	}
	if e.started {
		return ErrAlreadyStarted
	}
	e.started = true
	for i := 0; i < e.cfg.Workers; i++ {
		e.workers.Add(1)
		go e.worker()
	}
	go e.watch(ctx)
	return nil
}

// watch turns cancellation of the Start context into an abort.
func (e *Engine) watch(ctx context.Context) {
	defer close(e.watchDone)
	select {
	case <-ctx.Done():
		e.mu.Lock()
		e.closeLocked(ErrClosed)
		e.mu.Unlock()
		e.cancelAll()
	case <-e.stopWatch:
	}
}

// Shutdown stops accepting work, drops queued calls (their waiters get
// ErrClosed) and waits for running calls to finish. If ctx expires first,
// running calls are cancelled and Shutdown returns ctx.Err() once every
// worker has exited. Safe to call more than once.
func (e *Engine) Shutdown(ctx context.Context) error {
	e.mu.Lock()
	wasStarted := e.started
	e.closeLocked(ErrClosed)
	e.mu.Unlock()

	e.stopOnce.Do(func() { close(e.stopWatch) })

	done := make(chan struct{})
	go func() {
		e.workers.Wait()
		if wasStarted {
			<-e.watchDone
		}
		close(done)
	}()

	var err error
	select {
	case <-done:
	case <-ctx.Done():
		e.cancelAll() // interrupt running backend calls
		<-done
		err = ctx.Err()
	}
	e.cancelAll()
	return err
}

// closeLocked marks the engine closed and drops every queued call.
func (e *Engine) closeLocked(reason error) {
	if e.closed {
		return
	}
	e.closed = true
	now := time.Now()
	for _, ts := range e.trajs {
		if ts.t.Status.Terminal() {
			continue
		}
		dropped := ts.t.DropPending(reason, now)
		for i := 0; i < len(dropped); i++ {
			e.queued--
			e.stats.CallsCancelled++
			deliver(dropped[i], nil, reason)
		}
	}
	e.cond.Broadcast()
}

func deliver(c *agent.Call, output any, err error) {
	c.Notify <- agent.CallResult{
		CallID:    c.ID,
		Output:    output,
		Err:       err,
		QueueWait: c.QueueWait(),
		ExecTime:  c.ActualExecTime,
	}
}

// timePolicy adds the time since t0 (an hrNanos reading) to the policy
// overhead counter.
func (e *Engine) timePolicy(t0 int64) {
	e.stats.PolicyTime += time.Duration(hrNanos() - t0)
	e.stats.PolicyInvocations++
}

// ---------------------------------------------------------------------------
// Trajectory lifecycle API (all safe for concurrent use)

// CreateTrajectory registers a new task. If spec.ID is empty an ID is
// generated. Returns the ID.
func (e *Engine) CreateTrajectory(spec agent.TrajectorySpec) (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return "", ErrClosed
	}
	if e.live >= e.cfg.MaxLiveTrajectories {
		return "", ErrTooManyTrajectories
	}
	if spec.ID == "" {
		e.nextID++
		spec.ID = fmt.Sprintf("traj-%d", e.nextID)
	}
	if _, exists := e.trajs[spec.ID]; exists {
		return "", ErrDuplicateTrajectory
	}
	now := time.Now()
	t := agent.NewTrajectory(spec, e.cfg.DefaultMaxInFlight, now)
	ctx, cancel := context.WithCancel(e.baseCtx)
	e.trajs[spec.ID] = &trajState{t: t, ctx: ctx, cancel: cancel}
	e.est.Update(t)
	e.live++
	e.stats.TrajectoriesCreated++
	return spec.ID, nil
}

// Submit adds a call to a trajectory and returns the channel its result will
// arrive on (exactly one value). Calls can be added at any time while the
// trajectory is alive; nothing has to be declared in advance.
func (e *Engine) Submit(trajectoryID string, spec agent.CallSpec) (<-chan agent.CallResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, ErrClosed
	}
	ts, ok := e.trajs[trajectoryID]
	if !ok {
		return nil, ErrUnknownTrajectory
	}
	if e.queued >= e.cfg.MaxQueuedCalls {
		return nil, ErrQueueFull
	}
	now := time.Now()
	c := &agent.Call{
		Type:              spec.Type,
		Step:              spec.Step,
		Attempt:           spec.Attempt,
		Payload:           spec.Payload,
		EstimatedExecTime: spec.EstimatedExecTime,
		Notify:            make(chan agent.CallResult, 1),
	}
	if err := ts.t.AddCall(c, now); err != nil {
		return nil, err
	}
	c.ID = fmt.Sprintf("%s/%d", trajectoryID, c.Seq)
	e.nextSeq++
	c.EnqueueSeq = e.nextSeq
	e.queued++
	e.stats.CallsSubmitted++
	e.est.Update(ts.t)

	t0 := hrNanos()
	e.policy.CallReady(ts.t, c, now)
	e.timePolicy(t0)

	e.cond.Signal() // one new unit of work: wake one idle worker
	return c.Notify, nil
}

// UpdateEstimate lets the agent revise how many calls it expects in total.
func (e *Engine) UpdateEstimate(trajectoryID string, totalCalls int) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	ts, ok := e.trajs[trajectoryID]
	if !ok {
		return ErrUnknownTrajectory
	}
	if ts.t.Status.Terminal() {
		return &agent.TransitionError{TrajectoryID: trajectoryID, From: ts.t.Status, To: ts.t.Status, Reason: "trajectory has ended"}
	}
	ts.t.EstimatedTotalCalls = totalCalls
	e.est.Update(ts.t)
	t0 := hrNanos()
	e.policy.TrajectoryChanged(ts.t, time.Now())
	e.timePolicy(t0)
	return nil
}

// Complete marks the task done. Refused while calls are queued or running.
func (e *Engine) Complete(trajectoryID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	ts, ok := e.trajs[trajectoryID]
	if !ok {
		return ErrUnknownTrajectory
	}
	now := time.Now()
	if err := ts.t.Complete(now); err != nil {
		return err
	}
	e.est.ObserveTrajectoryLength(ts.t.SubmittedCalls)
	e.live--
	e.stats.TrajectoriesCompleted++
	t0 := hrNanos()
	e.policy.TrajectoryRemoved(ts.t, now)
	e.timePolicy(t0)
	ts.cancel() // releases the context's resources; nothing is running
	return nil
}

// Fail ends the task as FAILED. Queued calls are dropped and running calls
// are cancelled; every waiter receives an error.
func (e *Engine) Fail(trajectoryID string, reason string) error {
	return e.end(trajectoryID, agent.StatusFailed, reason)
}

// Cancel ends the task as CANCELLED, like Fail.
func (e *Engine) Cancel(trajectoryID string) error {
	return e.end(trajectoryID, agent.StatusCancelled, "cancelled")
}

func (e *Engine) end(trajectoryID string, to agent.Status, reason string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	ts, ok := e.trajs[trajectoryID]
	if !ok {
		return ErrUnknownTrajectory
	}
	return e.endLocked(ts, to, reason)
}

func (e *Engine) endLocked(ts *trajState, to agent.Status, reason string) error {
	now := time.Now()
	queued, _, err := ts.t.End(to, reason, now)
	if err != nil {
		return err
	}
	for i := 0; i < len(queued); i++ {
		e.queued--
		e.stats.CallsCancelled++
		deliver(queued[i], nil, agent.ErrCancelled)
	}
	e.live--
	if to == agent.StatusFailed {
		e.stats.TrajectoriesFailed++
	} else {
		e.stats.TrajectoriesCancelled++
	}
	t0 := hrNanos()
	e.policy.TrajectoryRemoved(ts.t, now)
	e.timePolicy(t0)
	// Running calls see their context cancelled; their workers report them
	// as cancelled when they return.
	ts.cancel()
	return nil
}

// Snapshot returns a copy of a trajectory's state.
func (e *Engine) Snapshot(trajectoryID string) (TrajectoryInfo, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ts, ok := e.trajs[trajectoryID]
	if !ok {
		return TrajectoryInfo{}, ErrUnknownTrajectory
	}
	t := ts.t
	return TrajectoryInfo{
		ID:                      t.ID,
		Tenant:                  t.Tenant,
		Status:                  t.Status,
		CompletionState:         t.CompletionState,
		BasePriority:            t.BasePriority,
		CreatedAt:               t.CreatedAt,
		EndedAt:                 t.EndedAt,
		SubmittedCalls:          t.SubmittedCalls,
		CompletedCalls:          t.CompletedCalls,
		FailedCalls:             t.FailedCalls,
		PendingCalls:            len(t.Pending),
		ActiveCalls:             len(t.Active),
		EstimatedTotalCalls:     t.EstimatedTotalCalls,
		EstimatedRemainingCalls: t.EstimatedRemainingCalls,
		EstimatedRemainingWork:  t.EstimatedRemainingWork,
		Progress:                t.Progress(),
		AccumulatedExecTime:     t.AccumulatedExecTime,
		AccumulatedWaitTime:     t.AccumulatedWaitTime,
		MaxCallWait:             t.MaxCallWait,
	}, nil
}

// Forget removes an ended trajectory from memory. Long-running services
// should call it after reading the final Snapshot.
func (e *Engine) Forget(trajectoryID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	ts, ok := e.trajs[trajectoryID]
	if !ok {
		return ErrUnknownTrajectory
	}
	if !ts.t.Status.Terminal() || len(ts.t.Active) > 0 {
		return &agent.TransitionError{TrajectoryID: trajectoryID, From: ts.t.Status, To: ts.t.Status, Reason: "only ended trajectories with no running calls can be forgotten"}
	}
	delete(e.trajs, trajectoryID)
	return nil
}

// Stats returns a copy of the counters.
func (e *Engine) Stats() Stats {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.stats
	if r, ok := e.policy.(scheduler.StatsReporter); ok {
		s.PolicyStats = r.Stats()
	}
	return s
}

// EstimatorState exposes the learned averages.
func (e *Engine) EstimatorState() agent.EstimatorState {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.est.State()
}

// QueuedCalls is the number of calls waiting across all trajectories.
func (e *Engine) QueuedCalls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.queued
}

// ---------------------------------------------------------------------------
// Workers

func (e *Engine) worker() {
	defer e.workers.Done()
	for {
		e.mu.Lock()
		c, ts := e.nextCallLocked()
		if c == nil {
			e.mu.Unlock()
			return
		}
		ctx := ts.ctx
		e.mu.Unlock()

		// The backend runs without the lock.
		hrStart := hrNanos()
		output, err := e.backend.Execute(ctx, c)
		busy := time.Duration(hrNanos() - hrStart)
		end := time.Now()

		e.mu.Lock()
		e.finishLocked(ts, c, output, err, busy, end)
		e.mu.Unlock()
	}
}

// nextCallLocked asks the policy for work, sleeping on the condition variable
// while there is none. Returns nil when the engine is closed.
func (e *Engine) nextCallLocked() (*agent.Call, *trajState) {
	for {
		if e.closed {
			return nil, nil
		}
		now := time.Now()
		t0 := hrNanos()
		c := e.policy.Next(now)
		e.timePolicy(t0)
		if c == nil {
			e.cond.Wait()
			continue
		}
		ts := e.trajs[c.TrajectoryID]
		if ts == nil || c.Status != agent.CallPending || ts.t.Status.Terminal() {
			continue // stale entry; policies should never return one
		}
		if err := ts.t.Dispatch(c, now); err != nil {
			// Out-of-order dispatch would break the agent's dependencies.
			// This is a policy bug: fail the trajectory loudly. endLocked
			// notifies c and every other queued call of the trajectory.
			e.endLocked(ts, agent.StatusFailed, err.Error())
			continue
		}
		e.queued--
		e.stats.Decisions++
		e.est.Update(ts.t)
		t1 := hrNanos()
		e.policy.CallStarted(ts.t, c, now)
		e.timePolicy(t1)
		if e.policy.QueuedCalls() > 0 {
			// More may be runnable (another trajectory, or this one under a
			// higher in-flight limit): pass the baton to one more idle worker.
			e.cond.Signal()
		}
		return c, ts
	}
}

// finishLocked records the result of a call and tells its waiter.
func (e *Engine) finishLocked(ts *trajState, c *agent.Call, output any, err error, busy time.Duration, end time.Time) {
	e.stats.BusyTime += busy
	t := ts.t
	if t.Status.Terminal() {
		// Trajectory failed or was cancelled while this call ran.
		t.FinishAfterEnd(c, output, err, end)
		e.stats.CallsCancelled++
	} else {
		if err := t.Finish(c, output, err, end); err != nil {
			// cannot happen unless the trajectory bookkeeping is broken
			c.Err = err
		}
		if c.Status == agent.CallSucceeded {
			e.stats.CallsSucceeded++
		} else {
			e.stats.CallsFailed++
		}
		e.est.ObserveCall(c.Type, c.ActualExecTime)
		e.est.Update(t)
	}

	t0 := hrNanos()
	e.policy.CallFinished(t, c, end)
	e.timePolicy(t0)

	// No Signal here: this worker goes straight back to nextCallLocked and
	// will pick up whatever this completion made runnable.
	deliver(c, c.Output, c.Err)
}
