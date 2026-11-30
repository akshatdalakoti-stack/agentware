// Package agent holds the data model shared by the engine and the scheduling
// policies: calls, trajectories, their lifecycle and the remaining-work
// estimator.
//
// Nothing in this package is safe for concurrent use on its own. The engine
// (package executor) owns every Trajectory and Call and only touches them
// while holding its mutex.
package agent

import (
	"errors"
	"time"
)

// CallType says what kind of work a call is.
type CallType int

const (
	LLM CallType = iota
	Tool
)

func (t CallType) String() string {
	if t == LLM {
		return "LLM"
	}
	return "TOOL"
}

// CallStatus is the execution status of one call.
type CallStatus int

const (
	CallPending   CallStatus = iota // waiting in a queue
	CallRunning                     // a worker is executing it
	CallSucceeded                   // backend returned without error
	CallFailed                      // backend returned an error
	CallCancelled                   // trajectory was cancelled/failed/shut down first
)

func (s CallStatus) String() string {
	switch s {
	case CallPending:
		return "PENDING"
	case CallRunning:
		return "RUNNING"
	case CallSucceeded:
		return "SUCCEEDED"
	case CallFailed:
		return "FAILED"
	case CallCancelled:
		return "CANCELLED"
	}
	return "UNKNOWN"
}

// Finished reports whether the call has reached a final status.
func (s CallStatus) Finished() bool {
	return s == CallSucceeded || s == CallFailed || s == CallCancelled
}

// Errors delivered to callers.
var (
	ErrCancelled = errors.New("call cancelled")
)

// CallSpec is what an agent provides when it adds a call to its trajectory.
type CallSpec struct {
	Type CallType
	// EstimatedExecTime is an optional hint. Zero means "unknown": the
	// estimator then uses the moving average for this call type.
	EstimatedExecTime time.Duration
	// Attempt is 0 for the first try and counts retries of the same step.
	Attempt int
	// Step is the agent's own step number. Retries of a step share it.
	Step int
	// Payload is passed to the backend untouched (prompt, tool arguments...).
	Payload any
}

// CallResult is delivered once per call on its Notify channel.
type CallResult struct {
	CallID    string
	Output    any
	Err       error
	QueueWait time.Duration // dispatch time - enqueue time
	ExecTime  time.Duration // time spent inside the backend
}

// Call is one LLM or tool invocation that belongs to a trajectory.
type Call struct {
	ID           string
	TrajectoryID string
	Seq          int // order in which the trajectory submitted it (0, 1, 2, ...)
	Step         int
	Attempt      int
	Type         CallType
	Payload      any

	EstimatedExecTime time.Duration // hint from the agent, 0 = unknown
	ActualExecTime    time.Duration

	EnqueuedAt   time.Time
	DispatchedAt time.Time
	FinishedAt   time.Time

	Status CallStatus
	Output any
	Err    error

	// Notify receives exactly one CallResult. It is buffered (size 1), so
	// whoever finishes the call never blocks on a caller that stopped
	// listening, and no goroutine leaks.
	Notify chan CallResult

	// EnqueueSeq is a global, strictly increasing number given by the engine
	// at submission. Policies use it as a deterministic final tie-breaker
	// when two timestamps are equal.
	EnqueueSeq uint64
}

// QueueWait is how long the call waited between submission and dispatch.
func (c *Call) QueueWait() time.Duration {
	if c.DispatchedAt.IsZero() {
		return 0
	}
	return c.DispatchedAt.Sub(c.EnqueuedAt)
}
