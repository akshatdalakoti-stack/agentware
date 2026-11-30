package agent

import "fmt"

// Status is the lifecycle state of a trajectory.
//
//	CREATED ──first call──▶ READY ◀──────────────┐
//	                          │ dispatch           │ new call added
//	                          ▼                    │
//	                       RUNNING ──last active──▶ WAITING
//	                          call finished, nothing pending
//
//	any non-terminal state ──Complete()──▶ COMPLETED  (only with no calls outstanding)
//	any non-terminal state ──Fail()──────▶ FAILED
//	any non-terminal state ──Cancel()────▶ CANCELLED
//
// WAITING is the important one: the trajectory has no queued call and no call
// running, but the agent has not said it is done. It may be thinking, waiting
// on an external tool, or preparing its next LLM call. An empty queue is never
// treated as completion; only an explicit Complete() is.
type Status int

const (
	StatusCreated Status = iota
	StatusReady
	StatusRunning
	StatusWaiting
	StatusCompleted
	StatusFailed
	StatusCancelled
)

func (s Status) String() string {
	switch s {
	case StatusCreated:
		return "CREATED"
	case StatusReady:
		return "READY"
	case StatusRunning:
		return "RUNNING"
	case StatusWaiting:
		return "WAITING"
	case StatusCompleted:
		return "COMPLETED"
	case StatusFailed:
		return "FAILED"
	case StatusCancelled:
		return "CANCELLED"
	}
	return "UNKNOWN"
}

// Terminal reports whether no further transition is possible.
func (s Status) Terminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusCancelled
}

// CanTransition lists every legal state change. Anything not listed is a bug
// in the caller, and the trajectory methods refuse it.
func CanTransition(from, to Status) bool {
	if from.Terminal() {
		return false
	}
	if from == to {
		return true
	}
	switch to {
	case StatusReady:
		// a call was added (from CREATED/WAITING) or a running call finished
		// while more calls are queued (from RUNNING)
		return from == StatusCreated || from == StatusWaiting || from == StatusRunning
	case StatusRunning:
		return from == StatusReady
	case StatusWaiting:
		return from == StatusRunning
	case StatusCompleted:
		// completing a trajectory that never made a call is allowed (an agent
		// may decide it has nothing to do)
		return from == StatusWaiting || from == StatusCreated
	case StatusFailed, StatusCancelled:
		return true
	}
	return false
}

// TransitionError is returned when a lifecycle operation is not allowed in
// the current state.
type TransitionError struct {
	TrajectoryID string
	From, To     Status
	Reason       string
}

func (e *TransitionError) Error() string {
	msg := fmt.Sprintf("trajectory %s: cannot go from %s to %s", e.TrajectoryID, e.From, e.To)
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}
