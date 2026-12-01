// Package scheduler contains the three dispatch policies compared in this
// project:
//
//   - FIFO:          request-level, oldest call first.
//   - PriorityGate:  request-level port of PriorityGate's PriorityScheduler
//     (tier, budget demotion, aging, VTC fair share, arrival).
//   - Trajectory:    trajectory-aware scheduling (TAS), the proposal.
//
// A policy only decides *which* call runs next. It never executes anything
// and never blocks. The engine calls every method while holding its own
// mutex, so policies are plain single-threaded data structures with no locks.
package scheduler

import (
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

// Policy is the interface the engine drives.
type Policy interface {
	Name() string

	// CallReady: call c was just added to trajectory t's queue.
	CallReady(t *agent.Trajectory, c *agent.Call, now time.Time)

	// Next removes and returns the call that should run now, or nil if
	// nothing may run. The engine then dispatches exactly that call.
	Next(now time.Time) *agent.Call

	// CallStarted: the call returned by Next has been dispatched and t's
	// queues already reflect it.
	CallStarted(t *agent.Trajectory, c *agent.Call, now time.Time)

	// CallFinished: c finished (any outcome) and t's counters and estimates
	// are already updated.
	CallFinished(t *agent.Trajectory, c *agent.Call, now time.Time)

	// TrajectoryChanged: t's estimate changed for another reason (for
	// example the agent revised its expected call count).
	TrajectoryChanged(t *agent.Trajectory, now time.Time)

	// TrajectoryRemoved: t ended (completed, failed, cancelled). Its queued
	// calls must never be returned by Next again.
	TrajectoryRemoved(t *agent.Trajectory, now time.Time)

	// QueuedCalls is the number of calls the policy may still return.
	QueuedCalls() int
}

// StatsReporter is implemented by policies that keep counters of their own.
type StatsReporter interface {
	Stats() map[string]float64
}

// millisSince converts a time to float milliseconds after an epoch. Policies
// use their creation time as epoch so the numbers stay small and precise.
func millisSince(epoch, t time.Time) float64 {
	return float64(t.Sub(epoch)) / float64(time.Millisecond)
}
