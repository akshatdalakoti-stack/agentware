package scheduler

import (
	"container/heap"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

// TASConfig holds the parameters of trajectory-aware scheduling. Each one is
// explained in docs/scheduling_algorithm.md.
type TASConfig struct {
	// AgingRate (alpha, dimensionless) is how many milliseconds of weighted
	// remaining work one millisecond of waiting cancels out.
	//   alpha = 0    : pure weighted shortest-remaining-work (can starve)
	//   alpha -> inf : oldest-runnable first, i.e. request-level FIFO
	AgingRate float64
	// TrajectoryAging selects what "waiting time" means in the score.
	//   false: only the wait of the trajectory's current call (resets every
	//          time the trajectory is served)
	//   true:  everything the trajectory has waited so far (sum of the queue
	//          waits of its earlier calls) plus the current wait. A long task
	//          then builds up credit across its steps instead of starting
	//          from zero at every step.
	TrajectoryAging bool
	// MaxWait is a hard fairness bound: a trajectory whose current call has
	// been runnable for at least MaxWait is dispatched before anything else
	// (oldest first). Zero disables the bound.
	MaxWait time.Duration
}

// DefaultTASConfig returns the defaults. AgingRate was chosen on separate
// tuning seeds (see docs/benchmark_results.md, "alpha sensitivity"); MaxWait
// is an operator bound, not a tuned constant.
func DefaultTASConfig() TASConfig {
	return TASConfig{AgingRate: DefaultAgingRate, TrajectoryAging: true, MaxWait: 30 * time.Second}
}

// DefaultAgingRate is the alpha used when none is given. Chosen with
// trajectory-level aging on tuning seeds 9000-9002: the largest mean-latency
// gain whose sustained-load p99 stays within FIFO's run-to-run range.
const DefaultAgingRate = 1.0

// TrajectoryPolicy is Trajectory-Aware Scheduling (TAS).
//
// It schedules trajectories, not calls. Every runnable trajectory (alive, has
// a queued call, under its in-flight limit) sits in two heaps:
//
//	byKey : smallest key first, key = R/w + alpha * readySince(ms)
//	byAge : smallest readySince first
//
// R is the trajectory's estimated remaining work in ms, w its priority
// weight. Ranking by key is the same as ranking by
//
//	score(now) = R/w - alpha * (now - readySince)
//
// because alpha*now is the same for every trajectory at a given instant. So
// waiting time is fully accounted for and the heap never needs re-sorting as
// time passes. A trajectory's key is recomputed whenever its own state
// changes (call added, started, finished, estimate revised).
//
// One dispatch = one call = one scheduling quantum. After dispatch a
// trajectory leaves the heaps; it comes back (with a fresh key) only when it
// is runnable again, so a trajectory with 20 queued calls cannot hold several
// workers unless its in-flight limit allows it, and even then each call is a
// separate decision against every other trajectory.
type TrajectoryPolicy struct {
	cfg     TASConfig
	epoch   time.Time
	entries map[string]*tasEntry
	byKey   keyHeap
	byAge   ageHeap
	queued  int

	dispatches    int
	capDispatches int // dispatches forced by MaxWait
}

// NewTrajectoryPolicy builds a TAS policy. now is used as the time origin.
func NewTrajectoryPolicy(cfg TASConfig, now time.Time) *TrajectoryPolicy {
	if cfg.AgingRate < 0 {
		cfg.AgingRate = 0
	}
	return &TrajectoryPolicy{cfg: cfg, epoch: now, entries: map[string]*tasEntry{}}
}

func (p *TrajectoryPolicy) Name() string { return "tas" }

// Key computes the scheduling key of a trajectory that became runnable at
// readySince. Exported for tests and documentation.
//
//	key = R/w + alpha*readySince                    (call-level aging)
//	key = R/w + alpha*(readySince - waitedBefore)   (trajectory-level aging)
//
// waitedBefore (the trajectory's accumulated queue wait) does not change
// while the trajectory sits in the heap, so the key stays time-invariant in
// both modes.
func (p *TrajectoryPolicy) Key(t *agent.Trajectory, readySince time.Time) float64 {
	agingTime := millisSince(p.epoch, readySince)
	if p.cfg.TrajectoryAging {
		agingTime -= float64(t.AccumulatedWaitTime) / float64(time.Millisecond)
	}
	return t.EstimatedRemainingWork/t.BasePriority + p.cfg.AgingRate*agingTime
}

func (p *TrajectoryPolicy) entryFor(t *agent.Trajectory) *tasEntry {
	e, ok := p.entries[t.ID]
	if !ok {
		e = &tasEntry{t: t, keyIndex: -1, ageIndex: -1}
		p.entries[t.ID] = e
	}
	return e
}

// refresh puts e in the heaps if it just became runnable, re-keys it if it was
// already there, or leaves it out if it is not runnable.
func (p *TrajectoryPolicy) refresh(e *tasEntry, now time.Time) {
	runnable := e.t.Runnable()
	if e.inHeaps() {
		if !runnable {
			p.removeFromHeaps(e)
			return
		}
		// still waiting since the same moment, but R may have changed
		e.key = p.Key(e.t, e.readySince)
		heap.Fix(&p.byKey, e.keyIndex)
		heap.Fix(&p.byAge, e.ageIndex)
		return
	}
	if runnable {
		e.readySince = now
		e.key = p.Key(e.t, now)
		heap.Push(&p.byKey, e)
		heap.Push(&p.byAge, e)
	}
}

func (p *TrajectoryPolicy) removeFromHeaps(e *tasEntry) {
	if e.keyIndex >= 0 {
		heap.Remove(&p.byKey, e.keyIndex)
	}
	if e.ageIndex >= 0 {
		heap.Remove(&p.byAge, e.ageIndex)
	}
}

func (p *TrajectoryPolicy) CallReady(t *agent.Trajectory, c *agent.Call, now time.Time) {
	e := p.entryFor(t)
	e.queued++
	p.queued++
	p.refresh(e, now)
}

// Next picks a trajectory and returns its oldest queued call.
//
//  1. If the trajectory that has been runnable longest has waited at least
//     MaxWait, it goes first (fairness bound).
//  2. Otherwise the trajectory with the smallest key goes.
//
// O(log n) in the number of runnable trajectories.
func (p *TrajectoryPolicy) Next(now time.Time) *agent.Call {
	if len(p.byKey) == 0 {
		return nil
	}
	var chosen *tasEntry
	if p.cfg.MaxWait > 0 {
		oldest := p.byAge[0]
		if now.Sub(oldest.readySince) >= p.cfg.MaxWait {
			chosen = oldest
			p.capDispatches++
		}
	}
	if chosen == nil {
		chosen = p.byKey[0]
	}
	p.removeFromHeaps(chosen)
	chosen.queued--
	p.queued--
	p.dispatches++
	return chosen.t.Pending[0]
}

// CallStarted: with an in-flight limit above one the trajectory may still be
// runnable; it re-enters with readySince = now, i.e. it has just been served.
func (p *TrajectoryPolicy) CallStarted(t *agent.Trajectory, c *agent.Call, now time.Time) {
	p.refresh(p.entryFor(t), now)
}

// CallFinished: progress and remaining work changed, and an in-flight slot
// was freed. Re-evaluate this trajectory.
func (p *TrajectoryPolicy) CallFinished(t *agent.Trajectory, c *agent.Call, now time.Time) {
	e, ok := p.entries[t.ID]
	if !ok {
		return
	}
	p.refresh(e, now)
}

func (p *TrajectoryPolicy) TrajectoryChanged(t *agent.Trajectory, now time.Time) {
	e, ok := p.entries[t.ID]
	if !ok {
		return
	}
	p.refresh(e, now)
}

// TrajectoryRemoved drops a finished trajectory from every structure, so it
// can never be scheduled again.
func (p *TrajectoryPolicy) TrajectoryRemoved(t *agent.Trajectory, now time.Time) {
	e, ok := p.entries[t.ID]
	if !ok {
		return
	}
	p.removeFromHeaps(e)
	p.queued -= e.queued
	delete(p.entries, t.ID)
}

func (p *TrajectoryPolicy) QueuedCalls() int { return p.queued }

// RunnableTrajectories is the number of trajectories in the heaps.
func (p *TrajectoryPolicy) RunnableTrajectories() int { return len(p.byKey) }

// Tracked is the number of live trajectories the policy knows about.
func (p *TrajectoryPolicy) Tracked() int { return len(p.entries) }

func (p *TrajectoryPolicy) Stats() map[string]float64 {
	return map[string]float64{
		"dispatches":     float64(p.dispatches),
		"cap_dispatches": float64(p.capDispatches),
	}
}
