package agent

import (
	"math"
	"testing"
	"time"
)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestEWMA(t *testing.T) {
	e := NewEstimator(EstimatorConfig{Alpha: 0.5})
	e.ObserveCall(LLM, 100*time.Millisecond) // seeds
	e.ObserveCall(LLM, 300*time.Millisecond) // 0.5*300 + 0.5*100
	if !near(e.TypeMeanMs(LLM), 200) {
		t.Fatalf("LLM mean = %v, want 200", e.TypeMeanMs(LLM))
	}
	// tool not seen yet: borrows the LLM average
	if !near(e.TypeMeanMs(Tool), 200) {
		t.Fatalf("tool fallback = %v", e.TypeMeanMs(Tool))
	}
	e.ObserveCall(Tool, 40*time.Millisecond)
	if !near(e.TypeMeanMs(Tool), 40) {
		t.Fatalf("tool mean = %v", e.TypeMeanMs(Tool))
	}
}

func TestColdStartFallsBackToCallCount(t *testing.T) {
	e := NewEstimator(EstimatorConfig{ColdStartCallTime: 100 * time.Millisecond})
	a := NewTrajectory(TrajectorySpec{ID: "a", EstimatedTotalCalls: 10}, 1, t0)
	b := NewTrajectory(TrajectorySpec{ID: "b", EstimatedTotalCalls: 4}, 1, t0)
	e.Update(a)
	e.Update(b)
	if !a.RemainingWorkFromCounts {
		t.Fatal("expected count-based estimate before any observation")
	}
	// proportional to remaining call count
	if !near(a.EstimatedRemainingWork/b.EstimatedRemainingWork, 10.0/4.0) {
		t.Fatalf("work ratio %v, want 2.5", a.EstimatedRemainingWork/b.EstimatedRemainingWork)
	}
	if a.EstimatedRemainingCalls != 10 || b.EstimatedRemainingCalls != 4 {
		t.Fatal("remaining calls wrong")
	}
}

// Remaining work must shrink as calls complete and follow the formula
// known pending + future x blended mean.
func TestRemainingWorkUpdates(t *testing.T) {
	e := NewEstimator(EstimatorConfig{Alpha: 1}) // alpha 1: mean = last sample
	e.ObserveCall(LLM, 300*time.Millisecond)
	e.ObserveCall(Tool, 100*time.Millisecond)

	tr := NewTrajectory(TrajectorySpec{ID: "w", EstimatedTotalCalls: 6}, 1, t0)
	e.Update(tr)
	// nothing seen in this trajectory, global mix is 1 LLM : 1 tool -> 200 ms
	if !near(tr.EstimatedRemainingWork, 6*200) {
		t.Fatalf("initial work %v, want 1200", tr.EstimatedRemainingWork)
	}

	c := newCall(LLM)
	tr.AddCall(c, at(0))
	e.Update(tr)
	// 1 known LLM (300) + 5 future at this trajectory's mix (100% LLM so far)
	if !near(tr.EstimatedRemainingWork, 300+5*300) {
		t.Fatalf("after add %v, want 1800", tr.EstimatedRemainingWork)
	}

	tr.Dispatch(c, at(0))
	tr.Finish(c, nil, nil, at(300))
	e.ObserveCall(LLM, 300*time.Millisecond)
	e.Update(tr)
	if !near(tr.EstimatedRemainingCalls, 5) {
		t.Fatalf("remaining calls %v, want 5", tr.EstimatedRemainingCalls)
	}
	before := tr.EstimatedRemainingWork

	c2 := newCall(Tool)
	tr.AddCall(c2, at(300))
	tr.Dispatch(c2, at(300))
	tr.Finish(c2, nil, nil, at(400))
	e.ObserveCall(Tool, 100*time.Millisecond)
	e.Update(tr)
	if tr.EstimatedRemainingWork >= before {
		t.Fatalf("remaining work did not shrink: %v -> %v", before, tr.EstimatedRemainingWork)
	}
	// 4 future calls, trajectory mix 50/50 -> 4 x 200
	if !near(tr.EstimatedRemainingWork, 800) {
		t.Fatalf("work %v, want 800", tr.EstimatedRemainingWork)
	}
}

func TestExplicitCallEstimateUsed(t *testing.T) {
	e := NewEstimator(EstimatorConfig{Alpha: 1})
	e.ObserveCall(LLM, 300*time.Millisecond)
	tr := NewTrajectory(TrajectorySpec{ID: "x", EstimatedTotalCalls: 1}, 1, t0)
	c := newCall(LLM)
	c.EstimatedExecTime = 50 * time.Millisecond
	tr.AddCall(c, t0)
	e.Update(tr)
	if !near(tr.EstimatedRemainingWork, 50) {
		t.Fatalf("work %v, want 50 (the call's own estimate)", tr.EstimatedRemainingWork)
	}
}

func TestUnknownTotalUsesHistoryAndNeverNegative(t *testing.T) {
	e := NewEstimator(EstimatorConfig{Alpha: 1})
	e.ObserveCall(LLM, 100*time.Millisecond)
	tr := NewTrajectory(TrajectorySpec{ID: "y"}, 1, t0) // total unknown
	e.Update(tr)
	if tr.EstimatedRemainingWork != 0 {
		t.Fatalf("no hint, no history: want 0 future work, got %v", tr.EstimatedRemainingWork)
	}
	e.ObserveTrajectoryLength(8)
	e.Update(tr)
	if !near(tr.EstimatedRemainingCalls, 8) {
		t.Fatalf("history not used: %v", tr.EstimatedRemainingCalls)
	}
	// Agent overshoots its estimate: remaining never goes negative.
	o := NewTrajectory(TrajectorySpec{ID: "o", EstimatedTotalCalls: 1}, 1, t0)
	for i := 0; i < 3; i++ {
		c := newCall(LLM)
		o.AddCall(c, at(i))
		o.Dispatch(c, at(i))
		o.Finish(c, nil, nil, at(i+1))
	}
	e.Update(o)
	if o.EstimatedRemainingWork < 0 || o.EstimatedRemainingCalls < 0 {
		t.Fatalf("negative estimate: %v %v", o.EstimatedRemainingWork, o.EstimatedRemainingCalls)
	}
}
