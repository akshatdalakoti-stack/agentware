package agent

import (
	"errors"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func at(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

func newCall(ct CallType) *Call {
	return &Call{Type: ct, Notify: make(chan CallResult, 1)}
}

// runOne adds, dispatches and finishes one call.
func runOne(t *testing.T, tr *Trajectory, ct CallType, startMs, endMs int, err error) *Call {
	t.Helper()
	c := newCall(ct)
	if e := tr.AddCall(c, at(startMs)); e != nil {
		t.Fatalf("AddCall: %v", e)
	}
	if e := tr.Dispatch(c, at(startMs)); e != nil {
		t.Fatalf("Dispatch: %v", e)
	}
	if e := tr.Finish(c, "ok", err, at(endMs)); e != nil {
		t.Fatalf("Finish: %v", e)
	}
	return c
}

func TestLifecycleFiveCalls(t *testing.T) {
	tr := NewTrajectory(TrajectorySpec{ID: "a", EstimatedTotalCalls: 5}, 1, at(0))
	if tr.Status != StatusCreated {
		t.Fatalf("new trajectory status = %s, want CREATED", tr.Status)
	}
	types := []CallType{LLM, Tool, LLM, Tool, LLM}
	for i, ct := range types {
		runOne(t, tr, ct, i*100, i*100+50, nil)
		if tr.Status != StatusWaiting {
			t.Fatalf("after call %d status = %s, want WAITING", i, tr.Status)
		}
	}
	if tr.CompletedCalls != 5 || tr.SubmittedCalls != 5 {
		t.Fatalf("counts: completed %d submitted %d", tr.CompletedCalls, tr.SubmittedCalls)
	}
	if err := tr.Complete(at(1000)); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if tr.Status != StatusCompleted {
		t.Fatalf("status = %s", tr.Status)
	}
	if tr.AccumulatedExecTime != 250*time.Millisecond {
		t.Fatalf("exec time = %v, want 250ms", tr.AccumulatedExecTime)
	}
}

func TestLifecycleTwentyCalls(t *testing.T) {
	tr := NewTrajectory(TrajectorySpec{ID: "b", EstimatedTotalCalls: 20}, 1, at(0))
	for i := 0; i < 20; i++ {
		ct := LLM
		if i%2 == 1 {
			ct = Tool
		}
		runOne(t, tr, ct, i*10, i*10+5, nil)
	}
	if tr.Progress() != 1 {
		t.Fatalf("progress = %v, want 1", tr.Progress())
	}
	if err := tr.Complete(at(500)); err != nil {
		t.Fatal(err)
	}
}

func TestStatusTransitionsReadyRunningWaiting(t *testing.T) {
	tr := NewTrajectory(TrajectorySpec{ID: "c"}, 1, at(0))
	c := newCall(LLM)
	tr.AddCall(c, at(1))
	if tr.Status != StatusReady {
		t.Fatalf("after add: %s", tr.Status)
	}
	tr.Dispatch(c, at(2))
	if tr.Status != StatusRunning {
		t.Fatalf("after dispatch: %s", tr.Status)
	}
	// a call added while running keeps it RUNNING
	c2 := newCall(Tool)
	tr.AddCall(c2, at(3))
	if tr.Status != StatusRunning {
		t.Fatalf("add while running: %s", tr.Status)
	}
	tr.Finish(c, nil, nil, at(4))
	if tr.Status != StatusReady {
		t.Fatalf("finish with queued call: %s, want READY", tr.Status)
	}
	tr.Dispatch(c2, at(5))
	tr.Finish(c2, nil, nil, at(6))
	if tr.Status != StatusWaiting {
		t.Fatalf("finish with nothing left: %s, want WAITING", tr.Status)
	}
}

// An empty queue must not be read as "done": the agent may still add calls.
func TestEmptyQueueIsNotCompletion(t *testing.T) {
	tr := NewTrajectory(TrajectorySpec{ID: "d", EstimatedTotalCalls: 3}, 1, at(0))
	runOne(t, tr, LLM, 0, 10, nil)
	if tr.Status == StatusCompleted || tr.Status.Terminal() {
		t.Fatalf("trajectory ended on its own: %s", tr.Status)
	}
	if tr.Status != StatusWaiting {
		t.Fatalf("status = %s, want WAITING", tr.Status)
	}
	// the agent comes back later with another call: still accepted
	runOne(t, tr, Tool, 1000, 1010, nil)
	if tr.SubmittedCalls != 2 {
		t.Fatalf("submitted = %d", tr.SubmittedCalls)
	}
}

func TestCompleteRefusedWithOutstandingCalls(t *testing.T) {
	tr := NewTrajectory(TrajectorySpec{ID: "e"}, 1, at(0))
	c := newCall(LLM)
	tr.AddCall(c, at(0))
	if err := tr.Complete(at(1)); err == nil {
		t.Fatal("Complete accepted with a queued call")
	}
	tr.Dispatch(c, at(1))
	if err := tr.Complete(at(2)); err == nil {
		t.Fatal("Complete accepted with a running call")
	}
	var te *TransitionError
	if err := tr.Complete(at(2)); !errors.As(err, &te) {
		t.Fatalf("want TransitionError, got %v", err)
	}
}

func TestDispatchOutOfOrderRefused(t *testing.T) {
	tr := NewTrajectory(TrajectorySpec{ID: "f", MaxInFlight: 2}, 1, at(0))
	a := newCall(LLM)
	b := newCall(Tool)
	tr.AddCall(a, at(0))
	tr.AddCall(b, at(1))
	if err := tr.Dispatch(b, at(2)); err == nil {
		t.Fatal("second call dispatched before the first")
	}
	if err := tr.Dispatch(a, at(2)); err != nil {
		t.Fatal(err)
	}
}

func TestEndCancelsQueuedAndKeepsRunning(t *testing.T) {
	tr := NewTrajectory(TrajectorySpec{ID: "g", MaxInFlight: 1}, 1, at(0))
	a := newCall(LLM)
	b := newCall(Tool)
	tr.AddCall(a, at(0))
	tr.AddCall(b, at(0))
	tr.Dispatch(a, at(1))
	queued, running, err := tr.End(StatusCancelled, "cancelled", at(2))
	if err != nil {
		t.Fatal(err)
	}
	if len(queued) != 1 || queued[0] != b || b.Status != CallCancelled {
		t.Fatalf("queued calls not cancelled: %v", queued)
	}
	if len(running) != 1 || running[0] != a {
		t.Fatalf("running calls not returned")
	}
	if tr.Status != StatusCancelled {
		t.Fatalf("status %s", tr.Status)
	}
	if err := tr.AddCall(newCall(LLM), at(3)); err == nil {
		t.Fatal("AddCall accepted after cancel")
	}
	tr.FinishAfterEnd(a, "late", nil, at(4))
	if len(tr.Active) != 0 || a.Status != CallCancelled {
		t.Fatal("late call not recorded as cancelled")
	}
	if _, _, err := tr.End(StatusFailed, "x", at(5)); err == nil {
		t.Fatal("terminal state changed again")
	}
}

func TestFailedCallCounts(t *testing.T) {
	tr := NewTrajectory(TrajectorySpec{ID: "h"}, 1, at(0))
	c := runOne(t, tr, Tool, 0, 10, errors.New("boom"))
	if c.Status != CallFailed || tr.FailedCalls != 1 || tr.CompletedCalls != 0 {
		t.Fatalf("failed call not counted: status %s failed %d", c.Status, tr.FailedCalls)
	}
	// A failed call does not end the trajectory: the agent decides (retry or Fail).
	if tr.Status.Terminal() {
		t.Fatal("trajectory ended because one call failed")
	}
}

func TestProgress(t *testing.T) {
	tr := NewTrajectory(TrajectorySpec{ID: "p", EstimatedTotalCalls: 4}, 1, at(0))
	want := []float64{0.25, 0.5, 0.75, 1}
	for i := 0; i < 4; i++ {
		runOne(t, tr, LLM, i, i+1, nil)
		if tr.Progress() != want[i] {
			t.Fatalf("after %d calls progress %v want %v", i+1, tr.Progress(), want[i])
		}
	}
	// More calls than estimated: the denominator grows, progress never exceeds 1.
	runOne(t, tr, LLM, 10, 11, nil)
	if tr.Progress() != 1 {
		t.Fatalf("progress %v", tr.Progress())
	}
	// Unknown total: progress is relative to calls seen.
	u := NewTrajectory(TrajectorySpec{ID: "u"}, 1, at(0))
	if u.Progress() != 0 {
		t.Fatal("empty unknown trajectory should have progress 0")
	}
}

func TestCanTransitionTable(t *testing.T) {
	illegal := [][2]Status{
		{StatusCreated, StatusRunning},
		{StatusReady, StatusWaiting},
		{StatusRunning, StatusCompleted},
		{StatusCompleted, StatusReady},
		{StatusFailed, StatusCancelled},
		{StatusCancelled, StatusReady},
	}
	for _, p := range illegal {
		if CanTransition(p[0], p[1]) {
			t.Errorf("%s -> %s should be illegal", p[0], p[1])
		}
	}
	legal := [][2]Status{
		{StatusCreated, StatusReady},
		{StatusReady, StatusRunning},
		{StatusRunning, StatusWaiting},
		{StatusWaiting, StatusReady},
		{StatusWaiting, StatusCompleted},
		{StatusRunning, StatusCancelled},
		{StatusReady, StatusFailed},
	}
	for _, p := range legal {
		if !CanTransition(p[0], p[1]) {
			t.Errorf("%s -> %s should be legal", p[0], p[1])
		}
	}
}
