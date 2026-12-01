package scheduler

import (
	"testing"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

func TestFIFOOrderAcrossTrajectories(t *testing.T) {
	p := NewFIFO()
	var calls []*agent.Call
	trajs := []*agent.Trajectory{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	for i := 0; i < 9; i++ {
		c := &agent.Call{Status: agent.CallPending, EnqueueSeq: uint64(i)}
		calls = append(calls, c)
		p.CallReady(trajs[i%3], c, base)
	}
	for i := 0; i < 9; i++ {
		got := p.Next(base)
		if got != calls[i] {
			t.Fatalf("pick %d not the oldest call", i)
		}
		got.Status = agent.CallRunning
	}
	if p.Next(base) != nil {
		t.Fatal("queue should be empty")
	}
}

func TestFIFOSkipsCancelledAndCompacts(t *testing.T) {
	p := NewFIFO()
	tr := &agent.Trajectory{ID: "a"}
	keep := &agent.Call{Status: agent.CallPending}
	for i := 0; i < 1000; i++ {
		c := &agent.Call{Status: agent.CallPending}
		p.CallReady(tr, c, base)
		c.Status = agent.CallCancelled
	}
	tr.Status = agent.StatusCancelled
	p.TrajectoryRemoved(tr, base)
	if p.QueuedCalls() != 0 {
		t.Fatalf("live count %d after cancel", p.QueuedCalls())
	}
	p.CallReady(&agent.Trajectory{ID: "b"}, keep, base)
	if p.Next(base) != keep {
		t.Fatal("did not skip cancelled calls")
	}
	if len(p.queue) != 0 || p.head != 0 {
		t.Fatalf("queue not compacted: len %d head %d", len(p.queue), p.head)
	}
}
