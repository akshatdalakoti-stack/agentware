package scheduler

import (
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

// FIFOPolicy is the conventional request-level baseline: every call goes into
// one shared queue and the oldest call runs first. It knows nothing about
// trajectories.
type FIFOPolicy struct {
	queue []*agent.Call
	head  int // index of the oldest live entry; entries before it are consumed
	live  int // calls in the queue that are still pending
}

// NewFIFO builds an empty FIFO policy.
func NewFIFO() *FIFOPolicy {
	return &FIFOPolicy{}
}

func (p *FIFOPolicy) Name() string { return "fifo" }

func (p *FIFOPolicy) CallReady(t *agent.Trajectory, c *agent.Call, now time.Time) {
	p.queue = append(p.queue, c)
	p.live++
}

// Next pops from the head. Calls of trajectories that ended while queued are
// skipped here instead of being searched for and removed at cancel time
// ("lazy deletion"), which keeps every operation O(1) amortised.
func (p *FIFOPolicy) Next(now time.Time) *agent.Call {
	for p.head < len(p.queue) {
		c := p.queue[p.head]
		p.queue[p.head] = nil // let the garbage collector have it
		p.head++
		if c.Status == agent.CallPending {
			p.live--
			p.compact()
			return c
		}
	}
	p.compact()
	return nil
}

// compact drops the consumed prefix once it is at least half the slice, so the
// backing array does not grow without bound.
func (p *FIFOPolicy) compact() {
	if p.head == 0 {
		return
	}
	if p.head == len(p.queue) {
		p.queue = p.queue[:0]
		p.head = 0
		return
	}
	if p.head*2 >= len(p.queue) {
		remaining := len(p.queue) - p.head
		copy(p.queue, p.queue[p.head:])
		for i := remaining; i < len(p.queue); i++ {
			p.queue[i] = nil
		}
		p.queue = p.queue[:remaining]
		p.head = 0
	}
}

func (p *FIFOPolicy) CallStarted(t *agent.Trajectory, c *agent.Call, now time.Time)  {}
func (p *FIFOPolicy) CallFinished(t *agent.Trajectory, c *agent.Call, now time.Time) {}
func (p *FIFOPolicy) TrajectoryChanged(t *agent.Trajectory, now time.Time)           {}

// TrajectoryRemoved only fixes the live count; the entries themselves are
// skipped lazily by Next. The engine has already marked them CallCancelled.
func (p *FIFOPolicy) TrajectoryRemoved(t *agent.Trajectory, now time.Time) {
	if t.Status == agent.StatusCompleted {
		return // Complete() is only allowed with nothing queued
	}
	p.recount()
}

func (p *FIFOPolicy) recount() {
	n := 0
	for i := p.head; i < len(p.queue); i++ {
		if p.queue[i].Status == agent.CallPending {
			n++
		}
	}
	p.live = n
}

func (p *FIFOPolicy) QueuedCalls() int { return p.live }
