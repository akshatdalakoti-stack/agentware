package scheduler

import (
	"math/rand/v2"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

func ms(n int) time.Time { return base.Add(time.Duration(n) * time.Millisecond) }

// harness drives a TAS policy the way the engine does, with a fake clock.
type harness struct {
	t *testing.T
	p *TrajectoryPolicy
}

func newHarness(t *testing.T, cfg TASConfig) *harness {
	return &harness{t: t, p: NewTrajectoryPolicy(cfg, base)}
}

// traj makes a trajectory whose remaining work is fixed at work ms.
func (h *harness) traj(id string, work float64, prio float64, limit int) *agent.Trajectory {
	tr := agent.NewTrajectory(agent.TrajectorySpec{ID: id, BasePriority: prio, MaxInFlight: limit}, 1, base)
	tr.EstimatedRemainingWork = work
	return tr
}

func (h *harness) add(tr *agent.Trajectory, now time.Time) *agent.Call {
	c := &agent.Call{Type: agent.LLM, Notify: make(chan agent.CallResult, 1)}
	if err := tr.AddCall(c, now); err != nil {
		h.t.Fatal(err)
	}
	h.p.CallReady(tr, c, now)
	return c
}

// dispatch asks for the next call and starts it, returning its trajectory ID
// ("" if nothing was runnable).
func (h *harness) dispatch(trajs map[string]*agent.Trajectory, now time.Time) (string, *agent.Call) {
	c := h.p.Next(now)
	if c == nil {
		return "", nil
	}
	tr := trajs[c.TrajectoryID]
	if err := tr.Dispatch(c, now); err != nil {
		h.t.Fatal(err)
	}
	h.p.CallStarted(tr, c, now)
	return tr.ID, c
}

func (h *harness) finish(tr *agent.Trajectory, c *agent.Call, now time.Time) {
	if err := tr.Finish(c, nil, nil, now); err != nil {
		h.t.Fatal(err)
	}
	h.p.CallFinished(tr, c, now)
}

func index(ts ...*agent.Trajectory) map[string]*agent.Trajectory {
	m := map[string]*agent.Trajectory{}
	for _, t := range ts {
		m[t.ID] = t
	}
	return m
}

// The example from the brief: A has 15 calls left, B 2, C 3 (equal call cost
// 100 ms, equal priority). TAS should serve B, then C, then A.
func TestTASPrefersLessRemainingWork(t *testing.T) {
	h := newHarness(t, TASConfig{AgingRate: 0.25})
	a := h.traj("A", 1500, 1, 1)
	b := h.traj("B", 200, 1, 1)
	c := h.traj("C", 300, 1, 1)
	all := index(a, b, c)
	h.add(a, ms(0))
	h.add(b, ms(0))
	h.add(c, ms(0))
	var order []string
	for i := 0; i < 3; i++ {
		id, _ := h.dispatch(all, ms(1))
		order = append(order, id)
	}
	if order[0] != "B" || order[1] != "C" || order[2] != "A" {
		t.Fatalf("order %v, want [B C A]", order)
	}
}

func TestTASPriorityWeight(t *testing.T) {
	h := newHarness(t, TASConfig{AgingRate: 0.25})
	low := h.traj("low", 400, 1, 1)
	high := h.traj("high", 400, 4, 1)
	h.add(low, ms(0))
	h.add(high, ms(0))
	if id, _ := h.dispatch(index(low, high), ms(0)); id != "high" {
		t.Fatalf("equal work: picked %s, want high", id)
	}
	// weighted: 600/4 = 150 beats 200/1 = 200
	h2 := newHarness(t, TASConfig{AgingRate: 0.25})
	big := h2.traj("bigHigh", 600, 4, 1)
	small := h2.traj("smallLow", 200, 1, 1)
	h2.add(big, ms(0))
	h2.add(small, ms(0))
	if id, _ := h2.dispatch(index(big, small), ms(0)); id != "bigHigh" {
		t.Fatalf("picked %s, want bigHigh (R/w 150 < 200)", id)
	}
}

// Aging: with alpha = 1, a long trajectory that became runnable at t=0 beats a
// short one that became runnable more than (1000-100) ms later.
func TestTASAging(t *testing.T) {
	cases := []struct {
		shortReadyAt int
		want         string
	}{
		{shortReadyAt: 800, want: "short"}, // 1000+0 > 100+800
		{shortReadyAt: 950, want: "long"},  // 1000+0 < 100+950
	}
	for _, tc := range cases {
		h := newHarness(t, TASConfig{AgingRate: 1})
		long := h.traj("long", 1000, 1, 1)
		short := h.traj("short", 100, 1, 1)
		h.add(long, ms(0))
		h.add(short, ms(tc.shortReadyAt))
		if id, _ := h.dispatch(index(long, short), ms(tc.shortReadyAt)); id != tc.want {
			t.Fatalf("short ready at %d ms: picked %s, want %s", tc.shortReadyAt, id, tc.want)
		}
	}
}

// Ranking by key must equal ranking by score(now) = R/w - alpha*(now-ready)
// at any instant: this is what lets TAS use a heap with time-dependent scores.
func TestTASKeyOrderEqualsScoreOrderAtAnyTime(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for trial := 0; trial < 200; trial++ {
		alpha := rng.Float64() * 3
		p := NewTrajectoryPolicy(TASConfig{AgingRate: alpha}, base)
		type item struct {
			work, prio float64
			ready      time.Time
		}
		var items []item
		for i := 0; i < 20; i++ {
			items = append(items, item{rng.Float64() * 5000, float64(1 + rng.IntN(4)), ms(rng.IntN(10000))})
		}
		now := ms(10000 + rng.IntN(5000))
		byKey := make([]int, len(items))
		byScore := make([]int, len(items))
		for i := range items {
			byKey[i] = i
			byScore[i] = i
		}
		key := func(i int) float64 {
			tr := &agent.Trajectory{EstimatedRemainingWork: items[i].work, BasePriority: items[i].prio}
			return p.Key(tr, items[i].ready)
		}
		score := func(i int) float64 {
			waited := float64(now.Sub(items[i].ready)) / float64(time.Millisecond)
			return items[i].work/items[i].prio - alpha*waited
		}
		sort.SliceStable(byKey, func(a, b int) bool { return key(byKey[a]) < key(byKey[b]) })
		sort.SliceStable(byScore, func(a, b int) bool { return score(byScore[a]) < score(byScore[b]) })
		for i := range byKey {
			if byKey[i] != byScore[i] {
				// equal within float rounding is acceptable
				d := key(byKey[i]) - key(byScore[i])
				if d > 1e-6 || d < -1e-6 {
					t.Fatalf("trial %d: key order differs from score order at %d", trial, i)
				}
			}
		}
	}
}

// Under a continuous stream of short trajectories, pure SRPT (alpha = 0, no
// cap) starves a long one; aging or the max-wait cap prevents it.
func TestTASStarvationPrevention(t *testing.T) {
	run := func(cfg TASConfig) (servedAt int, served bool) {
		h := newHarness(t, cfg)
		long := h.traj("long", 5000, 1, 1)
		all := index(long)
		h.add(long, ms(0))
		// one worker, every call takes 10 ms, a new short trajectory with
		// 50 ms of work arrives every 10 ms
		for step := 0; step < 2000; step++ {
			now := ms(step * 10)
			s := h.traj("s"+strconv.Itoa(step), 50, 1, 1)
			all[s.ID] = s
			h.add(s, now)
			id, c := h.dispatch(all, now)
			if id == "long" {
				return step * 10, true
			}
			h.finish(all[id], c, ms(step*10+10))
			h.p.TrajectoryRemoved(all[id], ms(step*10+10))
		}
		return 0, false
	}
	if _, served := run(TASConfig{AgingRate: 0}); served {
		t.Fatal("expected pure SRPT to starve the long trajectory in this setup")
	}
	at, served := run(TASConfig{AgingRate: 1})
	if !served {
		t.Fatal("aging did not prevent starvation")
	}
	// bound: long waits until 5000 - alpha*w <= 50 + 0 -> about 4950 ms
	if at > 5000 {
		t.Fatalf("long trajectory served at %d ms, aging bound is ~4950 ms", at)
	}
	capAt, served := run(TASConfig{AgingRate: 0, MaxWait: 300 * time.Millisecond})
	if !served || capAt > 310 {
		t.Fatalf("max-wait cap: served=%v at %d ms, want by ~300 ms", served, capAt)
	}
}

func TestTASRemovedTrajectoryNeverScheduled(t *testing.T) {
	h := newHarness(t, TASConfig{AgingRate: 0.25})
	a := h.traj("a", 100, 1, 1)
	b := h.traj("b", 500, 1, 1)
	h.add(a, ms(0))
	h.add(a, ms(0))
	h.add(b, ms(0))
	a.End(agent.StatusCancelled, "cancelled", ms(1))
	h.p.TrajectoryRemoved(a, ms(1))
	if h.p.QueuedCalls() != 1 {
		t.Fatalf("queued = %d, want 1", h.p.QueuedCalls())
	}
	if id, _ := h.dispatch(index(a, b), ms(2)); id != "b" {
		t.Fatalf("picked %s after a was removed", id)
	}
	if h.p.Tracked() != 1 { // b is still alive (running)
		t.Fatalf("tracked = %d", h.p.Tracked())
	}
}

func TestTASInFlightLimit(t *testing.T) {
	h := newHarness(t, TASConfig{AgingRate: 0.25})
	tr := h.traj("p", 100, 1, 2)
	all := index(tr)
	for i := 0; i < 5; i++ {
		h.add(tr, ms(0))
	}
	_, c1 := h.dispatch(all, ms(1))
	_, c2 := h.dispatch(all, ms(1))
	if c1 == nil || c2 == nil {
		t.Fatal("limit 2 should allow two calls in flight")
	}
	if id, _ := h.dispatch(all, ms(1)); id != "" {
		t.Fatal("third call dispatched beyond the in-flight limit")
	}
	h.finish(tr, c1, ms(5))
	if id, _ := h.dispatch(all, ms(5)); id != "p" {
		t.Fatal("freed slot not reused")
	}
	if c1.Seq != 0 || c2.Seq != 1 {
		t.Fatal("calls not dispatched in submission order")
	}
}

func TestTASSequentialOneAtATime(t *testing.T) {
	h := newHarness(t, TASConfig{AgingRate: 0.25})
	tr := h.traj("seq", 100, 1, 1)
	all := index(tr)
	h.add(tr, ms(0))
	h.add(tr, ms(0))
	_, c := h.dispatch(all, ms(0))
	if id, _ := h.dispatch(all, ms(0)); id != "" {
		t.Fatal("sequential trajectory ran two calls at once")
	}
	h.finish(tr, c, ms(10))
	_, c2 := h.dispatch(all, ms(10))
	if c2 == nil || c2.Seq != 1 {
		t.Fatal("second call not dispatched after the first finished")
	}
}

// A trajectory that has gone quiet (WAITING) becomes schedulable again as
// soon as the agent adds a call.
func TestTASDynamicCallBecomesSchedulable(t *testing.T) {
	h := newHarness(t, TASConfig{AgingRate: 0.25})
	tr := h.traj("d", 100, 1, 1)
	all := index(tr)
	h.add(tr, ms(0))
	_, c := h.dispatch(all, ms(0))
	h.finish(tr, c, ms(10))
	if tr.Status != agent.StatusWaiting || h.p.RunnableTrajectories() != 0 {
		t.Fatal("expected WAITING and nothing runnable")
	}
	h.add(tr, ms(50))
	if id, _ := h.dispatch(all, ms(50)); id != "d" {
		t.Fatal("dynamically added call was not scheduled")
	}
}

// Ranking is re-evaluated when a trajectory's estimate changes.
func TestTASReevaluatesOnEstimateChange(t *testing.T) {
	h := newHarness(t, TASConfig{AgingRate: 0.25})
	a := h.traj("a", 100, 1, 1)
	b := h.traj("b", 300, 1, 1)
	h.add(a, ms(0))
	h.add(b, ms(0))
	a.EstimatedRemainingWork = 900 // agent revised its plan upward
	h.p.TrajectoryChanged(a, ms(1))
	if id, _ := h.dispatch(index(a, b), ms(1)); id != "b" {
		t.Fatalf("picked %s, want b after a's estimate grew", id)
	}
}

func TestTASTieBreakByProgress(t *testing.T) {
	h := newHarness(t, TASConfig{AgingRate: 0})
	a := h.traj("a", 200, 1, 1)
	b := h.traj("b", 200, 1, 1)
	a.EstimatedTotalCalls, a.CompletedCalls = 10, 2
	b.EstimatedTotalCalls, b.CompletedCalls = 10, 8
	h.add(a, ms(0))
	h.add(b, ms(0))
	if id, _ := h.dispatch(index(a, b), ms(0)); id != "b" {
		t.Fatal("equal keys: the further-along trajectory should go first")
	}
}

// Trajectory-level aging: a trajectory that has already waited a lot in
// earlier steps outranks a fresh one with somewhat less remaining work.
func TestTASTrajectoryAgingUsesAccumulatedWait(t *testing.T) {
	for _, mode := range []bool{false, true} {
		h := newHarness(t, TASConfig{AgingRate: 1, TrajectoryAging: mode})
		veteran := h.traj("veteran", 1000, 1, 1)
		veteran.AccumulatedWaitTime = 900 * time.Millisecond // waited in earlier steps
		fresh := h.traj("fresh", 300, 1, 1)
		h.add(veteran, ms(0))
		h.add(fresh, ms(0))
		id, _ := h.dispatch(index(veteran, fresh), ms(0))
		// call-level: 1000 vs 300 -> fresh; trajectory-level: 1000-900=100 vs 300 -> veteran
		want := "fresh"
		if mode {
			want = "veteran"
		}
		if id != want {
			t.Fatalf("TrajectoryAging=%v: picked %s, want %s", mode, id, want)
		}
	}
}
