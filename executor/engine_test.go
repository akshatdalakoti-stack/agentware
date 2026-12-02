package executor

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
	"github.com/akshatdalakoti-stack/agentware/scheduler"
)

// ---------------------------------------------------------------------------
// test helpers

// script tells the test backend what to do with one call.
type script struct {
	delay   time.Duration
	fail    bool
	started chan struct{} // closed when the call starts (optional)
	release chan struct{} // the call blocks until closed (optional)
}

// testBackend executes scripted calls and records concurrency.
type testBackend struct {
	mu          sync.Mutex
	running     int
	maxRunning  int
	perTraj     map[string]int
	maxPerTraj  map[string]int
	startOrder  map[string][]int // trajectory -> Seq of calls in start order
	globalStart []string         // trajectory of every call, in start order
	cancelled   int
	totalCalls  int
	defaultWait time.Duration
}

func newTestBackend() *testBackend {
	return &testBackend{perTraj: map[string]int{}, maxPerTraj: map[string]int{}, startOrder: map[string][]int{}}
}

func (b *testBackend) Execute(ctx context.Context, c *agent.Call) (any, error) {
	b.mu.Lock()
	b.running++
	b.totalCalls++
	if b.running > b.maxRunning {
		b.maxRunning = b.running
	}
	b.perTraj[c.TrajectoryID]++
	if b.perTraj[c.TrajectoryID] > b.maxPerTraj[c.TrajectoryID] {
		b.maxPerTraj[c.TrajectoryID] = b.perTraj[c.TrajectoryID]
	}
	b.startOrder[c.TrajectoryID] = append(b.startOrder[c.TrajectoryID], c.Seq)
	b.globalStart = append(b.globalStart, c.TrajectoryID)
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		b.running--
		b.perTraj[c.TrajectoryID]--
		b.mu.Unlock()
	}()

	s, _ := c.Payload.(*script)
	if s == nil {
		s = &script{delay: b.defaultWait}
	}
	if s.started != nil {
		close(s.started)
	}
	if s.release != nil {
		select {
		case <-s.release:
		case <-ctx.Done():
			b.mu.Lock()
			b.cancelled++
			b.mu.Unlock()
			return nil, ctx.Err()
		}
	}
	if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			b.mu.Lock()
			b.cancelled++
			b.mu.Unlock()
			return nil, ctx.Err()
		}
	}
	if s.fail {
		return nil, errors.New("scripted failure")
	}
	return "ok", nil
}

type policyMaker struct {
	name string
	make func() scheduler.Policy
}

func allPolicies() []policyMaker {
	return []policyMaker{
		{"fifo", func() scheduler.Policy { return scheduler.NewFIFO() }},
		{"prioritygate", func() scheduler.Policy {
			return scheduler.NewPriorityGate(scheduler.DefaultPriorityGateConfig(), time.Now())
		}},
		{"tas", func() scheduler.Policy {
			return scheduler.NewTrajectoryPolicy(scheduler.DefaultTASConfig(), time.Now())
		}},
	}
}

func startEngine(t *testing.T, workers int, p scheduler.Policy, b Backend) *Engine {
	t.Helper()
	e := New(Config{Workers: workers}, p, b)
	if err := e.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		e.Shutdown(ctx)
	})
	return e
}

func wait(t *testing.T, ch <-chan agent.CallResult) agent.CallResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for a call result")
	}
	return agent.CallResult{}
}

// runSequential plays a sequential agent: n calls, one after another,
// alternating LLM and tool, then Complete.
func runSequential(t *testing.T, e *Engine, id string, n int, delay time.Duration) {
	t.Helper()
	if _, err := e.CreateTrajectory(agent.TrajectorySpec{ID: id, EstimatedTotalCalls: n}); err != nil {
		t.Errorf("create %s: %v", id, err)
		return
	}
	for i := 0; i < n; i++ {
		ct := agent.LLM
		if i%2 == 1 {
			ct = agent.Tool
		}
		ch, err := e.Submit(id, agent.CallSpec{Type: ct, Step: i, Payload: &script{delay: delay}})
		if err != nil {
			t.Errorf("submit %s/%d: %v", id, i, err)
			return
		}
		r := <-ch
		if r.Err != nil {
			t.Errorf("call %s/%d: %v", id, i, r.Err)
			return
		}
	}
	if err := e.Complete(id); err != nil {
		t.Errorf("complete %s: %v", id, err)
	}
}

// ---------------------------------------------------------------------------
// functional tests

func TestTrajectoryWithFiveAndTwentyCalls(t *testing.T) {
	for _, pm := range allPolicies() {
		t.Run(pm.name, func(t *testing.T) {
			e := startEngine(t, 2, pm.make(), newTestBackend())
			runSequential(t, e, "five", 5, time.Millisecond)
			runSequential(t, e, "twenty", 20, time.Millisecond)
			for _, tc := range []struct {
				id string
				n  int
			}{{"five", 5}, {"twenty", 20}} {
				info, err := e.Snapshot(tc.id)
				if err != nil {
					t.Fatal(err)
				}
				if info.Status != agent.StatusCompleted || info.CompletedCalls != tc.n || info.Progress != 1 {
					t.Fatalf("%s: status %s completed %d progress %v", tc.id, info.Status, info.CompletedCalls, info.Progress)
				}
				if info.EstimatedRemainingWork != 0 {
					t.Fatalf("%s: remaining work %v after completion", tc.id, info.EstimatedRemainingWork)
				}
			}
		})
	}
}

func TestDynamicCallAddedWhileRunning(t *testing.T) {
	for _, pm := range allPolicies() {
		t.Run(pm.name, func(t *testing.T) {
			b := newTestBackend()
			e := startEngine(t, 2, pm.make(), b)
			id, _ := e.CreateTrajectory(agent.TrajectorySpec{})
			first := &script{started: make(chan struct{}), release: make(chan struct{})}
			ch1, _ := e.Submit(id, agent.CallSpec{Type: agent.LLM, Payload: first})
			<-first.started
			// the agent adds a follow-up call while the first is still running
			ch2, err := e.Submit(id, agent.CallSpec{Type: agent.Tool, Step: 1})
			if err != nil {
				t.Fatal(err)
			}
			info, _ := e.Snapshot(id)
			if info.Status != agent.StatusRunning || info.PendingCalls != 1 {
				t.Fatalf("status %s pending %d", info.Status, info.PendingCalls)
			}
			close(first.release)
			if r := wait(t, ch1); r.Err != nil {
				t.Fatal(r.Err)
			}
			if r := wait(t, ch2); r.Err != nil {
				t.Fatal(r.Err)
			}
			if err := e.Complete(id); err != nil {
				t.Fatal(err)
			}
			if got := b.startOrder[id]; len(got) != 2 || got[0] != 0 || got[1] != 1 {
				t.Fatalf("start order %v", got)
			}
		})
	}
}

func TestFailedLLMAndToolCalls(t *testing.T) {
	for _, ct := range []agent.CallType{agent.LLM, agent.Tool} {
		for _, pm := range allPolicies() {
			t.Run(pm.name+"/"+ct.String(), func(t *testing.T) {
				e := startEngine(t, 1, pm.make(), newTestBackend())
				id, _ := e.CreateTrajectory(agent.TrajectorySpec{})
				ch, _ := e.Submit(id, agent.CallSpec{Type: ct, Payload: &script{fail: true}})
				r := wait(t, ch)
				if r.Err == nil {
					t.Fatal("expected a failure")
				}
				info, _ := e.Snapshot(id)
				if info.FailedCalls != 1 || info.Status != agent.StatusWaiting {
					t.Fatalf("failed %d status %s", info.FailedCalls, info.Status)
				}
				// the agent may retry: a new call on the same trajectory works
				ch2, _ := e.Submit(id, agent.CallSpec{Type: ct, Attempt: 1})
				if r := wait(t, ch2); r.Err != nil {
					t.Fatalf("retry failed: %v", r.Err)
				}
				// or give up
				if err := e.Fail(id, "gave up"); err != nil {
					t.Fatal(err)
				}
				info, _ = e.Snapshot(id)
				if info.Status != agent.StatusFailed {
					t.Fatalf("status %s", info.Status)
				}
				if _, err := e.Submit(id, agent.CallSpec{}); err == nil {
					t.Fatal("submit accepted on a failed trajectory")
				}
			})
		}
	}
}

func TestCancelActiveTrajectory(t *testing.T) {
	for _, pm := range allPolicies() {
		t.Run(pm.name, func(t *testing.T) {
			b := newTestBackend()
			e := startEngine(t, 1, pm.make(), b)
			id, _ := e.CreateTrajectory(agent.TrajectorySpec{MaxInFlight: 1})
			running := &script{started: make(chan struct{}), release: make(chan struct{})}
			ch1, _ := e.Submit(id, agent.CallSpec{Payload: running})
			<-running.started
			ch2, _ := e.Submit(id, agent.CallSpec{Step: 1}) // queued behind it
			if err := e.Cancel(id); err != nil {
				t.Fatal(err)
			}
			r1 := wait(t, ch1)
			r2 := wait(t, ch2)
			if r1.Err == nil || r2.Err == nil {
				t.Fatalf("both calls should report errors: %v, %v", r1.Err, r2.Err)
			}
			if !errors.Is(r2.Err, agent.ErrCancelled) {
				t.Fatalf("queued call error = %v", r2.Err)
			}
			info, _ := e.Snapshot(id)
			if info.Status != agent.StatusCancelled || info.ActiveCalls != 0 {
				t.Fatalf("status %s active %d", info.Status, info.ActiveCalls)
			}
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.cancelled != 1 {
				t.Fatalf("backend saw %d cancellations, want 1", b.cancelled)
			}
			if b.totalCalls != 1 {
				t.Fatalf("queued call was executed after cancel")
			}
		})
	}
}

func TestEmptyQueueDoesNotCompleteTrajectory(t *testing.T) {
	e := startEngine(t, 1, scheduler.NewTrajectoryPolicy(scheduler.DefaultTASConfig(), time.Now()), newTestBackend())
	id, _ := e.CreateTrajectory(agent.TrajectorySpec{EstimatedTotalCalls: 3})
	ch, _ := e.Submit(id, agent.CallSpec{})
	wait(t, ch)
	time.Sleep(20 * time.Millisecond)
	info, _ := e.Snapshot(id)
	if info.Status != agent.StatusWaiting {
		t.Fatalf("status %s, want WAITING", info.Status)
	}
	if info.EstimatedRemainingCalls != 2 {
		t.Fatalf("remaining calls %v, want 2", info.EstimatedRemainingCalls)
	}
}

func TestProgressAndEstimateThroughEngine(t *testing.T) {
	e := startEngine(t, 1, scheduler.NewTrajectoryPolicy(scheduler.DefaultTASConfig(), time.Now()), newTestBackend())
	id, _ := e.CreateTrajectory(agent.TrajectorySpec{EstimatedTotalCalls: 4})
	prevWork := -1.0
	for i := 0; i < 4; i++ {
		ch, _ := e.Submit(id, agent.CallSpec{Payload: &script{delay: 2 * time.Millisecond}})
		wait(t, ch)
		info, _ := e.Snapshot(id)
		if want := float64(i+1) / 4; info.Progress != want {
			t.Fatalf("progress %v, want %v", info.Progress, want)
		}
		if want := float64(3 - i); info.EstimatedRemainingCalls != want {
			t.Fatalf("remaining calls %v, want %v", info.EstimatedRemainingCalls, want)
		}
		if prevWork >= 0 && info.EstimatedRemainingWork >= prevWork && i > 0 {
			t.Fatalf("remaining work did not shrink: %v -> %v", prevWork, info.EstimatedRemainingWork)
		}
		prevWork = info.EstimatedRemainingWork
	}
}

func TestUpdateEstimate(t *testing.T) {
	e := startEngine(t, 1, scheduler.NewTrajectoryPolicy(scheduler.DefaultTASConfig(), time.Now()), newTestBackend())
	id, _ := e.CreateTrajectory(agent.TrajectorySpec{EstimatedTotalCalls: 2})
	if err := e.UpdateEstimate(id, 10); err != nil {
		t.Fatal(err)
	}
	info, _ := e.Snapshot(id)
	if info.EstimatedRemainingCalls != 10 {
		t.Fatalf("remaining calls %v", info.EstimatedRemainingCalls)
	}
}

// ---------------------------------------------------------------------------
// scheduling behaviour through the engine

func TestConcurrentExecutionAcrossTrajectories(t *testing.T) {
	for _, pm := range allPolicies() {
		t.Run(pm.name, func(t *testing.T) {
			b := newTestBackend()
			e := startEngine(t, 4, pm.make(), b)
			var wg sync.WaitGroup
			start := time.Now()
			for i := 0; i < 4; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					runSequential(t, e, fmt.Sprintf("c%d", i), 1, 100*time.Millisecond)
				}(i)
			}
			wg.Wait()
			elapsed := time.Since(start)
			if b.maxRunning != 4 {
				t.Fatalf("max concurrent calls %d, want 4", b.maxRunning)
			}
			if elapsed > 300*time.Millisecond {
				t.Fatalf("4 parallel 100 ms calls took %v", elapsed)
			}
		})
	}
}

func TestPerTrajectoryInFlightLimitTAS(t *testing.T) {
	b := newTestBackend()
	e := startEngine(t, 8, scheduler.NewTrajectoryPolicy(scheduler.DefaultTASConfig(), time.Now()), b)
	id, _ := e.CreateTrajectory(agent.TrajectorySpec{MaxInFlight: 2})
	seq, _ := e.CreateTrajectory(agent.TrajectorySpec{}) // default limit 1
	var chans []<-chan agent.CallResult
	for i := 0; i < 6; i++ {
		ch, _ := e.Submit(id, agent.CallSpec{Step: i, Payload: &script{delay: 20 * time.Millisecond}})
		chans = append(chans, ch)
		ch2, _ := e.Submit(seq, agent.CallSpec{Step: i, Payload: &script{delay: 20 * time.Millisecond}})
		chans = append(chans, ch2)
	}
	for _, ch := range chans {
		wait(t, ch)
	}
	if b.maxPerTraj[id] != 2 {
		t.Fatalf("limit-2 trajectory peaked at %d in flight", b.maxPerTraj[id])
	}
	if b.maxPerTraj[seq] != 1 {
		t.Fatalf("sequential trajectory peaked at %d in flight", b.maxPerTraj[seq])
	}
	for _, tid := range []string{id, seq} {
		order := b.startOrder[tid]
		for i := 1; i < len(order); i++ {
			if order[i] < order[i-1] {
				t.Fatalf("%s started out of order: %v", tid, order)
			}
		}
	}
}

// With one worker, TAS must pick the trajectory with the least remaining
// work among those waiting, where FIFO picks the oldest call.
func TestShortTrajectoryFirstUnderTAS(t *testing.T) {
	run := func(p scheduler.Policy) []string {
		b := newTestBackend()
		e := startEngine(t, 1, p, b)
		// teach the estimator a call time so estimates are in ms
		warm, _ := e.CreateTrajectory(agent.TrajectorySpec{ID: "warm"})
		block := &script{started: make(chan struct{}), release: make(chan struct{}), delay: 0}
		chw, _ := e.Submit(warm, agent.CallSpec{Payload: block})
		<-block.started
		// while the worker is busy: long (20 calls left) submitted first, short (2) second
		long, _ := e.CreateTrajectory(agent.TrajectorySpec{ID: "long", EstimatedTotalCalls: 20})
		short, _ := e.CreateTrajectory(agent.TrajectorySpec{ID: "short", EstimatedTotalCalls: 2})
		chl, _ := e.Submit(long, agent.CallSpec{Payload: &script{delay: time.Millisecond}})
		chs, _ := e.Submit(short, agent.CallSpec{Payload: &script{delay: time.Millisecond}})
		var mu sync.Mutex
		var order []string
		var wg sync.WaitGroup
		for name, ch := range map[string]<-chan agent.CallResult{"long": chl, "short": chs} {
			wg.Add(1)
			go func(name string, ch <-chan agent.CallResult) {
				defer wg.Done()
				<-ch
				mu.Lock()
				order = append(order, name)
				mu.Unlock()
			}(name, ch)
		}
		close(block.release)
		<-chw
		wg.Wait()
		return order
	}
	if got := run(scheduler.NewFIFO()); got[0] != "long" {
		t.Fatalf("FIFO order %v, want long first", got)
	}
	if got := run(scheduler.NewTrajectoryPolicy(scheduler.DefaultTASConfig(), time.Now())); got[0] != "short" {
		t.Fatalf("TAS order %v, want short first", got)
	}
}

// FIFO through the engine with one worker serves calls in submission order.
func TestFIFOBaselineOrderThroughEngine(t *testing.T) {
	b := newTestBackend()
	e := startEngine(t, 1, scheduler.NewFIFO(), b)
	block := &script{started: make(chan struct{}), release: make(chan struct{})}
	first, _ := e.CreateTrajectory(agent.TrajectorySpec{ID: "first"})
	ch0, _ := e.Submit(first, agent.CallSpec{Payload: block})
	<-block.started
	var chans []<-chan agent.CallResult
	want := []string{"first"}
	// submit in an order unrelated to estimated length: FIFO must ignore it
	lengths := []int{20, 2, 15, 5, 9}
	for i := 0; i < 5; i++ {
		id, _ := e.CreateTrajectory(agent.TrajectorySpec{ID: fmt.Sprintf("t%d", i), EstimatedTotalCalls: lengths[i]})
		ch, _ := e.Submit(id, agent.CallSpec{})
		chans = append(chans, ch)
		want = append(want, id)
	}
	close(block.release)
	<-ch0
	for _, ch := range chans {
		wait(t, ch)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if fmt.Sprint(b.globalStart) != fmt.Sprint(want) {
		t.Fatalf("start order %v, want %v", b.globalStart, want)
	}
}

// ---------------------------------------------------------------------------
// concurrency, shutdown, limits

func TestSimultaneousSubmissionsAndCompletions(t *testing.T) {
	for _, pm := range allPolicies() {
		t.Run(pm.name, func(t *testing.T) {
			b := newTestBackend()
			e := startEngine(t, 8, pm.make(), b)
			var wg sync.WaitGroup
			for i := 0; i < 200; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					runSequential(t, e, fmt.Sprintf("s%d", i), 5, 0)
				}(i)
			}
			wg.Wait()
			s := e.Stats()
			if s.TrajectoriesCompleted != 200 || s.CallsSucceeded != 1000 {
				t.Fatalf("completed %d trajectories / %d calls", s.TrajectoriesCompleted, s.CallsSucceeded)
			}
			if e.QueuedCalls() != 0 {
				t.Fatalf("queue not empty: %d", e.QueuedCalls())
			}
			if b.maxRunning > 8 {
				t.Fatalf("more calls running (%d) than workers", b.maxRunning)
			}
		})
	}
}

func TestCancellationDuringExecutionUnderLoad(t *testing.T) {
	for _, pm := range allPolicies() {
		t.Run(pm.name, func(t *testing.T) {
			b := newTestBackend()
			b.defaultWait = 2 * time.Millisecond
			e := startEngine(t, 4, pm.make(), b)
			var wg sync.WaitGroup
			var cancelled, completed atomic.Int64
			for i := 0; i < 100; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					id, _ := e.CreateTrajectory(agent.TrajectorySpec{})
					for step := 0; step < 10; step++ {
						ch, err := e.Submit(id, agent.CallSpec{Step: step})
						if err != nil {
							cancelled.Add(1)
							return
						}
						if i%3 == 0 && step == 3 {
							go e.Cancel(id) // cancel while the call is queued or running
						}
						if r := <-ch; r.Err != nil {
							cancelled.Add(1)
							return
						}
					}
					if e.Complete(id) == nil {
						completed.Add(1)
					}
				}(i)
			}
			wg.Wait()
			if completed.Load()+cancelled.Load() != 100 {
				t.Fatalf("lost trajectories: %d completed + %d cancelled", completed.Load(), cancelled.Load())
			}
			if cancelled.Load() == 0 {
				t.Fatal("no cancellation happened")
			}
			if e.QueuedCalls() != 0 {
				t.Fatalf("queue not empty: %d", e.QueuedCalls())
			}
		})
	}
}

func TestWorkerPoolExhaustion(t *testing.T) {
	for _, pm := range allPolicies() {
		t.Run(pm.name, func(t *testing.T) {
			b := newTestBackend()
			e := startEngine(t, 1, pm.make(), b)
			var wg sync.WaitGroup
			for i := 0; i < 100; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					runSequential(t, e, fmt.Sprintf("x%d", i), 3, 0)
				}(i)
			}
			wg.Wait()
			if b.maxRunning != 1 {
				t.Fatalf("one worker but %d concurrent calls", b.maxRunning)
			}
			if e.Stats().TrajectoriesCompleted != 100 {
				t.Fatal("not every trajectory completed")
			}
		})
	}
}

func TestHighVolumeSubmission(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}
	for _, pm := range allPolicies() {
		t.Run(pm.name, func(t *testing.T) {
			e := startEngine(t, 16, pm.make(), newTestBackend())
			var wg sync.WaitGroup
			for i := 0; i < 2000; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					runSequential(t, e, fmt.Sprintf("h%d", i), 5, 0)
				}(i)
			}
			wg.Wait()
			if got := e.Stats().CallsSucceeded; got != 10000 {
				t.Fatalf("calls succeeded %d, want 10000", got)
			}
		})
	}
}

func TestQueueBound(t *testing.T) {
	e := New(Config{Workers: 1, MaxQueuedCalls: 3}, scheduler.NewFIFO(), newTestBackend())
	// not started: nothing is consumed, so the bound is hit deterministically
	id, _ := e.CreateTrajectory(agent.TrajectorySpec{})
	for i := 0; i < 3; i++ {
		if _, err := e.Submit(id, agent.CallSpec{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.Submit(id, agent.CallSpec{}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("err = %v, want ErrQueueFull", err)
	}
	e.Shutdown(context.Background())
}

func TestShutdownGraceful(t *testing.T) {
	b := newTestBackend()
	e := New(Config{Workers: 1}, scheduler.NewFIFO(), b)
	e.Start(context.Background())
	id, _ := e.CreateTrajectory(agent.TrajectorySpec{MaxInFlight: 1})
	running := &script{started: make(chan struct{}), delay: 50 * time.Millisecond}
	ch1, _ := e.Submit(id, agent.CallSpec{Payload: running})
	<-running.started
	ch2, _ := e.Submit(id, agent.CallSpec{Step: 1})
	if err := e.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r := wait(t, ch1); r.Err != nil {
		t.Fatalf("running call should finish normally on graceful shutdown: %v", r.Err)
	}
	if r := wait(t, ch2); !errors.Is(r.Err, ErrClosed) {
		t.Fatalf("queued call error = %v, want ErrClosed", r.Err)
	}
	if _, err := e.Submit(id, agent.CallSpec{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("submit after shutdown: %v", err)
	}
	if err := e.Shutdown(context.Background()); err != nil {
		t.Fatalf("second shutdown: %v", err)
	}
}

func TestShutdownTimeoutCancelsRunningCalls(t *testing.T) {
	b := newTestBackend()
	e := New(Config{Workers: 2}, scheduler.NewFIFO(), b)
	e.Start(context.Background())
	id, _ := e.CreateTrajectory(agent.TrajectorySpec{})
	stuck := &script{started: make(chan struct{}), release: make(chan struct{})}
	ch, _ := e.Submit(id, agent.CallSpec{Payload: stuck})
	<-stuck.started
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := e.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if r := wait(t, ch); r.Err == nil {
		t.Fatal("stuck call should have been cancelled")
	}
}

func TestStartContextCancellationAborts(t *testing.T) {
	b := newTestBackend()
	e := New(Config{Workers: 1}, scheduler.NewFIFO(), b)
	ctx, cancel := context.WithCancel(context.Background())
	e.Start(ctx)
	id, _ := e.CreateTrajectory(agent.TrajectorySpec{})
	stuck := &script{started: make(chan struct{}), release: make(chan struct{})}
	ch, _ := e.Submit(id, agent.CallSpec{Payload: stuck})
	<-stuck.started
	cancel()
	if r := wait(t, ch); r.Err == nil {
		t.Fatal("call should be cancelled when the start context ends")
	}
	if err := e.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := e.CreateTrajectory(agent.TrajectorySpec{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v", err)
	}
}

func TestNoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	for _, pm := range allPolicies() {
		b := newTestBackend()
		e := New(Config{Workers: 8}, pm.make(), b)
		e.Start(context.Background())
		var wg sync.WaitGroup
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				runSequential(t, e, fmt.Sprintf("g%d", i), 3, time.Millisecond)
			}(i)
		}
		wg.Wait()
		e.Shutdown(context.Background())
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		buf := make([]byte, 1<<16)
		n := runtime.Stack(buf, true)
		t.Fatalf("goroutines before %d after %d\n%s", before, after, buf[:n])
	}
}

func TestMockBackendDeterministic(t *testing.T) {
	m := NewMockBackend(DefaultMockConfig())
	d1, f1 := m.Draw("traj-7", 3, 0, agent.LLM)
	d2, f2 := m.Draw("traj-7", 3, 0, agent.LLM)
	if d1 != d2 || f1 != f2 {
		t.Fatal("same call drew different values")
	}
	cfg := DefaultMockConfig()
	for i := 0; i < 1000; i++ {
		d, _ := m.Draw(fmt.Sprintf("t%d", i), i%20, 0, agent.Tool)
		if d < cfg.ToolMin || d > cfg.ToolMax {
			t.Fatalf("tool latency %v outside [%v, %v]", d, cfg.ToolMin, cfg.ToolMax)
		}
		d, _ = m.Draw(fmt.Sprintf("t%d", i), i%20, 0, agent.LLM)
		if d < cfg.LLMMin || d > cfg.LLMMax {
			t.Fatalf("LLM latency %v outside range", d)
		}
	}
	other := NewMockBackend(MockConfig{Seed: 2, LLMMin: cfg.LLMMin, LLMMax: cfg.LLMMax, ToolMin: cfg.ToolMin, ToolMax: cfg.ToolMax})
	same := 0
	for i := 0; i < 100; i++ {
		a, _ := m.Draw(fmt.Sprintf("t%d", i), 0, 0, agent.LLM)
		b, _ := other.Draw(fmt.Sprintf("t%d", i), 0, 0, agent.LLM)
		if a == b {
			same++
		}
	}
	if same > 10 {
		t.Fatalf("different seeds gave %d identical draws out of 100", same)
	}
}

func TestMockBackendRespectsCancellation(t *testing.T) {
	m := NewMockBackend(MockConfig{LLMMin: time.Second, LLMMax: time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(10 * time.Millisecond); cancel() }()
	start := time.Now()
	_, err := m.Execute(ctx, &agent.Call{TrajectoryID: "x", Type: agent.LLM})
	if err == nil || time.Since(start) > 500*time.Millisecond {
		t.Fatalf("mock did not stop on cancel: err %v after %v", err, time.Since(start))
	}
}
