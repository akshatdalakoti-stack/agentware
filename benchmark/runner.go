package benchmark

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
	"github.com/akshatdalakoti-stack/agentware/executor"
	"github.com/akshatdalakoti-stack/agentware/scheduler"
)

// Policy names accepted by the runner.
const (
	PolicyFIFO         = "fifo"
	PolicyPriorityGate = "prioritygate"
	PolicyTAS          = "tas"
)

// RunConfig is one run: a workload, a policy, and engine settings that are
// identical for every policy.
type RunConfig struct {
	Scenario string
	Rep      int
	Policy   string
	Workers  int
	Mock     executor.MockConfig
	// TAS settings. Durations are in unscaled time and multiplied by
	// Mock.TimeScale, like the backend latencies, so the policy behaves the
	// same relative to the work at any scale.
	TAS            scheduler.TASConfig
	TASMaxInFlight int
	// PriorityGate aging step, unscaled (PriorityGate default 30 s).
	PGAging time.Duration
}

func scaled(d time.Duration, scale float64) time.Duration {
	return time.Duration(float64(d) * scale)
}

func buildPolicy(rc RunConfig, now time.Time) scheduler.Policy {
	switch rc.Policy {
	case PolicyFIFO:
		return scheduler.NewFIFO()
	case PolicyPriorityGate:
		cfg := scheduler.DefaultPriorityGateConfig()
		if rc.PGAging > 0 {
			cfg.AgingStep = rc.PGAging
		}
		cfg.AgingStep = scaled(cfg.AgingStep, rc.Mock.TimeScale)
		return scheduler.NewPriorityGate(cfg, now)
	case PolicyTAS:
		cfg := rc.TAS
		cfg.MaxWait = scaled(cfg.MaxWait, rc.Mock.TimeScale)
		return scheduler.NewTrajectoryPolicy(cfg, now)
	}
	panic("unknown policy " + rc.Policy)
}

// trajRecord is what one simulated agent measured.
type trajRecord struct {
	plan      *TrajectoryPlan
	submitted time.Time
	finished  time.Time
	completed bool
	waits     []float64 // ms, one per executed call
	totalWait float64
	calls     []CallTrace
}

// CallTrace is one executed call, in seconds since the start of the run.
type CallTrace struct {
	Type  string  `json:"type"`
	Start float64 `json:"start"`
	End   float64 `json:"end"`
}

// TaskTrace is one trajectory's timeline, in seconds since the start of the
// run. It is what the timeline figure in the README is drawn from.
type TaskTrace struct {
	ID        string      `json:"id"`
	Tenant    string      `json:"tenant"`
	Calls     int         `json:"planned_calls"`
	Submitted float64     `json:"submitted"`
	Finished  float64     `json:"finished"`
	Completed bool        `json:"completed"`
	Spans     []CallTrace `json:"calls"`
}

// Run executes the plans under one policy and measures them.
func Run(rc RunConfig, plans []TrajectoryPlan) (RunResult, error) {
	res, _, err := RunWithTrace(rc, plans)
	return res, err
}

// RunWithTrace is Run plus the per-call timeline of every trajectory.
func RunWithTrace(rc RunConfig, plans []TrajectoryPlan) (RunResult, []TaskTrace, error) {
	mock := executor.NewMockBackend(rc.Mock)
	start := time.Now()
	policy := buildPolicy(rc, start)

	est := agent.DefaultEstimatorConfig()
	est.ColdStartCallTime = scaled(est.ColdStartCallTime, rc.Mock.TimeScale)
	eng := executor.New(executor.Config{
		Workers:            rc.Workers,
		DefaultMaxInFlight: 1,
		Estimator:          est,
	}, policy, mock)
	if err := eng.Start(context.Background()); err != nil {
		return RunResult{}, nil, err
	}

	records := make([]trajRecord, len(plans))
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	start = time.Now()
	for i := range plans {
		records[i].plan = &plans[i]
		wg.Add(1)
		go func(rec *trajRecord) {
			defer wg.Done()
			if err := runAgent(eng, rc, rec, start); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}(&records[i])
	}
	wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := eng.Shutdown(ctx); err != nil {
		return RunResult{}, nil, err
	}
	if firstErr != nil {
		return RunResult{}, nil, firstErr
	}
	traces := make([]TaskTrace, len(records))
	for i := range records {
		r := &records[i]
		traces[i] = TaskTrace{
			ID:        r.plan.ID,
			Tenant:    r.plan.Tenant,
			Calls:     r.plan.TrueCalls,
			Submitted: r.submitted.Sub(start).Seconds(),
			Finished:  r.finished.Sub(start).Seconds(),
			Completed: r.completed,
			Spans:     r.calls,
		}
	}
	return collect(rc, plans, records, eng.Stats(), start), traces, nil
}

// runAgent is the simulated agent. It submits one step at a time and waits
// for the results before deciding the next step, so no call is known to the
// scheduler before the agent would really have produced it.
func runAgent(eng *executor.Engine, rc RunConfig, rec *trajRecord, start time.Time) error {
	p := rec.plan
	if d := time.Until(start.Add(p.Arrival)); d > 0 {
		time.Sleep(d)
	}
	rec.submitted = time.Now()
	id, err := eng.CreateTrajectory(agent.TrajectorySpec{
		ID:                  p.ID,
		Tenant:              p.Tenant,
		BasePriority:        p.Priority,
		EstimatedTotalCalls: p.Hint,
		MaxInFlight:         rc.TASMaxInFlight,
	})
	if err != nil {
		return fmt.Errorf("create %s: %w", p.ID, err)
	}

	for _, step := range p.Steps {
		// submit every call of the step, then retry failures one round at a time
		type pending struct {
			call     PlannedCall
			attempt  int
			ch       <-chan agent.CallResult
			submitAt time.Time
		}
		var inFlight []pending
		for _, pc := range step {
			at := time.Now()
			ch, err := eng.Submit(id, agent.CallSpec{Type: pc.Type, Step: pc.Index})
			if err != nil {
				return fmt.Errorf("submit %s: %w", p.ID, err)
			}
			inFlight = append(inFlight, pending{call: pc, ch: ch, submitAt: at})
		}
		for len(inFlight) > 0 {
			var retry []pending
			for _, pd := range inFlight {
				r := <-pd.ch
				w := float64(r.QueueWait) / float64(time.Millisecond)
				rec.waits = append(rec.waits, w)
				rec.totalWait += w
				began := pd.submitAt.Add(r.QueueWait)
				rec.calls = append(rec.calls, CallTrace{
					Type:  pd.call.Type.String(),
					Start: began.Sub(start).Seconds(),
					End:   began.Add(r.ExecTime).Sub(start).Seconds(),
				})
				if r.Err == nil {
					continue
				}
				if pd.attempt < len(pd.call.Attempts)-1 {
					at := time.Now()
					ch, err := eng.Submit(id, agent.CallSpec{Type: pd.call.Type, Step: pd.call.Index, Attempt: pd.attempt + 1})
					if err != nil {
						return fmt.Errorf("retry %s: %w", p.ID, err)
					}
					retry = append(retry, pending{call: pd.call, attempt: pd.attempt + 1, ch: ch, submitAt: at})
					continue
				}
				// Out of retries: the agent gives up. Fail cancels any sibling
				// call still queued or running; their results land in
				// buffered channels nobody reads, which leaks nothing.
				eng.Fail(id, "call failed after retries")
				rec.finished = time.Now()
				return nil
			}
			inFlight = retry
		}
	}
	if err := eng.Complete(id); err != nil {
		return fmt.Errorf("complete %s: %w", p.ID, err)
	}
	rec.finished = time.Now()
	rec.completed = true
	return nil
}

func collect(rc RunConfig, plans []TrajectoryPlan, records []trajRecord, st executor.Stats, start time.Time) RunResult {
	res := RunResult{
		Scenario:     rc.Scenario,
		Policy:       rc.Policy,
		Rep:          rc.Rep,
		Workers:      rc.Workers,
		Trajectories: len(plans),
		ByTenant:     map[string]Summary{},
		ByLength:     map[string]Summary{},
		SlowByLength: map[string]Summary{},
	}
	if len(plans) > 0 {
		var seed uint64
		fmt.Sscanf(plans[0].ID, "s%d-", &seed)
		res.Seed = seed
	}

	var latencies, slowdowns, callWaits, trajWaits []float64
	byTenant := map[string][]float64{}
	byLength := map[string][]float64{}
	slowByLength := map[string][]float64{}
	last := start
	for i := range records {
		r := &records[i]
		if r.finished.After(last) {
			last = r.finished
		}
		callWaits = append(callWaits, r.waits...)
		trajWaits = append(trajWaits, r.totalWait)
		for _, w := range r.waits {
			if w > res.MaxCallWait {
				res.MaxCallWait = w
			}
		}
		if !r.completed {
			res.Failed++
			continue
		}
		res.Completed++
		lat := float64(r.finished.Sub(r.submitted)) / float64(time.Millisecond)
		latencies = append(latencies, lat)
		slow := float64(r.finished.Sub(r.submitted)) / float64(r.plan.CriticalPath)
		slowdowns = append(slowdowns, slow)
		byTenant[r.plan.Tenant] = append(byTenant[r.plan.Tenant], lat)
		b := lengthBucket(r.plan.TrueCalls)
		byLength[b] = append(byLength[b], lat)
		slowByLength[b] = append(slowByLength[b], slow)
	}

	res.Latency = Summarize(latencies)
	res.Slowdown = Summarize(slowdowns)
	res.CallWait = Summarize(callWaits)
	res.TrajWait = Summarize(trajWaits)
	for k, v := range byTenant {
		res.ByTenant[k] = Summarize(v)
	}
	for k, v := range byLength {
		res.ByLength[k] = Summarize(v)
	}
	for k, v := range slowByLength {
		res.SlowByLength[k] = Summarize(v)
	}

	makespan := last.Sub(start)
	res.MakespanSec = makespan.Seconds()
	if res.MakespanSec > 0 {
		res.TasksPerSec = float64(res.Completed) / res.MakespanSec
		calls := st.CallsSucceeded + st.CallsFailed + st.CallsCancelled
		res.CallsPerSec = float64(calls) / res.MakespanSec
		res.Utilization = float64(st.BusyTime) / (float64(st.Workers) * float64(makespan))
		res.OverheadPct = 100 * float64(st.PolicyTime) / (float64(st.Workers) * float64(makespan))
	}
	res.CallsTotal = st.CallsSucceeded + st.CallsFailed + st.CallsCancelled
	res.CallsFailed = st.CallsFailed
	res.Decisions = st.Decisions
	if st.Decisions > 0 {
		res.OverheadNs = float64(st.PolicyTime) / float64(st.Decisions)
	}
	if st.PolicyStats != nil {
		res.CapDispatch = st.PolicyStats["cap_dispatches"]
	}
	return res
}
