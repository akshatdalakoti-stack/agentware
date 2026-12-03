// Package benchmark generates synthetic agent workloads, runs them through
// the engine under each policy, and reports the results.
package benchmark

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
	"github.com/akshatdalakoti-stack/agentware/executor"
)

// Length mixes.
const (
	LengthUniform    = "uniform"     // calls ~ U{min..max}
	LengthShortHeavy = "short-heavy" // 80% short (5-8 calls), 20% long (15-20)
	LengthLongHeavy  = "long-heavy"  // 20% short, 80% long
)

// Arrival patterns.
const (
	ArrivalBurst   = "burst"   // every trajectory arrives at t = 0
	ArrivalPoisson = "poisson" // exponential gaps sized for a target utilisation
	ArrivalWaves   = "waves"   // several bursts separated by gaps
)

// Hint modes: what the agent tells the scheduler about its total call count.
const (
	HintExact = "exact" // the true planned count (an oracle; optimistic)
	HintNoisy = "noisy" // true count x lognormal noise (realistic default)
	HintNone  = "none"  // nothing; the scheduler must learn from history
)

// TenantShare is one department in the workload mix.
type TenantShare struct {
	Name     string
	Priority float64 // TAS weight; same number as the PriorityGate weight
	Share    float64 // fraction of trajectories
}

// DefaultTenants follows PriorityGate's departments and weights.
func DefaultTenants() []TenantShare {
	return []TenantShare{
		{Name: "support", Priority: 4, Share: 0.2},
		{Name: "legal", Priority: 2, Share: 0.1},
		{Name: "engineering", Priority: 2, Share: 0.3},
		{Name: "analytics", Priority: 1, Share: 0.4},
	}
}

// WorkloadConfig describes one synthetic workload.
type WorkloadConfig struct {
	Seed         uint64
	Trajectories int
	MinCalls     int // default 5
	MaxCalls     int // default 20
	LengthMix    string
	Arrival      string
	// TargetUtilization sets the Poisson arrival rate so that offered work
	// = this fraction of worker capacity.
	TargetUtilization float64
	Waves             int     // number of bursts for ArrivalWaves
	WaveGapFactor     float64 // gap = factor x time to drain one wave
	HintMode          string
	HintNoise         float64 // sigma of the lognormal hint noise (default 0.5)
	Tenants           []TenantShare
	// FanOutProb: probability that a tool step is a group of 2..FanOutMax
	// parallel tool calls instead of one.
	FanOutProb float64
	FanOutMax  int
	MaxRetries int // retries per failed call before the agent gives up
}

func (w WorkloadConfig) withDefaults() WorkloadConfig {
	if w.MinCalls <= 0 {
		w.MinCalls = 5
	}
	if w.MaxCalls < w.MinCalls {
		w.MaxCalls = 20
	}
	if w.LengthMix == "" {
		w.LengthMix = LengthUniform
	}
	if w.Arrival == "" {
		w.Arrival = ArrivalBurst
	}
	if w.HintMode == "" {
		w.HintMode = HintNoisy
	}
	if w.HintNoise <= 0 {
		w.HintNoise = 0.5
	}
	if len(w.Tenants) == 0 {
		w.Tenants = DefaultTenants()
	}
	if w.FanOutMax < 2 {
		w.FanOutMax = 3
	}
	if w.Waves <= 0 {
		w.Waves = 4
	}
	if w.WaveGapFactor <= 0 {
		w.WaveGapFactor = 0.5
	}
	if w.TargetUtilization <= 0 {
		w.TargetUtilization = 0.85
	}
	return w
}

// PlannedCall is one call the agent will make, with the backend's outcome
// for each attempt already known (the mock is deterministic per call).
type PlannedCall struct {
	Type     agent.CallType
	Index    int             // call index within the trajectory (backend Step)
	Attempts []time.Duration // latency of attempt 0, 1, ...
	// Succeeds is false if every allowed attempt fails: the agent then
	// gives up and the trajectory fails.
	Succeeds bool
}

// TrajectoryPlan is everything the simulated agent will do.
type TrajectoryPlan struct {
	ID       string
	Tenant   string
	Priority float64
	Arrival  time.Duration // offset from the start of the run
	// Steps run one after another; the calls inside a step run in parallel
	// (a single-call step is the common case).
	Steps     [][]PlannedCall
	TrueCalls int // planned calls, retries not counted
	Hint      int // EstimatedTotalCalls given to the engine (0 = none)
	// TotalWork is the sum of every executed attempt's latency.
	TotalWork time.Duration
	// CriticalPath is the latency with unlimited workers and no queueing:
	// sum over steps of the slowest call in the step. Slowdown = measured
	// latency / CriticalPath.
	CriticalPath time.Duration
	WillFail     bool
}

// Generate builds the plans. The same config and mock backend always give
// the same plans, so every policy runs an identical workload.
func Generate(cfg WorkloadConfig, mock *executor.MockBackend, workers int) []TrajectoryPlan {
	cfg = cfg.withDefaults()
	rng := rand.New(rand.NewPCG(cfg.Seed, 0x9e3779b97f4a7c15))
	plans := make([]TrajectoryPlan, 0, cfg.Trajectories)

	for i := 0; i < cfg.Trajectories; i++ {
		p := TrajectoryPlan{ID: fmt.Sprintf("s%d-t%d", cfg.Seed, i)}
		tenant := pickTenant(rng, cfg.Tenants)
		p.Tenant = tenant.Name
		p.Priority = tenant.Priority

		n := pickLength(rng, cfg)
		p.TrueCalls = n

		// LLM, TOOL, LLM, TOOL, ..., always ending with an LLM call that
		// writes the final answer.
		index := 0
		for k := 0; k < n; k++ {
			ct := agent.LLM
			if k%2 == 1 && k != n-1 {
				ct = agent.Tool
			}
			group := 1
			if ct == agent.Tool && cfg.FanOutProb > 0 && rng.Float64() < cfg.FanOutProb {
				group = 2 + rng.IntN(cfg.FanOutMax-1)
			}
			var step []PlannedCall
			for g := 0; g < group; g++ {
				pc := PlannedCall{Type: ct, Index: index}
				index++
				for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
					d, failed := mock.Draw(p.ID, pc.Index, attempt, ct)
					pc.Attempts = append(pc.Attempts, d)
					if !failed {
						pc.Succeeds = true
						break
					}
				}
				step = append(step, pc)
			}
			p.Steps = append(p.Steps, step)
		}
		p.TrueCalls = index

		// The agent stops at the first call that fails for good.
		for _, step := range p.Steps {
			slowest := time.Duration(0)
			stepFails := false
			for _, pc := range step {
				callTime := time.Duration(0)
				for _, d := range pc.Attempts {
					callTime += d
				}
				p.TotalWork += callTime
				if callTime > slowest {
					slowest = callTime
				}
				if !pc.Succeeds {
					stepFails = true
				}
			}
			p.CriticalPath += slowest
			if stepFails {
				p.WillFail = true
				break
			}
		}

		switch cfg.HintMode {
		case HintExact:
			p.Hint = p.TrueCalls
		case HintNoisy:
			h := int(math.Round(float64(p.TrueCalls) * math.Exp(rng.NormFloat64()*cfg.HintNoise)))
			if h < 1 {
				h = 1
			}
			p.Hint = h
		default:
			p.Hint = 0
		}
		plans = append(plans, p)
	}

	assignArrivals(rng, cfg, plans, workers)
	return plans
}

func pickTenant(rng *rand.Rand, tenants []TenantShare) TenantShare {
	total := 0.0
	for _, t := range tenants {
		total += t.Share
	}
	x := rng.Float64() * total
	for _, t := range tenants {
		if x < t.Share {
			return t
		}
		x -= t.Share
	}
	return tenants[len(tenants)-1]
}

func uniformInt(rng *rand.Rand, lo, hi int) int {
	if hi <= lo {
		return lo
	}
	return lo + rng.IntN(hi-lo+1)
}

func pickLength(rng *rand.Rand, cfg WorkloadConfig) int {
	shortHi := cfg.MinCalls + 3 // 5..8 with the defaults
	longLo := cfg.MaxCalls - 5  // 15..20 with the defaults
	switch cfg.LengthMix {
	case LengthShortHeavy:
		if rng.Float64() < 0.8 {
			return uniformInt(rng, cfg.MinCalls, shortHi)
		}
		return uniformInt(rng, longLo, cfg.MaxCalls)
	case LengthLongHeavy:
		if rng.Float64() < 0.2 {
			return uniformInt(rng, cfg.MinCalls, shortHi)
		}
		return uniformInt(rng, longLo, cfg.MaxCalls)
	}
	return uniformInt(rng, cfg.MinCalls, cfg.MaxCalls)
}

// assignArrivals sets each plan's arrival offset.
func assignArrivals(rng *rand.Rand, cfg WorkloadConfig, plans []TrajectoryPlan, workers int) {
	if len(plans) == 0 {
		return
	}
	meanWork := 0.0
	for _, p := range plans {
		meanWork += float64(p.TotalWork)
	}
	meanWork /= float64(len(plans))

	switch cfg.Arrival {
	case ArrivalPoisson:
		// offered load rho = lambda * meanWork / workers
		lambda := cfg.TargetUtilization * float64(workers) / meanWork // per ns
		t := 0.0
		for i := range plans {
			plans[i].Arrival = time.Duration(t)
			t += rng.ExpFloat64() / lambda
		}
	case ArrivalWaves:
		perWave := (len(plans) + cfg.Waves - 1) / cfg.Waves
		drain := meanWork * float64(perWave) / float64(workers)
		gap := time.Duration(drain * cfg.WaveGapFactor)
		for i := range plans {
			plans[i].Arrival = time.Duration(i/perWave) * gap
		}
	default:
		for i := range plans {
			plans[i].Arrival = 0
		}
	}
}
