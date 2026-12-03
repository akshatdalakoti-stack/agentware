package benchmark

import (
	"fmt"
	"io"
	"time"

	"github.com/akshatdalakoti-stack/agentware/executor"
	"github.com/akshatdalakoti-stack/agentware/scheduler"
)

// Scenario is a named workload shape. The seed is filled in per repetition.
type Scenario struct {
	Name           string
	Note           string
	Workload       WorkloadConfig
	TASMaxInFlight int // 0 = 1 (sequential)
}

// MainSuite is the evaluation suite reported in docs/benchmark_results.md.
func MainSuite() []Scenario {
	noisy := func(n int) WorkloadConfig {
		return WorkloadConfig{Trajectories: n, Arrival: ArrivalBurst, LengthMix: LengthUniform, HintMode: HintNoisy, MaxRetries: 1}
	}
	var s []Scenario
	for _, n := range []int{10, 50, 100, 500} {
		s = append(s, Scenario{
			Name:     fmt.Sprintf("burst-%d", n),
			Note:     fmt.Sprintf("%d trajectories arrive at once; 5–20 calls (uniform); noisy length hints.", n),
			Workload: noisy(n),
		})
	}
	sustained := noisy(300)
	sustained.Arrival = ArrivalPoisson
	sustained.TargetUtilization = 0.85
	s = append(s, Scenario{Name: "sustained-rho0.85", Note: "300 trajectories, Poisson arrivals sized for 85% offered load; noisy hints.", Workload: sustained})

	waves := noisy(200)
	waves.Arrival = ArrivalWaves
	waves.Waves = 4
	waves.WaveGapFactor = 0.5
	s = append(s, Scenario{Name: "bursty-waves", Note: "4 bursts of 50; a new burst arrives when the previous one is about half drained; noisy hints.", Workload: waves})

	short := noisy(100)
	short.LengthMix = LengthShortHeavy
	s = append(s, Scenario{Name: "short-heavy-100", Note: "Burst of 100; 80% short (5–8 calls), 20% long (15–20); noisy hints.", Workload: short})

	long := noisy(100)
	long.LengthMix = LengthLongHeavy
	s = append(s, Scenario{Name: "long-heavy-100", Note: "Burst of 100; 20% short, 80% long; noisy hints.", Workload: long})

	exact := noisy(100)
	exact.HintMode = HintExact
	s = append(s, Scenario{Name: "hints-exact-100", Note: "Burst of 100 with exact length hints (oracle upper bound for TAS).", Workload: exact})

	none := noisy(100)
	none.HintMode = HintNone
	s = append(s, Scenario{Name: "hints-none-100", Note: "Burst of 100 with no length hints: TAS only knows calls seen so far and the average length of finished trajectories.", Workload: none})

	fan := noisy(100)
	fan.FanOutProb = 0.3
	fan.FanOutMax = 3
	s = append(s, Scenario{Name: "fanout-100", Note: "Burst of 100; 30% of tool steps fan out into 2–3 parallel tool calls; TAS in-flight limit 3.", Workload: fan, TASMaxInFlight: 3})
	return s
}

// QuickSuite is a small smoke run.
func QuickSuite() []Scenario {
	return []Scenario{
		{Name: "quick-burst-50", Note: "smoke test", Workload: WorkloadConfig{Trajectories: 50, HintMode: HintNoisy, MaxRetries: 1}},
	}
}

// TuneSuite is used only to choose TAS's aging rate, on seeds that are never
// used in the main suite.
func TuneSuite() []Scenario {
	b := WorkloadConfig{Trajectories: 100, Arrival: ArrivalBurst, HintMode: HintNoisy, MaxRetries: 1}
	p := WorkloadConfig{Trajectories: 300, Arrival: ArrivalPoisson, TargetUtilization: 0.85, HintMode: HintNoisy, MaxRetries: 1}
	return []Scenario{
		{Name: "tune-burst-100", Workload: b},
		{Name: "tune-sustained-rho0.85", Workload: p},
	}
}

// Variant is one policy configuration to run.
type Variant struct {
	Label  string // name in the report
	Policy string
	TAS    scheduler.TASConfig
}

// StandardVariants are the three compared policies.
func StandardVariants(tas scheduler.TASConfig) []Variant {
	return []Variant{
		{Label: PolicyFIFO, Policy: PolicyFIFO},
		{Label: PolicyPriorityGate, Policy: PolicyPriorityGate},
		{Label: PolicyTAS, Policy: PolicyTAS, TAS: tas},
	}
}

// SuiteConfig controls a suite run.
type SuiteConfig struct {
	Scenarios []Scenario
	Variants  []Variant
	Reps      int
	BaseSeed  uint64
	Workers   int
	Mock      executor.MockConfig
	Warmup    bool
	Log       io.Writer
}

// RunSuite runs every scenario x repetition x variant. Within a repetition
// all variants use the same seed (identical workload and backend latencies).
// The order of variants is rotated each repetition so slow drift of the
// machine does not always hit the same policy.
func RunSuite(sc SuiteConfig) ([]RunResult, error) {
	logf := func(format string, args ...any) {
		if sc.Log != nil {
			fmt.Fprintf(sc.Log, format, args...)
		}
	}
	if sc.Warmup {
		w := WorkloadConfig{Seed: 1, Trajectories: 50, HintMode: HintNoisy, MaxRetries: 1}
		mockCfg := sc.Mock
		mockCfg.Seed = 1
		plans := Generate(w, executor.NewMockBackend(mockCfg), sc.Workers)
		for _, v := range sc.Variants {
			rc := RunConfig{Scenario: "warmup", Policy: v.Policy, Workers: sc.Workers, Mock: mockCfg, TAS: v.TAS}
			if _, err := Run(rc, plans); err != nil {
				return nil, err
			}
		}
		logf("warm-up done (discarded)\n")
	}

	var all []RunResult
	for _, s := range sc.Scenarios {
		for rep := 0; rep < sc.Reps; rep++ {
			seed := sc.BaseSeed + uint64(rep)
			w := s.Workload
			w.Seed = seed
			mockCfg := sc.Mock
			mockCfg.Seed = seed
			plans := Generate(w, executor.NewMockBackend(mockCfg), sc.Workers)
			n := len(sc.Variants)
			for k := 0; k < n; k++ {
				v := sc.Variants[(k+rep)%n]
				rc := RunConfig{
					Scenario:       s.Name,
					Rep:            rep,
					Policy:         v.Policy,
					Workers:        sc.Workers,
					Mock:           mockCfg,
					TAS:            v.TAS,
					TASMaxInFlight: s.TASMaxInFlight,
				}
				t0 := time.Now()
				res, err := Run(rc, plans)
				if err != nil {
					return all, fmt.Errorf("%s rep %d %s: %w", s.Name, rep, v.Label, err)
				}
				res.Policy = v.Label
				all = append(all, res)
				logf("%-20s rep %d %-14s p50 %7.0f ms  p99 %7.0f ms  mean %7.0f ms  %6.2f tasks/s  (%.1fs)\n",
					s.Name, rep, v.Label, res.Latency.P50, res.Latency.P99, res.Latency.Mean, res.TasksPerSec, time.Since(t0).Seconds())
			}
		}
	}
	return all, nil
}
