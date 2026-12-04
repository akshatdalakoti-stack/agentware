// Command benchmark runs FIFO, PriorityGate and Trajectory-Aware Scheduling
// on identical synthetic agent workloads and writes JSON, CSV and Markdown
// results.
//
//	go run ./cmd/benchmark -suite main -reps 5
//	go run ./cmd/benchmark -suite tune          (aging-rate sensitivity, tuning seeds)
//	go run ./cmd/benchmark -suite quick         (smoke test)
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/akshatdalakoti-stack/agentware/benchmark"
	"github.com/akshatdalakoti-stack/agentware/executor"
	"github.com/akshatdalakoti-stack/agentware/scheduler"
)

func main() {
	suite := flag.String("suite", "main", "main | tune | quick")
	reps := flag.Int("reps", 5, "repetitions per scenario (seeds base, base+1, ...)")
	scale := flag.Float64("scale", 0.1, "time scale for backend latencies (1.0 = LLM 100-500 ms, tool 20-200 ms)")
	workers := flag.Int("workers", 8, "worker goroutines (concurrent backend calls)")
	seed := flag.Uint64("seed", 0, "base seed (default 1000 for main/quick, 9000 for tune)")
	alpha := flag.Float64("alpha", scheduler.DefaultAgingRate, "TAS aging rate")
	maxWait := flag.Duration("maxwait", scheduler.DefaultTASConfig().MaxWait, "TAS maximum wait (unscaled)")
	alphas := flag.String("alphas", "0,0.25,1", "aging rates to compare with call-level aging in -suite tune")
	trajAlphas := flag.String("traj-alphas", "0.1,0.25,0.5,1,2", "aging rates to compare with trajectory-level aging in -suite tune")
	trajAging := flag.Bool("traj-aging", scheduler.DefaultTASConfig().TrajectoryAging, "TAS: age on the trajectory's accumulated wait instead of the current call's wait")
	outDir := flag.String("out", "results", "output directory")
	only := flag.String("scenarios", "", "comma-separated scenario names to run (default: all in the suite)")
	warmup := flag.Bool("warmup", true, "run one discarded warm-up per policy first")
	flag.Parse()

	mock := executor.DefaultMockConfig()
	mock.TimeScale = *scale
	tas := scheduler.TASConfig{AgingRate: *alpha, MaxWait: *maxWait, TrajectoryAging: *trajAging}

	sc := benchmark.SuiteConfig{Reps: *reps, Workers: *workers, Mock: mock, Warmup: *warmup, Log: os.Stderr}
	switch *suite {
	case "main":
		sc.Scenarios = benchmark.MainSuite()
		sc.Variants = benchmark.StandardVariants(tas)
		sc.BaseSeed = 1000
	case "quick":
		sc.Scenarios = benchmark.QuickSuite()
		sc.Variants = benchmark.StandardVariants(tas)
		sc.BaseSeed = 1000
	case "tune":
		sc.Scenarios = benchmark.TuneSuite()
		sc.BaseSeed = 9000
		sc.Variants = []benchmark.Variant{{Label: benchmark.PolicyFIFO, Policy: benchmark.PolicyFIFO}}
		addVariants := func(list string, trajectory bool, tag string) {
			for _, a := range strings.Split(list, ",") {
				v, err := strconv.ParseFloat(strings.TrimSpace(a), 64)
				if err != nil {
					fmt.Fprintln(os.Stderr, "bad alpha list:", err)
					os.Exit(2)
				}
				sc.Variants = append(sc.Variants, benchmark.Variant{
					Label:  fmt.Sprintf("tas-%s(a=%g)", tag, v),
					Policy: benchmark.PolicyTAS,
					TAS:    scheduler.TASConfig{AgingRate: v, MaxWait: *maxWait, TrajectoryAging: trajectory},
				})
			}
		}
		addVariants(*alphas, false, "call")
		addVariants(*trajAlphas, true, "traj")
	default:
		fmt.Fprintln(os.Stderr, "unknown -suite", *suite)
		os.Exit(2)
	}
	if *seed != 0 {
		sc.BaseSeed = *seed
	}
	if *only != "" {
		keep := map[string]bool{}
		for _, name := range strings.Split(*only, ",") {
			keep[strings.TrimSpace(name)] = true
		}
		var picked []benchmark.Scenario
		for _, s := range sc.Scenarios {
			if keep[s.Name] {
				picked = append(picked, s)
			}
		}
		if len(picked) == 0 {
			fmt.Fprintln(os.Stderr, "no scenario matches -scenarios", *only)
			os.Exit(2)
		}
		sc.Scenarios = picked
	}

	start := time.Now()
	runs, err := benchmark.RunSuite(sc)
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchmark failed:", err)
		os.Exit(1)
	}

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	meta := map[string]any{
		"suite":           *suite,
		"reps":            *reps,
		"base_seed":       sc.BaseSeed,
		"workers":         *workers,
		"time_scale":      *scale,
		"llm_latency_ms":  []float64{float64(mock.LLMMin) / 1e6 * *scale, float64(mock.LLMMax) / 1e6 * *scale},
		"tool_latency_ms": []float64{float64(mock.ToolMin) / 1e6 * *scale, float64(mock.ToolMax) / 1e6 * *scale},
		"fail_prob":       mock.LLMFailProb,
		"tas_alpha":       *alpha,
		"tas_traj_aging":  *trajAging,
		"tas_maxwait":     maxWait.String() + " (unscaled)",
		"go":              runtime.Version(),
		"os_arch":         runtime.GOOS + "/" + runtime.GOARCH,
		"cpus":            runtime.NumCPU(),
		"clock_floor_ns":  executor.ClockFloorNanos(),
		"started":         start.Format(time.RFC3339),
		"duration_sec":    time.Since(start).Seconds(),
	}
	base := filepath.Join(*outDir, *suite)
	if err := benchmark.WriteJSON(base+".json", meta, runs); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := benchmark.WriteCSV(base+".csv", runs); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	notes := map[string]string{}
	for _, s := range sc.Scenarios {
		notes[s.Name] = s.Note
	}
	md := fmt.Sprintf("# Benchmark: %s suite\n\nGenerated by `go run ./cmd/benchmark -suite %s -reps %d -scale %g -workers %d`.\n"+
		"%s, %d CPUs. Wall time %.0f s.\n\n", *suite, *suite, *reps, *scale, *workers, runtime.Version(), runtime.NumCPU(), time.Since(start).Seconds())
	md += benchmark.MarkdownTables(runs, notes)
	if err := os.WriteFile(base+".md", []byte(md), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "wrote %s.{json,csv,md} in %.0f s\n", base, time.Since(start).Seconds())
}
