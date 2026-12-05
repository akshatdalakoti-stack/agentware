// Command trace records the per-call timeline of one small burst under each
// policy and writes it as JSON. The README's timeline figure is drawn from it
// by docs/images/make_figures.py.
//
//	go run ./cmd/trace -out results/trace.json
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/akshatdalakoti-stack/agentware/benchmark"
	"github.com/akshatdalakoti-stack/agentware/executor"
	"github.com/akshatdalakoti-stack/agentware/scheduler"
)

type policyTrace struct {
	Policy string                `json:"policy"`
	Result benchmark.RunResult   `json:"result"`
	Tasks  []benchmark.TaskTrace `json:"tasks"`
}

func main() {
	tasks := flag.Int("tasks", 15, "trajectories in the burst")
	workers := flag.Int("workers", 3, "worker goroutines")
	seed := flag.Uint64("seed", 1000, "workload seed")
	scale := flag.Float64("scale", 1.0, "time scale (1.0 = LLM 100-500 ms, tool 20-200 ms)")
	out := flag.String("out", "results/trace.json", "output file")
	flag.Parse()

	mock := executor.DefaultMockConfig()
	mock.Seed = *seed
	mock.TimeScale = *scale
	w := benchmark.WorkloadConfig{Seed: *seed, Trajectories: *tasks, HintMode: benchmark.HintNoisy, MaxRetries: 1}
	plans := benchmark.Generate(w, executor.NewMockBackend(mock), *workers)

	var all []policyTrace
	for _, v := range benchmark.StandardVariants(scheduler.DefaultTASConfig()) {
		rc := benchmark.RunConfig{Scenario: "trace", Policy: v.Policy, Workers: *workers, Mock: mock, TAS: v.TAS}
		res, traces, err := benchmark.RunWithTrace(rc, plans)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "%-13s mean %6.0f ms  p50 %6.0f ms  makespan %.1f s\n", v.Label, res.Latency.Mean, res.Latency.P50, res.MakespanSec)
		all = append(all, policyTrace{Policy: v.Label, Result: res, Tasks: traces})
	}
	data, _ := json.MarshalIndent(map[string]any{
		"seed": *seed, "tasks": *tasks, "workers": *workers, "time_scale": *scale, "runs": all,
	}, "", " ")
	if err := os.WriteFile(*out, data, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, "wrote", *out)
}
