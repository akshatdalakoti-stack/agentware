package benchmark

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
)

// Stat is a metric aggregated over repetitions: mean, min and max of the
// per-repetition values.
type Stat struct {
	Mean float64 `json:"mean"`
	Min  float64 `json:"min"`
	Max  float64 `json:"max"`
}

func statOf(values []float64) Stat {
	if len(values) == 0 {
		return Stat{}
	}
	s := Stat{Min: math.Inf(1), Max: math.Inf(-1)}
	for _, v := range values {
		s.Mean += v
		if v < s.Min {
			s.Min = v
		}
		if v > s.Max {
			s.Max = v
		}
	}
	s.Mean /= float64(len(values))
	return s
}

// metricDef names a number extracted from a RunResult.
type metricDef struct {
	Key   string
	Label string
	Get   func(r RunResult) float64
	// LowerIsBetter decides the sign of the "change vs FIFO" column.
	LowerIsBetter bool
	Format        string
}

func bucketGet(m map[string]Summary, key string, f func(Summary) float64) float64 {
	s, ok := m[key]
	if !ok {
		return math.NaN()
	}
	return f(s)
}

// Metrics shown in the report, in table order.
var Metrics = []metricDef{
	{"lat_p50", "Task latency p50 (ms)", func(r RunResult) float64 { return r.Latency.P50 }, true, "%.0f"},
	{"lat_p99", "Task latency p99 (ms)", func(r RunResult) float64 { return r.Latency.P99 }, true, "%.0f"},
	{"lat_mean", "Average task latency (ms)", func(r RunResult) float64 { return r.Latency.Mean }, true, "%.0f"},
	{"slow_mean", "Mean slowdown (latency / critical path)", func(r RunResult) float64 { return r.Slowdown.Mean }, true, "%.2f"},
	{"slow_p99", "p99 slowdown", func(r RunResult) float64 { return r.Slowdown.P99 }, true, "%.2f"},
	{"tps", "Throughput (tasks/s)", func(r RunResult) float64 { return r.TasksPerSec }, false, "%.2f"},
	{"cps", "Call throughput (calls/s)", func(r RunResult) float64 { return r.CallsPerSec }, false, "%.1f"},
	{"util", "Worker utilization", func(r RunResult) float64 { return r.Utilization }, false, "%.3f"},
	{"call_wait_mean", "Mean call queue wait (ms)", func(r RunResult) float64 { return r.CallWait.Mean }, true, "%.1f"},
	{"traj_wait_mean", "Mean trajectory wait (ms)", func(r RunResult) float64 { return r.TrajWait.Mean }, true, "%.0f"},
	{"traj_wait_max", "Max trajectory wait (ms)", func(r RunResult) float64 { return r.TrajWait.Max }, true, "%.0f"},
	{"max_call_wait", "Max single call wait (ms)", func(r RunResult) float64 { return r.MaxCallWait }, true, "%.0f"},
	{"long_p99", "Long (>=15 calls) latency p99 (ms)", func(r RunResult) float64 {
		return bucketGet(r.ByLength, "long(>=15)", func(s Summary) float64 { return s.P99 })
	}, true, "%.0f"},
	{"short_p50", "Short (<=8 calls) latency p50 (ms)", func(r RunResult) float64 {
		return bucketGet(r.ByLength, "short(<=8)", func(s Summary) float64 { return s.P50 })
	}, true, "%.0f"},
	{"support_p50", "support (critical) latency p50 (ms)", func(r RunResult) float64 {
		return bucketGet(r.ByTenant, "support", func(s Summary) float64 { return s.P50 })
	}, true, "%.0f"},
	{"analytics_p50", "analytics (batch) latency p50 (ms)", func(r RunResult) float64 {
		return bucketGet(r.ByTenant, "analytics", func(s Summary) float64 { return s.P50 })
	}, true, "%.0f"},
	{"overhead_ns", "Scheduler overhead (ns/decision)", func(r RunResult) float64 { return r.OverheadNs }, true, "%.0f"},
	{"overhead_pct", "Scheduler overhead (% of worker time)", func(r RunResult) float64 { return r.OverheadPct }, true, "%.4f"},
	{"failed", "Failed tasks", func(r RunResult) float64 { return float64(r.Failed) }, true, "%.1f"},
	{"completed", "Completed tasks", func(r RunResult) float64 { return float64(r.Completed) }, false, "%.1f"},
	{"cap", "TAS max-wait dispatches", func(r RunResult) float64 { return r.CapDispatch }, true, "%.1f"},
}

// Aggregate is one (scenario, policy) cell.
type Aggregate struct {
	Scenario string          `json:"scenario"`
	Policy   string          `json:"policy"`
	Reps     int             `json:"reps"`
	Metrics  map[string]Stat `json:"metrics"`
}

// AggregateResults groups runs by scenario and policy.
func AggregateResults(runs []RunResult) []Aggregate {
	type key struct{ s, p string }
	groups := map[key][]RunResult{}
	var order []key
	for _, r := range runs {
		k := key{r.Scenario, r.Policy}
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], r)
	}
	var out []Aggregate
	for _, k := range order {
		g := groups[k]
		a := Aggregate{Scenario: k.s, Policy: k.p, Reps: len(g), Metrics: map[string]Stat{}}
		for _, m := range Metrics {
			var vals []float64
			for _, r := range g {
				v := m.Get(r)
				if !math.IsNaN(v) {
					vals = append(vals, v)
				}
			}
			a.Metrics[m.Key] = statOf(vals)
		}
		out = append(out, a)
	}
	return out
}

// Paired comparison: for each repetition (same seed, same workload) the
// ratio TAS/baseline, then the mean and range of those ratios. Pairing
// removes workload-to-workload variance from the comparison.
type PairedRatio struct {
	Scenario string  `json:"scenario"`
	Metric   string  `json:"metric"`
	Baseline string  `json:"baseline"`
	Mean     float64 `json:"mean_ratio"`
	Min      float64 `json:"min_ratio"`
	Max      float64 `json:"max_ratio"`
	Wins     int     `json:"reps_tas_better"`
	Reps     int     `json:"reps"`
}

func PairedRatios(runs []RunResult, metricKeys []string) []PairedRatio {
	type key struct {
		s   string
		rep int
	}
	byPolicy := map[string]map[key]RunResult{}
	var scenarios []string
	seen := map[string]bool{}
	for _, r := range runs {
		if byPolicy[r.Policy] == nil {
			byPolicy[r.Policy] = map[key]RunResult{}
		}
		byPolicy[r.Policy][key{r.Scenario, r.Rep}] = r
		if !seen[r.Scenario] {
			seen[r.Scenario] = true
			scenarios = append(scenarios, r.Scenario)
		}
	}
	var out []PairedRatio
	for _, s := range scenarios {
		for _, mk := range metricKeys {
			var def metricDef
			for _, m := range Metrics {
				if m.Key == mk {
					def = m
				}
			}
			for _, base := range []string{PolicyFIFO, PolicyPriorityGate} {
				var ratios []float64
				wins := 0
				for k, tr := range byPolicy[PolicyTAS] {
					if k.s != s {
						continue
					}
					br, ok := byPolicy[base][k]
					if !ok {
						continue
					}
					bv := def.Get(br)
					tv := def.Get(tr)
					if bv == 0 || math.IsNaN(bv) || math.IsNaN(tv) {
						continue
					}
					ratios = append(ratios, tv/bv)
					if (def.LowerIsBetter && tv < bv) || (!def.LowerIsBetter && tv > bv) {
						wins++
					}
				}
				if len(ratios) == 0 {
					continue
				}
				st := statOf(ratios)
				out = append(out, PairedRatio{Scenario: s, Metric: mk, Baseline: base,
					Mean: st.Mean, Min: st.Min, Max: st.Max, Wins: wins, Reps: len(ratios)})
			}
		}
	}
	return out
}

// WriteJSON writes runs, aggregates and paired ratios.
func WriteJSON(path string, meta map[string]any, runs []RunResult) error {
	out := map[string]any{
		"meta":       meta,
		"runs":       runs,
		"aggregates": AggregateResults(runs),
		"paired":     PairedRatios(runs, []string{"lat_p50", "lat_p99", "lat_mean", "tps", "long_p99"}),
	}
	data, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

// WriteCSV writes one row per run.
func WriteCSV(path string, runs []RunResult) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	header := []string{"scenario", "policy", "rep", "seed", "workers", "trajectories", "completed", "failed"}
	for _, m := range Metrics {
		header = append(header, m.Key)
	}
	w.Write(header)
	for _, r := range runs {
		row := []string{r.Scenario, r.Policy, fmt.Sprint(r.Rep), fmt.Sprint(r.Seed), fmt.Sprint(r.Workers),
			fmt.Sprint(r.Trajectories), fmt.Sprint(r.Completed), fmt.Sprint(r.Failed)}
		for _, m := range Metrics {
			v := m.Get(r)
			if math.IsNaN(v) {
				row = append(row, "")
			} else {
				row = append(row, fmt.Sprintf("%g", v))
			}
		}
		w.Write(row)
	}
	w.Flush()
	return w.Error()
}

// MarkdownTables renders one comparison table per scenario.
func MarkdownTables(runs []RunResult, scenarioNotes map[string]string) string {
	aggs := AggregateResults(runs)
	byScenario := map[string]map[string]Aggregate{}
	var scenarios []string
	for _, a := range aggs {
		if byScenario[a.Scenario] == nil {
			byScenario[a.Scenario] = map[string]Aggregate{}
			scenarios = append(scenarios, a.Scenario)
		}
		byScenario[a.Scenario][a.Policy] = a
	}
	paired := PairedRatios(runs, []string{"lat_p50", "lat_p99", "lat_mean", "tps", "long_p99"})

	var b strings.Builder
	for _, s := range scenarios {
		cells := byScenario[s]
		reps := 0
		for _, a := range cells {
			reps = a.Reps
		}
		fmt.Fprintf(&b, "### %s\n\n", s)
		if note, ok := scenarioNotes[s]; ok {
			fmt.Fprintf(&b, "%s\n\n", note)
		}
		fmt.Fprintf(&b, "Mean of %d repetitions; [min – max] across repetitions.\n\n", reps)
		b.WriteString("| Metric | FIFO | PriorityGate | Trajectory Scheduler |\n|---|---|---|---|\n")
		for _, m := range Metrics {
			if m.Key == "cap" {
				continue
			}
			fmt.Fprintf(&b, "| %s |", m.Label)
			for _, p := range []string{PolicyFIFO, PolicyPriorityGate, PolicyTAS} {
				a, ok := cells[p]
				st, ok2 := a.Metrics[m.Key]
				if !ok || !ok2 || (st.Mean == 0 && st.Min == 0 && st.Max == 0 && m.Key != "failed") {
					b.WriteString(" – |")
					continue
				}
				val := fmt.Sprintf(m.Format, st.Mean)
				if st.Max != st.Min {
					val += fmt.Sprintf(" ["+m.Format+" – "+m.Format+"]", st.Min, st.Max)
				}
				fmt.Fprintf(&b, " %s |", val)
			}
			b.WriteString("\n")
		}
		if a, ok := cells[PolicyTAS]; ok {
			fmt.Fprintf(&b, "| TAS max-wait dispatches | – | – | %.1f |\n", a.Metrics["cap"].Mean)
		}
		b.WriteString("\nPaired TAS / baseline ratios (same seed per repetition; <1 is better for latency, >1 for throughput):\n\n")
		b.WriteString("| Metric | TAS/FIFO mean [min – max] (reps TAS better) | TAS/PriorityGate mean [min – max] (reps TAS better) |\n|---|---|---|\n")
		for _, mk := range []string{"lat_p50", "lat_p99", "lat_mean", "long_p99", "tps"} {
			label := mk
			for _, m := range Metrics {
				if m.Key == mk {
					label = m.Label
				}
			}
			fmt.Fprintf(&b, "| %s |", label)
			for _, base := range []string{PolicyFIFO, PolicyPriorityGate} {
				found := false
				for _, pr := range paired {
					if pr.Scenario == s && pr.Metric == mk && pr.Baseline == base {
						fmt.Fprintf(&b, " %.3f [%.3f – %.3f] (%d/%d) |", pr.Mean, pr.Min, pr.Max, pr.Wins, pr.Reps)
						found = true
					}
				}
				if !found {
					b.WriteString(" – |")
				}
			}
			b.WriteString("\n")
		}
		b.WriteString("\n")
	}
	return b.String()
}
