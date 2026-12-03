package benchmark

import (
	"math"
	"sort"
)

// Summary describes a sample of values.
type Summary struct {
	N    int     `json:"n"`
	Mean float64 `json:"mean"`
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P99  float64 `json:"p99"`
	Max  float64 `json:"max"`
}

// Percentile uses the nearest-rank method on a sorted copy:
//
//	rank = ceil(p/100 * n), value = sorted[rank-1]
//
// It always returns an observed value (no interpolation). With n = 100,
// p99 is the 99th smallest value; with n = 10, p99 is the maximum. The same
// function is used for every policy.
func Percentile(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	rank := int(math.Ceil(p / 100 * float64(n)))
	if rank < 1 {
		rank = 1
	}
	if rank > n {
		rank = n
	}
	return sorted[rank-1]
}

// Summarize computes mean and nearest-rank percentiles.
func Summarize(values []float64) Summary {
	if len(values) == 0 {
		return Summary{}
	}
	sorted := make([]float64, len(values))
	copy(sorted, values)
	sort.Float64s(sorted)
	sum := 0.0
	for _, v := range sorted {
		sum += v
	}
	return Summary{
		N:    len(sorted),
		Mean: sum / float64(len(sorted)),
		P50:  Percentile(sorted, 50),
		P90:  Percentile(sorted, 90),
		P99:  Percentile(sorted, 99),
		Max:  sorted[len(sorted)-1],
	}
}

// RunResult is everything measured in one run of one policy on one workload.
type RunResult struct {
	Scenario string `json:"scenario"`
	Policy   string `json:"policy"`
	Rep      int    `json:"rep"`
	Seed     uint64 `json:"seed"`
	Workers  int    `json:"workers"`

	Trajectories int `json:"trajectories"`
	Completed    int `json:"completed"`
	Failed       int `json:"failed"`

	// End-to-end latency of completed trajectories, ms:
	// completion time - submission (creation) time.
	Latency Summary `json:"latency_ms"`
	// Slowdown = latency / critical path (1.0 = no queueing at all).
	Slowdown Summary `json:"slowdown"`

	MakespanSec float64 `json:"makespan_sec"`
	TasksPerSec float64 `json:"tasks_per_sec"`
	CallsPerSec float64 `json:"calls_per_sec"`

	CallWait     Summary            `json:"call_wait_ms"`     // per-call queue wait
	TrajWait     Summary            `json:"traj_wait_ms"`     // per-trajectory total queue wait
	MaxCallWait  float64            `json:"max_call_wait_ms"` // worst single queue wait
	Utilization  float64            `json:"worker_utilization"`
	Decisions    int64              `json:"decisions"`
	OverheadNs   float64            `json:"overhead_ns_per_decision"` // policy time / decisions
	OverheadPct  float64            `json:"overhead_pct_of_capacity"` // policy time / (workers x makespan)
	CapDispatch  float64            `json:"cap_dispatches"`           // TAS max-wait bound firings
	CallsTotal   int64              `json:"calls_total"`
	CallsFailed  int64              `json:"calls_failed"`
	ByTenant     map[string]Summary `json:"latency_by_tenant_ms"`
	ByLength     map[string]Summary `json:"latency_by_length_ms"`
	SlowByLength map[string]Summary `json:"slowdown_by_length"`
}

// lengthBucket groups trajectories by planned call count.
func lengthBucket(calls int) string {
	if calls <= 8 {
		return "short(<=8)"
	}
	if calls >= 15 {
		return "long(>=15)"
	}
	return "medium(9-14)"
}
