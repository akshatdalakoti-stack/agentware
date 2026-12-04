package benchmark

import (
	"math"
	"testing"

	"github.com/akshatdalakoti-stack/agentware/executor"
	"github.com/akshatdalakoti-stack/agentware/scheduler"
)

func TestPercentileNearestRank(t *testing.T) {
	values := make([]float64, 100)
	for i := range values {
		values[i] = float64(i + 1) // 1..100
	}
	cases := map[float64]float64{50: 50, 90: 90, 99: 99, 100: 100, 1: 1}
	for p, want := range cases {
		if got := Percentile(values, p); got != want {
			t.Errorf("p%v = %v, want %v", p, got, want)
		}
	}
	ten := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	if Percentile(ten, 99) != 10 {
		t.Error("with 10 values p99 must be the maximum")
	}
	if Percentile(ten, 50) != 5 {
		t.Error("p50 of 1..10 by nearest rank is 5")
	}
	if Percentile(nil, 50) != 0 {
		t.Error("empty sample")
	}
}

func TestSummarizeDoesNotModifyInput(t *testing.T) {
	in := []float64{3, 1, 2}
	s := Summarize(in)
	if in[0] != 3 || in[1] != 1 {
		t.Fatal("input was sorted in place")
	}
	if s.Mean != 2 || s.Max != 3 || s.P50 != 2 || s.N != 3 {
		t.Fatalf("summary %+v", s)
	}
}

func testMock(seed uint64) *executor.MockBackend {
	cfg := executor.DefaultMockConfig()
	cfg.Seed = seed
	cfg.TimeScale = 0.1
	return executor.NewMockBackend(cfg)
}

// Same seed -> identical plans (the basis of the fair comparison).
func TestGenerateDeterministic(t *testing.T) {
	w := WorkloadConfig{Seed: 7, Trajectories: 200, Arrival: ArrivalPoisson, HintMode: HintNoisy, MaxRetries: 1, FanOutProb: 0.3}
	a := Generate(w, testMock(7), 8)
	b := Generate(w, testMock(7), 8)
	if len(a) != len(b) {
		t.Fatal("different lengths")
	}
	for i := range a {
		if a[i].ID != b[i].ID || a[i].Arrival != b[i].Arrival || a[i].TotalWork != b[i].TotalWork ||
			a[i].Hint != b[i].Hint || a[i].Tenant != b[i].Tenant || len(a[i].Steps) != len(b[i].Steps) {
			t.Fatalf("plan %d differs between identical generations", i)
		}
	}
	c := Generate(WorkloadConfig{Seed: 8, Trajectories: 200, Arrival: ArrivalPoisson, HintMode: HintNoisy, MaxRetries: 1}, testMock(8), 8)
	same := 0
	for i := range a {
		if a[i].TotalWork == c[i].TotalWork {
			same++
		}
	}
	if same > 5 {
		t.Fatalf("different seeds gave %d identical plans", same)
	}
}

func TestGenerateShape(t *testing.T) {
	w := WorkloadConfig{Seed: 3, Trajectories: 2000, HintMode: HintExact}
	plans := Generate(w, testMock(3), 8)
	tenants := map[string]int{}
	for _, p := range plans {
		if p.TrueCalls < 5 || p.TrueCalls > 20 {
			t.Fatalf("trajectory with %d calls", p.TrueCalls)
		}
		if p.Hint != p.TrueCalls {
			t.Fatal("exact hint differs from planned count")
		}
		last := p.Steps[len(p.Steps)-1]
		if last[0].Type.String() != "LLM" {
			t.Fatal("trajectory does not end with an LLM call")
		}
		if p.Arrival != 0 {
			t.Fatal("burst arrival not at t=0")
		}
		if p.CriticalPath <= 0 || p.CriticalPath > p.TotalWork {
			t.Fatal("critical path must be positive and at most total work")
		}
		tenants[p.Tenant]++
	}
	// shares 0.2/0.1/0.3/0.4 within a few percent
	want := map[string]float64{"support": 0.2, "legal": 0.1, "engineering": 0.3, "analytics": 0.4}
	for name, share := range want {
		got := float64(tenants[name]) / float64(len(plans))
		if math.Abs(got-share) > 0.04 {
			t.Errorf("tenant %s share %.3f, want %.2f", name, got, share)
		}
	}
}

func TestPoissonArrivalsHitTargetLoad(t *testing.T) {
	w := WorkloadConfig{Seed: 11, Trajectories: 3000, Arrival: ArrivalPoisson, TargetUtilization: 0.85}
	plans := Generate(w, testMock(11), 8)
	work := 0.0
	for _, p := range plans {
		work += float64(p.TotalWork)
	}
	span := float64(plans[len(plans)-1].Arrival)
	offered := work / (span * 8)
	if math.Abs(offered-0.85) > 0.05 {
		t.Fatalf("offered load %.3f, want ~0.85", offered)
	}
}

func TestNoisyHintsAreNoisyButCentered(t *testing.T) {
	plans := Generate(WorkloadConfig{Seed: 5, Trajectories: 3000, HintMode: HintNoisy}, testMock(5), 8)
	logErr := 0.0
	differ := 0
	for _, p := range plans {
		if p.Hint != p.TrueCalls {
			differ++
		}
		logErr += math.Log(float64(p.Hint) / float64(p.TrueCalls))
	}
	if differ < len(plans)/2 {
		t.Fatal("noisy hints are mostly exact")
	}
	if mean := logErr / float64(len(plans)); math.Abs(mean) > 0.05 {
		t.Fatalf("hint noise is biased: mean log error %.3f", mean)
	}
}

// A tiny end-to-end run: every policy completes the same work, and the
// accounting adds up.
func TestRunAllPoliciesSmall(t *testing.T) {
	w := WorkloadConfig{Seed: 21, Trajectories: 20, HintMode: HintNoisy, MaxRetries: 1}
	mock := executor.DefaultMockConfig()
	mock.Seed = 21
	mock.TimeScale = 0.01
	plans := Generate(w, executor.NewMockBackend(mock), 4)
	expectFail := 0
	for _, p := range plans {
		if p.WillFail {
			expectFail++
		}
	}
	for _, v := range StandardVariants(scheduler.DefaultTASConfig()) {
		res, err := Run(RunConfig{Scenario: "t", Policy: v.Policy, Workers: 4, Mock: mock, TAS: v.TAS}, plans)
		if err != nil {
			t.Fatal(err)
		}
		if res.Completed+res.Failed != 20 {
			t.Fatalf("%s: %d completed + %d failed != 20", v.Label, res.Completed, res.Failed)
		}
		if res.Failed != expectFail {
			t.Fatalf("%s: %d failed, plan says %d", v.Label, res.Failed, expectFail)
		}
		if res.Utilization <= 0 || res.Utilization > 1.01 {
			t.Fatalf("%s: utilization %v", v.Label, res.Utilization)
		}
		if res.Slowdown.P50 < 0.99 {
			t.Fatalf("%s: slowdown below 1 (%v): latency shorter than the critical path", v.Label, res.Slowdown.P50)
		}
	}
}
