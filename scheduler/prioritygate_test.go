package scheduler

import (
	"encoding/json"
	"math"
	"os"
	"testing"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

// The golden file is produced by testdata/gen_pg_golden.py from PriorityGate's
// own scheduler.py. These tests check that the Go port orders work exactly
// as the original Python does.
type pgGolden struct {
	AgingSeconds float64 `json:"aging_seconds"`
	KeyCases     []struct {
		Name        string  `json:"name"`
		Now         float64 `json:"now"`
		Departments map[string]struct {
			Tier         int     `json:"tier"`
			Weight       float64 `json:"weight"`
			BudgetPerMin float64 `json:"budget_per_min"`
			Budget       float64 `json:"budget"`
			VTC          float64 `json:"vtc"`
		} `json:"departments"`
		Items []struct {
			ID      string  `json:"id"`
			Dept    string  `json:"dept"`
			Arrival float64 `json:"arrival"`
		} `json:"items"`
		ExpectedOrder []string       `json:"expected_order"`
		ExpectedRanks map[string]int `json:"expected_ranks"`
	} `json:"key_cases"`
	LiftCases []struct {
		Name        string             `json:"name"`
		VTCBefore   map[string]float64 `json:"vtc_before"`
		Active      []string           `json:"active"`
		Newcomer    string             `json:"newcomer"`
		ExpectedVTC float64            `json:"expected_vtc"`
	} `json:"lift_cases"`
	ChargeCase struct {
		Dept         string  `json:"dept"`
		BudgetPerMin float64 `json:"budget_per_min"`
		StartBudget  float64 `json:"start_budget"`
		Steps        []struct {
			Dt         float64 `json:"dt"`
			Cost       float64 `json:"cost"`
			Budget     float64 `json:"budget"`
			VTC        float64 `json:"vtc"`
			OverBudget bool    `json:"over_budget"`
		} `json:"steps"`
	} `json:"charge_case"`
}

func secs(s float64) time.Time { return base.Add(time.Duration(s * float64(time.Second))) }

func loadGolden(t *testing.T) pgGolden {
	t.Helper()
	data, err := os.ReadFile("testdata/pg_golden.json")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	var g pgGolden
	if err := json.Unmarshal(data, &g); err != nil {
		t.Fatalf("parse golden: %v", err)
	}
	return g
}

func TestPriorityGateMatchesPythonOrdering(t *testing.T) {
	g := loadGolden(t)
	if len(g.KeyCases) == 0 {
		t.Fatal("no cases in golden file")
	}
	for _, kc := range g.KeyCases {
		depts := map[string]Department{}
		for name, d := range kc.Departments {
			depts[name] = Department{Name: name, Tier: d.Tier, Weight: d.Weight, BudgetPerMin: d.BudgetPerMin}
		}
		p := NewPriorityGate(PriorityGateConfig{
			Departments: depts,
			AgingStep:   time.Duration(g.AgingSeconds * float64(time.Second)),
		}, base)

		byCall := map[*agent.Call]string{}
		items := map[string]*pgItem{}
		for i, it := range kc.Items {
			c := &agent.Call{Status: agent.CallPending, EnqueueSeq: uint64(i)}
			byCall[c] = it.ID
			p.CallReady(&agent.Trajectory{Tenant: it.Dept}, c, secs(it.Arrival))
			items[it.ID] = p.items[len(p.items)-1]
		}
		// The golden case states the department state at decision time.
		for name, d := range kc.Departments {
			p.depts[name].vtc = d.VTC
			p.depts[name].budget = d.Budget
			p.depts[name].lastRefill = base
		}
		now := secs(kc.Now)
		for id, want := range kc.ExpectedRanks {
			if got := p.effectiveRank(items[id], now); got != want {
				t.Fatalf("%s: rank of %s = %d, python says %d", kc.Name, id, got, want)
			}
		}
		var got []string
		for {
			c := p.Next(now)
			if c == nil {
				break
			}
			c.Status = agent.CallRunning
			got = append(got, byCall[c])
		}
		if len(got) != len(kc.ExpectedOrder) {
			t.Fatalf("%s: drained %d calls, want %d", kc.Name, len(got), len(kc.ExpectedOrder))
		}
		for i := range got {
			if got[i] != kc.ExpectedOrder[i] {
				t.Fatalf("%s: order %v, python says %v", kc.Name, got, kc.ExpectedOrder)
			}
		}
	}
}

func TestPriorityGateVTCLiftMatchesPython(t *testing.T) {
	g := loadGolden(t)
	for _, lc := range g.LiftCases {
		p := NewPriorityGate(DefaultPriorityGateConfig(), base)
		for name, v := range lc.VTCBefore {
			p.depts[name].vtc = v
		}
		for _, name := range lc.Active {
			p.depts[name].running = 1
		}
		p.CallReady(&agent.Trajectory{Tenant: lc.Newcomer}, &agent.Call{Status: agent.CallPending}, base)
		if got := p.depts[lc.Newcomer].vtc; math.Abs(got-lc.ExpectedVTC) > 1e-9 {
			t.Fatalf("%s: vtc of %s = %v, python says %v", lc.Name, lc.Newcomer, got, lc.ExpectedVTC)
		}
	}
}

func TestPriorityGateChargeMatchesPython(t *testing.T) {
	g := loadGolden(t)
	cc := g.ChargeCase
	d := &pgDept{spec: Department{Name: cc.Dept, Tier: TierHigh, Weight: 2, BudgetPerMin: cc.BudgetPerMin},
		budget: cc.StartBudget, lastRefill: base}
	elapsed := 0.0
	for i, st := range cc.Steps {
		elapsed += st.Dt
		now := secs(elapsed)
		d.charge(now, st.Cost)
		if math.Abs(d.budget-st.Budget) > 1e-6 || math.Abs(d.vtc-st.VTC) > 1e-9 || d.overBudget(now) != st.OverBudget {
			t.Fatalf("step %d: budget %v vtc %v over %v; python %v %v %v",
				i, d.budget, d.vtc, d.overBudget(now), st.Budget, st.VTC, st.OverBudget)
		}
	}
}

// Readable spot checks of the same rules.
func TestPriorityGateTierThenArrival(t *testing.T) {
	p := NewPriorityGate(DefaultPriorityGateConfig(), base)
	add := func(dept string, s float64) *agent.Call {
		c := &agent.Call{Status: agent.CallPending}
		p.CallReady(&agent.Trajectory{Tenant: dept}, c, secs(s))
		return c
	}
	a1 := add("analytics", 0)
	e1 := add("engineering", 1)
	s1 := add("support", 2)
	l1 := add("legal", 3)
	now := secs(4)
	want := []*agent.Call{s1, l1, e1, a1}
	for i, w := range want {
		got := p.Next(now)
		if got != w {
			t.Fatalf("pick %d wrong", i)
		}
		got.Status = agent.CallRunning
	}
}

func TestPriorityGateAgingPromotesBatchToNormal(t *testing.T) {
	p := NewPriorityGate(DefaultPriorityGateConfig(), base)
	old := &agent.Call{Status: agent.CallPending, EnqueueSeq: 1}
	p.CallReady(&agent.Trajectory{Tenant: "analytics"}, old, secs(0))
	fresh := &agent.Call{Status: agent.CallPending, EnqueueSeq: 2}
	p.CallReady(&agent.Trajectory{Tenant: "engineering"}, fresh, secs(40))
	// at t=40 s analytics has aged one step (batch 3 -> normal 2); same rank,
	// equal VTC, and it arrived first, so it goes first
	if got := p.Next(secs(40)); got != old {
		t.Fatal("aged batch call should run before a newer normal call")
	}
}

func TestPriorityGateBudgetDemotes(t *testing.T) {
	cfg := DefaultPriorityGateConfig()
	sup := cfg.Departments["support"]
	sup.BudgetPerMin = 60 // 1 unit per second
	cfg.Departments["support"] = sup
	p := NewPriorityGate(cfg, base)
	p.depts["support"].budget = 0
	s := &agent.Call{Status: agent.CallPending, EnqueueSeq: 1}
	p.CallReady(&agent.Trajectory{Tenant: "support"}, s, base)
	e := &agent.Call{Status: agent.CallPending, EnqueueSeq: 2}
	p.CallReady(&agent.Trajectory{Tenant: "engineering"}, e, base)
	if got := p.Next(base); got != e {
		t.Fatal("over-budget critical work should be demoted below normal")
	}
}

func TestPriorityGateSkipsRemovedTrajectory(t *testing.T) {
	p := NewPriorityGate(DefaultPriorityGateConfig(), base)
	tr := &agent.Trajectory{ID: "x", Tenant: "support", Status: agent.StatusCancelled}
	c := &agent.Call{Status: agent.CallPending}
	p.CallReady(tr, c, base)
	c.Status = agent.CallCancelled
	p.TrajectoryRemoved(tr, base)
	if p.Next(base) != nil || p.QueuedCalls() != 0 {
		t.Fatal("cancelled call still schedulable")
	}
}
