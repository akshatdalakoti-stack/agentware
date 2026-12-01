package scheduler

import (
	"math"
	"time"

	"github.com/akshatdalakoti-stack/agentware/agent"
)

// Tier ranks, copied from PriorityGate's scheduler.py (TIERS).
const (
	TierCritical   = 0
	TierHigh       = 1
	TierNormal     = 2
	TierBatch      = 3
	TierBestEffort = 4
)

// Department mirrors one entry of PriorityGate's config.json "departments".
type Department struct {
	Name   string
	Tier   int     // TierCritical ... TierBestEffort
	Weight float64 // fair-share weight
	// BudgetPerMin is the refill rate of the department's budget, in cost
	// units per minute. PriorityGate charged tokens; here the cost of a call
	// is its measured execution time in milliseconds. Zero means unlimited,
	// exactly as tokens_per_min = 0 does in PriorityGate.
	BudgetPerMin float64
}

// PriorityGateConfig holds the ported policy's parameters.
type PriorityGateConfig struct {
	Departments map[string]Department
	// AgingStep: a rank worse than normal is promoted one tier per AgingStep
	// since the work was last served (PriorityGate: AGING_SECONDS = 30).
	AgingStep time.Duration
	// DefaultDepartment is used for tenants not listed in Departments.
	DefaultDepartment Department
}

// DefaultDepartments is PriorityGate's config.json with budgets switched off.
// Budgets are off by default because their effect depends entirely on the
// budget numbers chosen, which have no counterpart in this workload; the
// budget code path is still ported and unit-tested.
func DefaultDepartments() map[string]Department {
	return map[string]Department{
		"support":     {Name: "support", Tier: TierCritical, Weight: 4},
		"legal":       {Name: "legal", Tier: TierHigh, Weight: 2},
		"engineering": {Name: "engineering", Tier: TierNormal, Weight: 2},
		"analytics":   {Name: "analytics", Tier: TierBatch, Weight: 1},
	}
}

// DefaultPriorityGateConfig returns PriorityGate's own constants.
func DefaultPriorityGateConfig() PriorityGateConfig {
	return PriorityGateConfig{
		Departments:       DefaultDepartments(),
		AgingStep:         30 * time.Second,
		DefaultDepartment: Department{Name: "default", Tier: TierNormal, Weight: 1},
	}
}

// pgDept is the live state of one department (PriorityGate's Dept class).
type pgDept struct {
	spec       Department
	vtc        float64
	budget     float64
	lastRefill time.Time
	queued     int // calls of this department waiting in the policy
	running    int // calls of this department running in a worker
}

func (d *pgDept) refill(now time.Time) {
	if d.spec.BudgetPerMin <= 0 {
		return
	}
	dt := now.Sub(d.lastRefill).Seconds()
	if dt > 0 {
		d.budget = math.Min(d.spec.BudgetPerMin, d.budget+dt*d.spec.BudgetPerMin/60.0)
		d.lastRefill = now
	}
}

// charge is Dept.charge: drain the budget and advance the virtual counter.
func (d *pgDept) charge(now time.Time, cost float64) {
	d.refill(now)
	d.budget = math.Max(0, d.budget-cost)
	d.vtc += cost / d.spec.Weight
}

func (d *pgDept) overBudget(now time.Time) bool {
	d.refill(now)
	return d.spec.BudgetPerMin > 0 && d.budget <= 0
}

// pgItem is one queued call plus the bookkeeping PriorityGate keeps on a
// Sequence (arrival, last_served).
type pgItem struct {
	call       *agent.Call
	dept       *pgDept
	arrival    time.Time
	lastServed time.Time
}

// PriorityGatePolicy is the request-level port of PriorityGate's
// PriorityScheduler. Sort key, as in scheduler.py:
//
//	(effective_rank, department.vtc, arrival)
//
// with EnqueueSeq as a last tie-breaker for equal timestamps.
//
// Not ported, because they need token-level execution: mid-quantum
// preemption, migration of paused sequences and KV-slot eviction. A call to
// an opaque LLM or tool backend cannot be paused halfway, so this port is
// non-preemptive: once a call starts it runs to the end.
type PriorityGatePolicy struct {
	cfg   PriorityGateConfig
	depts map[string]*pgDept
	items []*pgItem
}

// NewPriorityGate builds the ported policy.
func NewPriorityGate(cfg PriorityGateConfig, now time.Time) *PriorityGatePolicy {
	def := DefaultPriorityGateConfig()
	if cfg.AgingStep <= 0 {
		cfg.AgingStep = def.AgingStep
	}
	if cfg.Departments == nil {
		cfg.Departments = def.Departments
	}
	if cfg.DefaultDepartment.Weight <= 0 {
		cfg.DefaultDepartment = def.DefaultDepartment
	}
	p := &PriorityGatePolicy{cfg: cfg, depts: map[string]*pgDept{}}
	for name, spec := range cfg.Departments {
		if spec.Weight <= 0 {
			spec.Weight = 1
		}
		p.depts[name] = &pgDept{spec: spec, budget: spec.BudgetPerMin, lastRefill: now}
	}
	return p
}

func (p *PriorityGatePolicy) Name() string { return "prioritygate" }

func (p *PriorityGatePolicy) deptFor(tenant string, now time.Time) *pgDept {
	d, ok := p.depts[tenant]
	if ok {
		return d
	}
	spec := p.cfg.DefaultDepartment
	spec.Name = tenant
	d = &pgDept{spec: spec, budget: spec.BudgetPerMin, lastRefill: now}
	p.depts[tenant] = d
	return d
}

// effectiveRank is PriorityScheduler.effective_rank.
func (p *PriorityGatePolicy) effectiveRank(it *pgItem, now time.Time) int {
	rank := it.dept.spec.Tier
	if it.dept.overBudget(now) {
		rank = TierBestEffort
	}
	if rank > TierNormal { // aging: never above normal
		waited := now.Sub(it.lastServed)
		steps := int(waited / p.cfg.AgingStep)
		rank = rank - steps
		if rank < TierNormal {
			rank = TierNormal
		}
	}
	return rank
}

// less compares two queued calls by (rank, vtc, arrival, seq).
func (p *PriorityGatePolicy) less(a, b *pgItem, now time.Time) bool {
	ra := p.effectiveRank(a, now)
	rb := p.effectiveRank(b, now)
	if ra != rb {
		return ra < rb
	}
	if a.dept.vtc != b.dept.vtc {
		return a.dept.vtc < b.dept.vtc
	}
	if !a.arrival.Equal(b.arrival) {
		return a.arrival.Before(b.arrival)
	}
	return a.call.EnqueueSeq < b.call.EnqueueSeq
}

// CallReady is BaseScheduler.submit + PriorityScheduler.on_submit: the VTC
// lift stops a department that was idle from banking credit while away.
func (p *PriorityGatePolicy) CallReady(t *agent.Trajectory, c *agent.Call, now time.Time) {
	d := p.deptFor(t.Tenant, now)
	if d.queued == 0 && d.running == 0 {
		minActive := math.Inf(1)
		for _, other := range p.depts {
			if other == d {
				continue
			}
			if other.queued > 0 || other.running > 0 {
				if other.vtc < minActive {
					minActive = other.vtc
				}
			}
		}
		if !math.IsInf(minActive, 1) && minActive > d.vtc {
			d.vtc = minActive
		}
	}
	d.queued++
	p.items = append(p.items, &pgItem{call: c, dept: d, arrival: now, lastServed: now})
}

// Next sorts nothing: it scans for the minimum key. PriorityGate re-sorted
// all candidates on every decision (keys move with aging and budgets), so a
// full pass per decision is the faithful cost. O(n) per decision.
func (p *PriorityGatePolicy) Next(now time.Time) *agent.Call {
	best := -1
	for i := 0; i < len(p.items); i++ {
		it := p.items[i]
		if it.call.Status != agent.CallPending {
			continue
		}
		if best < 0 || p.less(it, p.items[best], now) {
			best = i
		}
	}
	if best < 0 {
		p.sweep() // only stale entries left, if any
		return nil
	}
	chosen := p.items[best]
	// swap-remove: order in the slice does not matter, Next always scans
	last := len(p.items) - 1
	p.items[best] = p.items[last]
	p.items[last] = nil
	p.items = p.items[:last]
	chosen.dept.queued--
	chosen.dept.running++
	return chosen.call
}

// sweep removes entries whose calls are no longer pending.
func (p *PriorityGatePolicy) sweep() {
	kept := p.items[:0]
	for i := 0; i < len(p.items); i++ {
		if p.items[i].call.Status == agent.CallPending {
			kept = append(kept, p.items[i])
		}
	}
	for i := len(kept); i < len(p.items); i++ {
		p.items[i] = nil
	}
	p.items = kept
}

func (p *PriorityGatePolicy) CallStarted(t *agent.Trajectory, c *agent.Call, now time.Time) {}

// CallFinished is BaseScheduler.release: charge the department for the work
// it was served.
func (p *PriorityGatePolicy) CallFinished(t *agent.Trajectory, c *agent.Call, now time.Time) {
	d := p.deptFor(t.Tenant, now)
	if d.running > 0 {
		d.running--
	}
	cost := float64(c.ActualExecTime) / float64(time.Millisecond)
	d.charge(now, cost)
}

func (p *PriorityGatePolicy) TrajectoryChanged(t *agent.Trajectory, now time.Time) {}

// TrajectoryRemoved fixes the queued counts for calls that were cancelled
// while still in the queue.
func (p *PriorityGatePolicy) TrajectoryRemoved(t *agent.Trajectory, now time.Time) {
	if t.Status == agent.StatusCompleted {
		return
	}
	for _, d := range p.depts {
		d.queued = 0
	}
	for i := 0; i < len(p.items); i++ {
		if p.items[i].call.Status == agent.CallPending {
			p.items[i].dept.queued++
		}
	}
	p.sweep()
}

func (p *PriorityGatePolicy) QueuedCalls() int {
	n := 0
	for _, d := range p.depts {
		n += d.queued
	}
	return n
}

// Stats reports each department's virtual counter.
func (p *PriorityGatePolicy) Stats() map[string]float64 {
	out := map[string]float64{}
	for name, d := range p.depts {
		out["vtc_"+name] = d.vtc
	}
	return out
}
