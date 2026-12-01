"""
Generates pg_golden.json from PriorityGate's own scheduler.py, so the Go port
(scheduler/prioritygate.go) is checked against the original code, not against
a re-reading of it.

    python gen_pg_golden.py <path-to-prioritygate-folder> > pg_golden.json

Only pure parts of PriorityScheduler are used: Dept (budget refill/charge),
effective_rank, key and on_submit. No engine, pool or GPU is needed.
"""
import json
import random
import sys
import types

sys.path.insert(0, sys.argv[1])
import scheduler as pg  # noqa: E402

BASE = 1000.0
TIER_OF = {"support": "critical", "legal": "high", "engineering": "normal", "analytics": "batch"}
WEIGHT = {"support": 4, "legal": 2, "engineering": 2, "analytics": 1}


def make_sched(budgets, vtcs, levels):
    depts = {}
    for name in TIER_OF:
        spec = {"api_key": "k-" + name, "tier": TIER_OF[name], "weight": WEIGHT[name],
                "tokens_per_min": budgets.get(name, 0)}
        d = pg.Dept(name, spec)
        d._last_refill = BASE
        d.vtc = vtcs.get(name, 0.0)
        d.budget = levels.get(name, d.tokens_per_min)
        depts[name] = d
    s = pg.PriorityScheduler.__new__(pg.PriorityScheduler)
    s.depts = depts
    s.pending = []
    return s


def key_case(rng, idx):
    names = list(TIER_OF)
    budgets, levels = {}, {}
    for n in names:
        if rng.random() < 0.3:
            budgets[n] = rng.choice([600.0, 6000.0])
            levels[n] = rng.choice([0.0, budgets[n] / 2])
    vtcs = {n: float(rng.choice([0, 0, 10, 25, 25, 80])) for n in names}
    sched = make_sched(budgets, vtcs, levels)
    items = []
    for i in range(rng.randint(4, 12)):
        dept = rng.choice(names)
        arrival = BASE + rng.choice([0.0, 0.5, 1.0, 5.0, 20.0, 31.0, 45.0, 61.0, 95.0]) + i * 1e-3
        items.append(types.SimpleNamespace(id="c%d" % i, dept=dept, arrival=arrival, last_served=arrival))
    # decisions happen after every item has arrived (a queued item cannot
    # have a negative wait)
    latest = max(s.arrival for s in items)
    now = latest + rng.choice([0.0, 1.0, 35.0, 70.0, 100.0, 130.0])
    order = sorted(items, key=lambda s: sched.key(s, now))
    return {
        "name": "keys-%d" % idx,
        "now": now - BASE,
        "departments": {n: {"tier": pg.TIERS[TIER_OF[n]], "weight": WEIGHT[n],
                            "budget_per_min": budgets.get(n, 0.0),
                            "budget": levels.get(n, budgets.get(n, 0.0)),
                            "vtc": vtcs[n]} for n in names},
        "items": [{"id": s.id, "dept": s.dept, "arrival": s.arrival - BASE} for s in items],
        "expected_order": [s.id for s in order],
        "expected_ranks": {s.id: sched.effective_rank(s, now) for s in items},
    }


def lift_case(rng, idx):
    names = list(TIER_OF)
    vtcs = {n: float(rng.choice([0, 5, 20, 50, 120])) for n in names}
    sched = make_sched({}, vtcs, {})
    active = [n for n in names if rng.random() < 0.5]
    for n in active:
        sched.pending.append(types.SimpleNamespace(dept=n))
    newcomer = rng.choice(names)
    seq = types.SimpleNamespace(dept=newcomer)
    sched.on_submit(seq, sched.depts[newcomer])
    return {"name": "lift-%d" % idx, "vtc_before": vtcs, "active": active,
            "newcomer": newcomer, "expected_vtc": sched.depts[newcomer].vtc}


def charge_case():
    sched = make_sched({"legal": 600.0}, {}, {"legal": 100.0})
    d = sched.depts["legal"]
    steps = []
    for (dt, tok) in [(0.0, 40), (1.0, 80), (30.0, 10), (0.0, 500), (120.0, 0)]:
        now = BASE + sum(s["dt"] for s in steps) + dt
        d.charge(now, tok)
        steps.append({"dt": dt, "cost": tok, "budget": d.budget, "vtc": d.vtc,
                      "over_budget": d.over_budget(now)})
    return {"dept": "legal", "budget_per_min": 600.0, "start_budget": 100.0, "steps": steps}


rng = random.Random(20261205)
out = {
    "source": "PriorityGate scheduler.py (PriorityScheduler.key / effective_rank / on_submit, Dept.charge)",
    "aging_seconds": pg.AGING_SECONDS,
    "key_cases": [key_case(rng, i) for i in range(200)],
    "lift_cases": [lift_case(rng, i) for i in range(100)],
    "charge_case": charge_case(),
}
json.dump(out, sys.stdout, indent=1)
