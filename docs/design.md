# Design notes (written before implementation)

## What exists

PriorityGate (my earlier hackathon project) is a **Python** gateway. It
schedules **tokens** of LLM requests on a simulated GPU. Its `PriorityScheduler`
orders work by the tuple

    (effective_rank, department.vtc, arrival)

- `effective_rank` = department tier (critical 0 … best-effort 4), demoted to
  best-effort while the department's token budget is empty, then promoted one
  tier per 30 s since the request was last served, never above `normal`.
- `vtc` = virtual token counter, `vtc += served / weight`, charged after work
  is served. A department submitting while it has nothing queued or running is
  lifted to `min(vtc of active departments)` so idling cannot bank credit.
- Ties fall back to arrival time.

It also preempts mid-quantum, migrates paused work between replicas and evicts
KV slots. Those three mechanisms depend on token-level execution and a KV
cache, and they have no meaning for an opaque LLM/tool call, which cannot be
paused halfway.

## Decision: a Go module that ports the PriorityGate *policy*

The project brief asks for Go, so this repository is a new Go module. The
Python repository is not modified. PriorityGate's ranking policy (tier, budget
demotion, aging, VTC fair share, arrival) is ported to Go as
`scheduler.PriorityGatePolicy` and used as baseline 2. The port is
request-level and non-preemptive: one call = one unit of work, and the
"served work" charged to VTC and budgets is the call's measured execution time
instead of a token count.

## Common execution model (identical for all three policies)

    agent goroutine ──Submit(call)──▶ Engine ──policy.CallReady──▶ Policy
                                        ▲                          │
         result channel ◀── worker ◀────┴──── policy.Next() ◀──────┘
                              │
                              └─ Backend.Execute(ctx, call)   (lock NOT held)

- One engine mutex guards trajectory state and the policy. Policies are plain
  single-threaded data structures; the engine calls them only with the lock
  held. Backend calls run with the lock released.
- Workers **pull**: a free worker asks the policy for the most urgent call
  (as PriorityGate does). Idle workers block on a `sync.Cond`, so nothing busy-waits.
- Agents submit one call at a time and wait for its result before deciding the
  next call. This is the dependency structure of a real agent. It is the same
  for every policy; only `Next()` differs.

## TAS in one line

Pick the runnable trajectory with the smallest

    key = R̂ / w + α · readySince

where `R̂` is estimated remaining work (ms), `w` the priority weight and
`readySince` the time its current call became runnable. Because `α·now` is
common to all trajectories, this is the same ordering as
`R̂/w − α·(now − readySince)`, so the heap never needs re-sorting as time passes.
A second heap ordered by `readySince` enforces a hard maximum wait.
Details and the reasoning behind each parameter: `scheduling_algorithm.md`.

## Backward compatibility

There is no existing Go API to break. The Python PriorityGate is untouched. The
FIFO and PriorityGate policies share the engine with TAS but have their own
code paths, and they ignore TAS-only fields (per-trajectory in-flight limits,
remaining-work estimates).
