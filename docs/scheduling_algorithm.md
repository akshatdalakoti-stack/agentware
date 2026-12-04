# Trajectory-Aware Scheduling (TAS): the algorithm

## 1. Why request-level scheduling falls short for agents

An agent task is a chain: `LLM → tool → LLM → tool → … → LLM`. Each call can
only be submitted after the previous one returns. A request-level scheduler
(FIFO, or PriorityGate's per-request priority) sees each call as an
independent request:

- **FIFO**: after every call the trajectory goes to the back of one shared
  queue. With N trajectories competing for W workers, every trajectory waits
  about N/W calls per step. All tasks advance in lock-step and **all finish
  near the end**: a 5-call task finishes about as late as a 20-call task. It is
  processor sharing at call granularity.
- **Per-request priority** (PriorityGate) fixes ordering *between tenants*,
  but within a tier it is FIFO again. It does not know that one request is the
  last call of an almost-finished task and another the first of twenty.

What decides a task's completion time is how much of the task is left, and
no single request carries that. TAS makes the trajectory the scheduling unit
and ranks it by its estimated remaining work.

## 2. Request-level vs trajectory-level

| | Request-level (FIFO, PriorityGate) | Trajectory-level (TAS) |
|---|---|---|
| Unit in the ready structure | one call | one trajectory (with its own call queue) |
| Ordering signal | call arrival (and tenant tier/VTC) | trajectory's remaining work, priority, wait |
| State kept per task | none | progress, remaining-work estimate, in-flight count |
| Per-task concurrency limit | not possible | `MaxInFlight` (default 1) |
| Decision cost | O(1) FIFO; O(n) PriorityGate scan | O(log n) heap |

All three run in the same engine with the same workers and backend, and the
agents behave identically: they submit a call, wait for it, then decide the
next. Only `Policy.Next()` differs.

## 3. Remaining-work estimate

After every change to a trajectory (call added, dispatched, finished,
estimate revised) the engine calls `Estimator.Update`:

```
R = Σ est(c) for c in queued and running calls
  + F × m

F = max(0, Ê − submitted)          estimated calls not yet submitted
Ê = max(hint, submitted)           if the agent gave a hint
  = max(L̄, submitted)              else, if trajectories have completed
  = submitted                      else (no future work assumed)
m = p·μ_LLM + (1−p)·μ_TOOL         expected time of one future call
p = share of LLM calls in this trajectory so far
    (global share if it has none yet; 0.5 if nothing is known)
est(c) = the call's own estimate if the agent gave one, else μ_type(c)
```

- `μ_LLM`, `μ_TOOL` are exponentially weighted moving averages (EWMA) of
  measured execution times, one per call type, learned from every finished
  call. Smoothing factor `a = 0.1`. An EWMA with factor `a` weighs history
  like a simple moving average over about `N = 2/a − 1 = 19` samples, about
  one long trajectory's worth of calls. It tracks a drifting backend without
  reacting to a single slow call.
- `L̄` is the EWMA of the call count of completed trajectories.
- **Cold start.** Before the first call of any type finishes, every call is
  costed at the same constant (`ColdStartCallTime`). `R` is then proportional
  to the remaining call count, which is the specified fall-back to call
  counts. The constant only affects the first few decisions of a run.
- **Unknown or changing totals.** `Ê` is never below the calls already
  submitted, so `F` is never negative. An agent that overshoots its estimate
  simply has `F = 0` until it finishes. Agents can revise the hint with
  `Engine.UpdateEstimate`, which re-keys the trajectory immediately.

**Progress** = `completed calls / max(Ê_hint, submitted)`, clamped to
[0, 1]. It is used as a tie-breaker. Remaining work already shrinks as a task
progresses, so progress is not added to the score a second time.

## 4. The scheduling score

Lower runs first:

```
score_i(now) = R_i / w_i − α · (A_i + (now − r_i))
```

| Symbol | Meaning | Unit | Default and reason |
|---|---|---|---|
| `R_i` | estimated remaining work of trajectory i | ms | from §3 |
| `w_i` | base priority weight (> 0) | — | the tenant's PriorityGate weight (support 4, legal 2, engineering 2, analytics 1), so both priority-aware policies use the same numbers |
| `r_i` | time the trajectory's current call became runnable | ms | set when it becomes runnable; reset each time it is served |
| `A_i` | queue wait accumulated in the trajectory's **earlier** calls | ms | `Trajectory.AccumulatedWaitTime`; 0 when `TrajectoryAging` is off |
| `α` | aging rate: ms of weighted remaining work forgiven per ms waited | — | **1.0**, chosen on held-out tuning seeds (`benchmark_results.md` §4) |
| `TrajectoryAging` | age on total waiting (`A_i` + current wait) instead of the current wait only | — | **on**, chosen on the same tuning seeds (see below) |
| `MaxWait` | hard bound on how long a runnable trajectory waits | time | 30 s (unscaled); an operator bound, not a tuned constant |

`R/w` is Smith's rule (weighted shortest processing time). On a single
machine, ordering jobs by processing time ÷ weight minimises total weighted
completion time. TAS applies it to the *remaining* work of each trajectory
(SERPT) and re-applies it at every call boundary.

### Why aging uses the trajectory's total wait

The first version aged only on the current call's wait (`A_i = 0`). That wait
resets every time the trajectory is served. Under sustained load a long,
low-weight trajectory was overtaken by a little at **each** of its ~15 steps
and never built up credit. Its p99 latency came out about 1.8× FIFO's, and no
α up to 2 fixed it (tuning run 1, kept in `results/tune-v1-call-aging/`).
Counting the trajectory's accumulated wait gives a long task credit that
grows across its life. That is exactly the "time already spent waiting"
signal the trajectory abstraction makes available. Tuning run 2 measured both
modes side by side: with total-wait aging at α = 1 the sustained p99 returned
to FIFO's level (904 vs 883 ms) while mean latency stayed below FIFO.

### Why the heap stays correct although the score changes with time

```
score_i(now) = (R_i / w_i + α · (r_i − A_i)) − α · now = key_i − α · now
```

`α · now` is the same for every trajectory at a given instant, so ordering by
score is exactly ordering by `key_i = R_i/w_i + α·(r_i − A_i)`, which does
**not** depend on `now`. `A_i` only grows when one of the trajectory's calls
is dispatched, and at that moment the trajectory leaves the heap. So `key_i`
only changes when trajectory i's own state changes,
and at that moment TAS recomputes it (`heap.Fix`). No periodic re-sorting or
promotion pass is needed, and the ranking is exact at every decision.
`TestTASKeyOrderEqualsScoreOrderAtAnyTime` checks this on random inputs.

### What α means: virtual deadlines

Divide the key by α: `(r_i − A_i) + R_i/(w_i·α)`. TAS is **earliest virtual
deadline first**: when a trajectory becomes runnable it receives a virtual
deadline equal to "now − what it has already waited + its weighted remaining
work ÷ α".

- `α → 0`: deadlines are infinitely far apart and only `R/w` matters. This is
  pure weighted SRPT, which can starve long tasks.
- `α → ∞`: only `r_i` matters. Oldest-runnable-first is request-level FIFO.

So α is the dial between SRPT (best mean latency) and FIFO (best fairness).
The default comes from a sensitivity sweep on seeds never used in the
reported results.

### Starvation bound

Trajectory i (runnable since `r_i`) is dispatched before any trajectory j with
a larger key. A trajectory j that becomes runnable at `r_j` can overtake i
only if

```
(r_j − A_j) − (r_i − A_i) < (R_i/w_i − R_j/w_j) / α  ≤  R_i / (w_i · α)
```

Since `A_j ≥ 0`, any j with `r_j − r_i ≥ R_i/(w_i·α) − A_i` cannot overtake i.
Only work that becomes runnable within a window of length
`R_i/(w_i·α) − A_i` after `r_i` can overtake it, plus whatever was already
ahead at `r_i`. With a finite arrival rate that is a finite amount of work, so
i is always served eventually. The window shrinks as i accumulates wait.
Example: with `R_i = 4 s`, `w_i = 1`, `α = 1` and no earlier wait, nothing that
becomes runnable more than 4 s after i can overtake it. If i has already
waited 1 s in earlier steps, the window is 3 s.

The `MaxWait` bound is the safety net for the parameters where that window is
too long. A second heap orders runnable trajectories by `r_i`. If the oldest
has waited `≥ MaxWait`, it is dispatched before anything else, and several
overdue trajectories go oldest-first. `TestTASStarvationPrevention` shows pure
SRPT starving a long task under a stream of short ones, and both aging and the
bound preventing it.

### Tie-breaking

Equal keys: higher progress first, then older trajectory (`CreatedAt`), then
ID. The order is fully deterministic.

## 5. Scheduling quantum and in-flight limit

One decision dispatches **one call**. After dispatch the trajectory leaves
both heaps and re-enters only when it is runnable again: alive, a call queued,
and fewer than `MaxInFlight` calls running. It re-enters with a fresh `r_i`
and a recomputed `R_i`. A trajectory holding 20 queued calls therefore holds at
most `MaxInFlight` workers (default 1), and each of its calls competes afresh
against every other trajectory. Calls of one trajectory are always dispatched
in submission order (`Trajectory.Dispatch` refuses anything else), which
preserves the agent's data dependencies.

## 6. Re-evaluation points

| Event | What TAS does |
|---|---|
| call added | trajectory becomes runnable (new `r_i`) or is re-keyed (R grew) |
| call dispatched | removed from heaps; re-added with `r_i = now` if still runnable (parallel) |
| call finished | progress and `R` updated, trajectory re-keyed or re-added |
| estimate revised | re-keyed |
| completed / failed / cancelled | removed from every structure |

**Approximation.** The per-type moving averages are global and change after
every finished call. A trajectory's key uses the averages from its own last
event. Keys of other trajectories are not refreshed on each global update,
because that would cost O(n log n) per call. The drift is small: averages move
by `a = 10%` of one sample's deviation. Each key is refreshed at the
trajectory's next event. The MaxWait bound does not depend on estimates.

## 7. Complexity

n = runnable trajectories in the policy.

| Operation | FIFO | PriorityGate port | TAS |
|---|---|---|---|
| submit (`CallReady`) | O(1) amortised | O(1) + O(#tenants) VTC lift | O(log n) |
| dispatch (`Next` + `CallStarted`) | O(1) amortised | **O(n)** scan, as the original re-sorts every decision | O(log n) |
| completion (`CallFinished`) | O(1) | O(1) | O(log n) |
| score update (`TrajectoryChanged`) | — | — | O(log n) |
| cancel (`TrajectoryRemoved`) | O(n) recount | O(n) sweep | O(log n) |

Measured per full cycle (`go test -bench BenchmarkPolicyCycle ./scheduler`):
see `benchmark_results.md` §5.

## 8. What is not implemented

- **Deadline urgency.** A deadline term such as `max(0, R − (D − now))` grows
  at a rate that differs between trajectories, which breaks the
  time-invariant key in §4. Supporting it correctly needs a separate
  deadline-ordered structure (an EDF class consulted before the key heap,
  like the MaxWait heap). It is left out rather than approximated.
- **Preemption.** Calls are atomic at the backend boundary, so a running call
  is never interrupted. PriorityGate's token-level preemption has no
  equivalent here.
