# Agentware: trajectory-aware scheduling for LLM agents

An LLM agent does not make one request. It makes a **chain** of them,
`LLM → tool → LLM → tool → … → LLM`, and each call waits for the previous
result. Request-level schedulers (FIFO, per-request priority) treat every
call independently. A task that is one call away from finishing waits behind
dozens of unrelated calls, and all tasks end up finishing at about the same
late time.

**Trajectory-Aware Scheduling (TAS)** makes the whole agent task, the
*trajectory*, the unit of scheduling. It ranks runnable trajectories by
estimated remaining work, priority, and how long they have already waited.

This repository contains, in Go:

- an **engine**: trajectory lifecycle manager plus a goroutine worker pool,
  with cancellation, graceful shutdown and bounded queues;
- **three interchangeable policies**: FIFO, a port of my earlier PriorityGate
  scheduler ([design notes](docs/design.md)), and TAS;
- a **deterministic mock LLM/tool backend** (no GPU, model or API key needed);
- a **benchmark harness** that runs all three policies on identical seeded
  workloads and reports p50/p99 latency, throughput, utilization and overhead.

## How TAS decides

```
score = R / w  −  α · (time this trajectory has waited so far)        lower runs first
```

| Term | Meaning |
|---|---|
| `R` | estimated remaining work (ms): queued calls + expected future calls × moving-average call time |
| `w` | priority weight of the task's tenant |
| `α` | aging rate (1.0, chosen on held-out tuning seeds) |
| wait | the trajectory's **accumulated** queue wait across all its calls |

- `R / w` is Smith's rule (weighted shortest remaining work).
- Aging bounds starvation, and a hard `MaxWait` cap is the safety net.
- `α · now` is common to every trajectory, so the ranking reduces to a
  **time-invariant key**. A binary heap stays exactly ordered without any
  periodic re-sorting, at O(log n) per decision (~0.7 µs measured, flat from
  10 to 10,000 trajectories).
- One decision dispatches one call. A trajectory runs at most `MaxInFlight`
  calls at once (default 1), always in submission order.

Full derivation, starvation bound and complexity table:
[docs/scheduling_algorithm.md](docs/scheduling_algorithm.md).

## Results

11 scenarios × 5 repetitions, 8 workers, identical workloads for every policy
(same seeds, same per-call latencies, same failures).

| | vs FIFO | vs PriorityGate port |
|---|---|---|
| Mean task latency | **15–33% lower** in 9 of 11 scenarios, every repetition | 14% lower under sustained / bursty load; 1–5% **higher** in pure bursts |
| p50 latency | **16–39% lower** in the same 9 scenarios | mixed |
| p99 latency | 2–7% **higher** in pure bursts; on par under sustained load; 22% lower with bursty waves | 31–35% lower under sustained / bursty load |
| Throughput | 1–6% **lower** in pure bursts; equal under sustained load | same pattern |
| Fairness | p99 slowdown similar to FIFO | batch tenant's p99 slowdown 1.4–2.2× **better** than PriorityGate |

Two representative scenarios (means of 5 runs, ms):

| Scenario | Metric | FIFO | PriorityGate | TAS |
|---|---|---|---|---|
| 100 tasks at once | p50 / p99 / mean | 2967 / 3594 / 2747 | 1979 / 3604 / 2099 | 2216 / 3692 / 2161 |
| | throughput (tasks/s) | 27.6 | 27.5 | 26.8 |
| Sustained, 85% load | p50 / p99 / mean | 492 / 1142 / 525 | 370 / 1831 / 518 | 398 / 1099 / 431 |
| | throughput (tasks/s) | 25.4 | 25.3 | 25.3 |

Every table, the tuning study and the full-scale check:
[docs/benchmark_results.md](docs/benchmark_results.md). Raw data is in
[`results/`](results/).

## Screenshots

Real output from this repository. The commands are shown at the top of each window.

**All tests pass under the race detector (65 tests):**

![go test -race output](docs/images/tests.png)

**Comparison tables (5 repetitions per scenario):**

![FIFO vs PriorityGate vs TAS results table](docs/images/results-table.png)

**A quick benchmark run (50 tasks, 2 repetitions):**

![benchmark CLI output](docs/images/benchmark-run.png)

**Cost of one scheduling decision.** In this run TAS took 0.42–1.12 µs from 10 to
10,000 runnable trajectories (O(log n)), while the PriorityGate port grew
linearly from 0.64 µs to 439 µs:

![policy micro-benchmark output](docs/images/policy-cost.png)

## ⚠️ Limitations: read before quoting any number

These results come from a **simulation**. They show how the policies order
work, not how a production LLM serving stack behaves.

1. **The backend is a mock.** LLM and tool calls are uniform random sleeps
   (LLM 100–500 ms, tool 20–200 ms) with a 2% failure rate. Real LLM latency
   depends on output length, batching and GPU contention, and it is
   correlated within a task. None of that is modelled. No real model was used.
2. **TAS is not better everywhere.**
   - In pure bursts it loses 1–6% throughput and 2–7% p99 vs FIFO. It finishes
     short tasks first, so the end of a burst is a few long sequential chains
     that cannot keep all workers busy.
   - Against strict priority (PriorityGate) it serves the critical tenant 2–5×
     slower in bursts. It trades that for fairness.
3. **No signal, no gain.** With no length hints and no history (a cold burst),
   TAS cannot tell short tasks from long ones and performs like FIFO. Its gains
   depend on the agent providing a rough call-count estimate or on learned
   history.
4. **Runs were time-scaled.** The suites run at 1/10 of the latencies above to
   finish in minutes. Two scenarios were repeated at full scale:
   - The TAS-vs-FIFO ratios agreed within 1–2 points.
   - Sustained-load p99 is noisy at either scale.
   - Absolute milliseconds from the scaled runs are a few percent inflated by
     fixed per-call costs and should not be multiplied by 10.
5. **One machine, one OS.** Windows 11, 12 logical CPUs, Go 1.26. Go's clock on
   this machine has ~0.5 ms resolution, so scheduler overhead was timed with
   the Windows performance counter. In-run overhead figures are upper bounds.
6. **Narrow workload family.** Task lengths are 5–20 calls (uniform,
   short-heavy, long-heavy). Heavy-tailed lengths, real agent traces and
   multi-GPU backends were not tested.
7. **The PriorityGate baseline is a port of its ranking policy only.** It was
   checked against the original Python on 200 golden cases. PriorityGate's
   token-level preemption, migration and KV eviction cannot apply to opaque
   calls and are not ported. Budgets are off.
8. **Not implemented:** deadline-aware urgency (it would break the
   time-invariant heap key; see the algorithm doc) and preemption of running
   calls.
9. **Tuning scope.** The aging mode and rate were chosen on two tuning
   scenarios with seeds disjoint from the evaluation seeds. They were not
   re-optimised per scenario.

## Quick start

Requires Go 1.22+.

```bash
go test ./...                                    # unit, integration and concurrency tests
go test -race ./...                              # race detector (cgo + a C compiler on Windows)
go test -run XXX -bench BenchmarkPolicyCycle ./scheduler   # per-decision cost

go run ./cmd/benchmark -suite quick -reps 2      # ~20 s smoke run
go run ./cmd/benchmark -suite tune  -reps 3      # aging sweep on tuning seeds (~8 min)
go run ./cmd/benchmark -suite main  -reps 5      # full comparison (~15 min)
go run ./cmd/benchmark -suite main -scale 1.0 -reps 3 \
    -scenarios burst-100,sustained-rho0.85 -out results/fullscale   # full-scale check (~25 min)
```

Output goes to `results/<suite>.{json,csv,md}`. Useful flags: `-workers`,
`-scale`, `-seed`, `-alpha`, `-traj-aging`, `-maxwait`, `-scenarios`, `-out`.

### Using the engine

```go
policy := scheduler.NewTrajectoryPolicy(scheduler.DefaultTASConfig(), time.Now())
eng := executor.New(executor.Config{Workers: 8}, policy, myBackend) // myBackend implements executor.Backend
eng.Start(ctx)
defer eng.Shutdown(context.Background())

id, _ := eng.CreateTrajectory(agent.TrajectorySpec{Tenant: "support", BasePriority: 4, EstimatedTotalCalls: 6})
ch, _ := eng.Submit(id, agent.CallSpec{Type: agent.LLM, Payload: prompt})
res := <-ch // decide the next call from res.Output, Submit it, and so on
eng.Complete(id) // an empty queue never ends a task; only Complete does
```

## Project layout

```
agent/        Call, Trajectory, lifecycle state machine, remaining-work estimator
scheduler/    Policy interface; FIFO, PriorityGate port, TAS (two heaps)
  testdata/   golden cases generated from the original PriorityGate scheduler.py
executor/     Engine (trajectory manager + worker pool), Backend, MockBackend
benchmark/    workload generator, simulated agents, metrics, reports, suites
cmd/benchmark CLI
cmd/trace     per-call timeline of one small burst, as JSON
docs/         design notes, architecture, algorithm, benchmark results
results/      raw benchmark output (JSON, CSV, Markdown)
```

## Documentation

- [docs/design.md](docs/design.md): what existed before, and the decisions taken
- [docs/architecture.md](docs/architecture.md): components, sequence and state diagrams, concurrency model
- [docs/scheduling_algorithm.md](docs/scheduling_algorithm.md): formula, parameters, starvation bound, complexity
- [docs/benchmark_results.md](docs/benchmark_results.md): methodology, all results, tuning, findings, limitations
