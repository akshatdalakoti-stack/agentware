# Benchmark results: FIFO vs PriorityGate vs Trajectory-Aware Scheduling

All numbers below were measured by `go run ./cmd/benchmark` on one machine
(AMD Ryzen 7 7445HS, 12 logical CPUs, Windows 11, Go 1.26.4). Raw data:
`results/main.json` (every run), `results/main.csv`, and full per-scenario
tables in `results/main.md`. Tuning data: `results/tune.json` and
`results/tune-v1-call-aging/`. Nothing here is projected or estimated.

## 1. Summary

**Against FIFO, TAS lowers mean task latency by 15–33% under load**: in 9 of
the 11 scenarios, and in every one of the 5 repetitions of each of those 9.
p50 falls by 16–39%. The two exceptions:

- `burst-10`: 10 tasks on 8 workers barely queue, so order hardly matters
  (−1%).
- `hints-none-100`: with no length hints and no completed tasks to learn
  from, TAS has no remaining-work signal and behaves like a fair FIFO (+1%).

**The price is tail latency and throughput in pure bursts.** p99 is 2–7%
worse than FIFO in most burst scenarios (+10% in `burst-10`, where p99 is the
maximum of 10 tasks). Throughput is 1–6% lower (9% in `burst-10`). TAS finishes
short tasks first, so the end of a burst is a handful of long sequential
chains that cannot fill all 8 workers (§6.2). Under sustained load p99 and
throughput match FIFO, and with bursty arrivals TAS beats FIFO's p99 by 22%.

**Against the PriorityGate port the result is mixed, and the trade-off is
fairness.**

- **TAS wins** under sustained load (mean −14%, p99 −31%) and bursty waves
  (mean −14%, p99 −35%). It is slightly better in short-heavy, exact-hint and
  fan-out bursts (mean −2% to −7%).
- **PriorityGate wins** pure bursts with uniform or long-heavy lengths by 1–5%
  on mean, and it wins clearly when TAS has no length information (TAS +28%).
- **PriorityGate's strict tiers serve the critical tenant faster** than TAS
  does: support p50 is 2–5.5× lower in bursts, and 1.2× lower under sustained
  load. They pay for it with the batch tenant and the tail: p99 slowdown is
  1.4–2.2× TAS's in every loaded scenario, and p99 latency is much worse once
  load arrives over time.

So the claim this data supports is: *trajectory-aware scheduling clearly
improves average agent-task latency over request-level FIFO at equal
throughput under sustained load, and costs a few percent of tail latency and
throughput in pure bursts. Against a strict-priority scheduler it trades
critical-tenant speed for much better fairness and tail behaviour.* Calling
TAS strictly "better" would not be supported.

## 2. Methodology

**Workload.** Each trajectory plans 5–20 calls, alternating LLM and tool and
ending with an LLM call. In `fanout-100` a tool step can be 2–3 parallel tool
calls. Tenants follow PriorityGate's departments: support 20% (critical,
weight 4), legal 10% (high, 2), engineering 30% (normal, 2), analytics 40%
(batch, 1). The length hint given to the engine is the true planned count
times lognormal noise (σ = 0.5), unless the scenario says exact or none. A
failed call is retried once; a second failure makes the agent call `Fail`.
The failure probability is 2% per call.

**Identical work for every policy.** The mock backend derives each call's
latency and failure from a hash of (seed, trajectory ID, call index,
attempt), never from execution order. Within a repetition, FIFO, PriorityGate
and TAS execute the same trajectories with the same arrival times, the same
per-call latencies and the same failures. The failed-task count is identical
across the three policies in every scenario and repetition, which confirms
this. The only difference is the order in which calls are dispatched.

**Agents.** One goroutine per trajectory sleeps until its arrival offset,
creates the trajectory, and submits one step at a time. It waits for the
results before submitting the next step, so no policy learns of a call before
the agent would have produced it. Every policy gets the same engine, 8
workers and the same backend.

**Time scale.** Latencies are multiplied by 0.1 (LLM 10–50 ms, tool 2–20 ms)
so the suite finishes in 15 minutes. Every time constant of the policies is
scaled by the same factor: TAS `MaxWait`, PriorityGate's 30 s aging step, and
the estimator's cold-start constant. Each policy keeps the same behaviour
relative to the work, so ratios between policies should not depend on the
scale. §3.3 checks this at scale 1.0: the ratios agree, absolute values do not
scale exactly.

**Repetitions, seeds, order.** 5 repetitions per scenario with seeds
1000–1004, the same seeds for every policy. Tables show the mean over
repetitions, and `[min – max]` where given. "Paired" ratios compare TAS and a
baseline within the same repetition (same seed), then average the ratios.
"(k/5)" counts repetitions in which TAS was better. Policy order is rotated per
repetition so slow machine drift does not always fall on the same policy. One
discarded warm-up run per policy precedes the suite. TAS's aging mode and
rate were chosen on seeds 9000–9002 (§4), never on evaluation seeds.

**Metrics.**
- *Task latency* = completion − creation of a completed trajectory, measured
  by the agent. Failed tasks are excluded from latency and counted separately.
- *Percentiles*: nearest rank, `rank = ⌈p/100 · n⌉`, always an observed value.
  With 10 tasks, p99 is the maximum.
- *Slowdown* = latency ÷ critical path, the latency the trajectory would have
  with unlimited workers and no queueing. 1.0 = no waiting at all.
- *Throughput* = completed trajectories ÷ makespan (run start to last
  trajectory end). *Call throughput* counts every executed call.
- *Worker utilization* = total backend time ÷ (workers × makespan).
- *Scheduler overhead* = time inside policy methods ÷ number of dispatches.
  It is timed with the Windows performance counter, because Go's clock on this
  machine advances in ~0.5 ms steps. See §5 for how to read it.

**Clock resolution.** Latencies and waits come from `time.Now()`, which has
~0.5 ms resolution on this machine. That is at most ~0.16% of any reported
mean or p50, and it affects all policies equally.

## 3. Results

### 3.1 All scenarios at a glance

Means over 5 repetitions. Ratio columns are paired TAS ÷ baseline (below 1 is
better for latency, above 1 for throughput), with the number of repetitions
where TAS was better.

| Scenario | Mean latency ms: FIFO / PG / TAS | p99 ms: FIFO / PG / TAS | TAS/FIFO mean | TAS/PG mean | TAS/FIFO p99 | TAS/PG p99 | TAS/FIFO tasks/s |
|---|---|---|---|---|---|---|---|
| burst-10 | 320 / 320 / 316 | 486 / 505 / 538 | 0.99 (5/5) | 0.99 (4/5) | 1.10 (0/5) | 1.06 (1/5) | 0.91 (0/5) |
| burst-50 | 1372 / 1104 / 1117 | 1825 / 1867 / 1946 | 0.81 (5/5) | 1.01 (1/5) | 1.07 (0/5) | 1.04 (0/5) | 0.94 (0/5) |
| burst-100 | 2747 / 2099 / 2161 | 3594 / 3604 / 3692 | 0.79 (5/5) | 1.03 (0/5) | 1.03 (0/5) | 1.02 (0/5) | 0.97 (0/5) |
| burst-500 | 13370 / 10503 / 11035 | 17558 / 17524 / 17549 | 0.83 (5/5) | 1.05 (0/5) | 1.00 (2/5) | 1.00 (2/5) | 0.99 (0/5) |
| sustained-rho0.85 | 525 / 518 / 431 | 1142 / 1831 / 1099 | 0.85 (5/5) | 0.86 (5/5) | 1.00 (3/5) | 0.69 (4/5) | 1.00 (2/5) |
| bursty-waves | 3618 / 2819 / 2431 | 5826 / 7016 / 4572 | 0.67 (5/5) | 0.86 (5/5) | 0.78 (5/5) | 0.65 (5/5) | 0.98 (0/5) |
| short-heavy-100 | 1763 / 1451 / 1424 | 2489 / 2556 / 2581 | 0.81 (5/5) | 0.98 (4/5) | 1.04 (0/5) | 1.01 (2/5) | 0.96 (0/5) |
| long-heavy-100 | 3527 / 2625 / 2750 | 4302 / 4304 / 4395 | 0.78 (5/5) | 1.05 (1/5) | 1.02 (0/5) | 1.02 (0/5) | 0.98 (0/5) |
| hints-exact-100 | 2672 / 2088 / 2018 | 3546 / 3555 / 3651 | 0.76 (5/5) | 0.97 (4/5) | 1.03 (0/5) | 1.03 (0/5) | 0.97 (0/5) |
| hints-none-100 | 2666 / 2088 / 2681 | 3538 / 3554 / 3546 | 1.01 (2/5) | 1.28 (0/5) | 1.00 (2/5) | 1.00 (4/5) | 0.99 (1/5) |
| fanout-100 | 2921 / 2252 / 2100 | 3864 / 3860 / 3958 | 0.72 (5/5) | 0.93 (4/5) | 1.02 (0/5) | 1.03 (1/5) | 0.97 (0/5) |

| Scenario | p50 ms: FIFO / PG / TAS | TAS/FIFO p50 | TAS/PG p50 | p99 slowdown: FIFO / PG / TAS | support p50: FIFO / PG / TAS | analytics p50: FIFO / PG / TAS |
|---|---|---|---|---|---|---|
| burst-10 | 296 / 291 / 281 | 0.94 (4/5) | 0.96 (4/5) | 1.4 / 1.4 / 1.3 | 306 / 285 / 278 | 320 / 335 / 324 |
| burst-50 | 1489 / 1083 / 1129 | 0.76 (5/5) | 1.05 (1/5) | 7.7 / 14.5 / 9.9 | 1548 / 450 / 1132 | 1513 / 1662 / 1358 |
| burst-100 | 2967 / 1979 / 2216 | 0.75 (5/5) | 1.12 (0/5) | 16.6 / 29.5 / 16.1 | 3091 / 714 / 2195 | 3014 / 3319 / 2560 |
| burst-500 | 14238 / 11199 / 11694 | 0.82 (5/5) | 1.04 (0/5) | 82.1 / 137.4 / 82.5 | 14282 / 2849 / 10695 | 14182 / 16227 / 12748 |
| sustained-rho0.85 | 492 / 370 / 398 | 0.84 (5/5) | 1.06 (3/5) | 3.2 / 6.4 / 3.6 | 511 / 316 / 375 | 488 / 731 / 441 |
| bursty-waves | 3907 / 2346 / 2387 | 0.61 (5/5) | 1.03 (1/5) | 23.9 / 42.9 / 28.0 | 3918 / 385 / 2121 | 4027 / 5144 / 2589 |
| short-heavy-100 | 1734 / 1474 / 1334 | 0.77 (5/5) | 0.91 (5/5) | 16.7 / 21.7 / 15.1 | 1753 / 372 / 1205 | 1716 / 2194 / 1524 |
| long-heavy-100 | 3881 / 2687 / 2980 | 0.77 (5/5) | 1.12 (2/5) | 15.7 / 29.8 / 21.6 | 3820 / 770 / 2695 | 3879 / 4150 / 3334 |
| hints-exact-100 | 2860 / 2025 / 2071 | 0.72 (5/5) | 1.02 (3/5) | 15.8 / 25.3 / 11.5 | 2981 / 605 / 1954 | 2850 / 3262 / 2491 |
| hints-none-100 | 2846 / 2022 / 2868 | 1.01 (2/5) | 1.42 (0/5) | 15.7 / 25.1 / 14.0 | 2948 / 602 / 2899 | 2849 / 3264 / 2893 |
| fanout-100 | 3107 / 2189 / 2108 | 0.68 (5/5) | 0.97 (4/5) | 16.9 / 29.4 / 20.3 | 2990 / 656 / 1242 | 3051 / 3529 / 2783 |

### 3.2 The requested comparison table, two representative scenarios

**burst-100**: 100 trajectories arrive at once.

| Metric | FIFO | PriorityGate | Trajectory Scheduler |
|---|---|---|---|
| Task latency p50 (ms) | 2967 [2763 – 3164] | 1979 [1894 – 2115] | 2216 [2016 – 2347] |
| Task latency p99 (ms) | 3594 [3437 – 3716] | 3604 [3471 – 3724] | 3692 [3571 – 3890] |
| Average latency (ms) | 2747 [2612 – 2851] | 2099 [2018 – 2213] | 2161 [2051 – 2262] |
| p99 slowdown | 16.6 | 29.5 | 16.1 |
| Throughput (tasks/s) | 27.55 | 27.49 | 26.82 |
| Call throughput (calls/s) | 356.9 | 356.1 | 347.5 |
| Worker utilization | 0.987 | 0.981 | 0.957 |
| Max single call wait (ms) | 362 | 2226 | 2793 |
| Scheduler overhead, in run (ns/dispatch) | 2150 | 9488 | 5665 |
| Scheduler overhead (% of worker time) | 0.010% | 0.042% | 0.025% |

**sustained-rho0.85**: 300 trajectories, Poisson arrivals at 85% offered load.

| Metric | FIFO | PriorityGate | Trajectory Scheduler |
|---|---|---|---|
| Task latency p50 (ms) | 492 [332 – 745] | 370 [318 – 432] | 398 [307 – 540] |
| Task latency p99 (ms) | 1142 [719 – 1783] | 1831 [861 – 3354] | 1099 [804 – 1503] |
| Average latency (ms) | 525 [343 – 797] | 518 [340 – 792] | 431 [326 – 588] |
| p99 slowdown | 3.24 | 6.39 | 3.61 |
| Throughput (tasks/s) | 25.37 | 25.33 | 25.28 |
| Call throughput (calls/s) | 323.7 | 323.2 | 322.6 |
| Worker utilization | 0.896 | 0.896 | 0.894 |
| Max single call wait (ms) | 63 | 466 | 1008 |
| Scheduler overhead, in run (ns/dispatch) | 2794 | 5797 | 6221 |
| Scheduler overhead (% of worker time) | 0.011% | 0.023% | 0.025% |

The sustained-load ranges are wide because each seed produces a different
arrival sequence. The paired ratios in §3.1 remove that variance: TAS's mean
was lower than FIFO's and PriorityGate's in 5 of 5 repetitions.

### 3.3 Full-scale check (time scale 1.0)

To test whether the 0.1 time scale distorts the comparison, `burst-100` and
`sustained-rho0.85` were re-run at the configured latencies (LLM 100–500 ms,
tool 20–200 ms) with 3 repetitions on seeds 1000–1002. Those are the same
seeds as repetitions 0–2 of the main suite, so each full-scale run has an
identical scaled twin. Command:
`go run ./cmd/benchmark -suite main -scale 1.0 -reps 3 -scenarios burst-100,sustained-rho0.85 -out results/fullscale`
(24 minutes; raw data in `results/fullscale/`).

Paired ratios, mean [min – max] over the 3 repetitions:

| Scenario | Metric | TAS/FIFO at 1.0 | TAS/FIFO at 0.1 | TAS/PG at 1.0 | TAS/PG at 0.1 |
|---|---|---|---|---|---|
| burst-100 | Mean latency | 0.794 [0.79 – 0.81] | 0.787 [0.78 – 0.80] | 1.033 [1.02 – 1.04] | 1.037 [1.02 – 1.05] |
| burst-100 | p50 latency | 0.761 [0.75 – 0.77] | 0.759 [0.74 – 0.77] | 1.131 [1.10 – 1.16] | 1.139 [1.10 – 1.17] |
| burst-100 | p99 latency | 1.036 [1.02 – 1.06] | 1.029 [1.01 – 1.06] | 1.029 [1.01 – 1.06] | 1.031 [1.02 – 1.06] |
| burst-100 | Throughput | 0.967 [0.95 – 0.98] | 0.971 [0.95 – 0.99] | 0.971 [0.96 – 0.99] | 0.969 [0.95 – 0.98] |
| burst-100 | Worker utilization | 0.966 [0.95 – 0.98] | 0.966 [0.95 – 0.98] | 0.971 [0.96 – 0.99] | 0.970 [0.95 – 0.99] |
| sustained-rho0.85 | Mean latency | 0.870 [0.77 – 0.95] | 0.853 [0.74 – 0.95] | 0.877 [0.78 – 0.97] | 0.847 [0.74 – 0.96] |
| sustained-rho0.85 | p50 latency | 0.845 [0.73 – 0.93] | 0.852 [0.72 – 0.93] | 0.998 [0.95 – 1.07] | 1.069 [0.97 – 1.25] |
| sustained-rho0.85 | p99 latency | 1.032 [0.97 – 1.07] | 0.937 [0.84 – 1.03] | 0.719 [0.57 – 0.83] | 0.607 [0.45 – 0.80] |
| sustained-rho0.85 | Throughput | 0.999 [1.00 – 1.00] | 1.000 [1.00 – 1.00] | 1.001 [1.00 – 1.00] | 1.001 [1.00 – 1.00] |
| sustained-rho0.85 | Worker utilization | 0.999 [1.00 – 1.00] | 1.001 [1.00 – 1.00] | 1.001 [1.00 – 1.00] | 0.998 [1.00 – 1.00] |

**Result.**
- **burst-100:** every ratio agrees within about one percentage point
  between the two scales.
- **Sustained load:** against FIFO, the mean, p50, throughput and
  utilization ratios agree within two points. Against PriorityGate, mean
  and p50 differ by 3 and 7 points (TAS/PG p50 0.998 at full scale vs 1.069).
  The p50 comparison with PriorityGate under sustained load is therefore
  "roughly equal", not a measurable win or loss.
- **The exception is sustained p99.** At full scale TAS/FIFO p99 is 1.03;
  at 0.1 scale on the same seeds it is 0.94. TAS/PriorityGate p99 is 0.72 vs
  0.61. With about 300 tasks, p99 is the third-worst task, and the per-repetition
  spread (0.84–1.07 vs FIFO) is as wide as the difference. The supported
  statement is therefore "sustained p99 is at parity with FIFO within noise and
  clearly better than PriorityGate", not a precise percentage.
- Failed-task counts are identical at both scales, as expected from the
  deterministic backend.

Absolute numbers do not scale exactly by 10:

| Scenario | Policy | Mean latency at 1.0 (ms) | at 0.1 (ms) | ratio | Utilization at 1.0 | at 0.1 |
|---|---|---|---|---|---|---|
| burst-100 | fifo | 27199 | 2793 | ×9.74 | 0.985 | 0.983 |
| burst-100 | prioritygate | 20905 | 2120 | ×9.86 | 0.980 | 0.979 |
| burst-100 | tas | 21597 | 2197 | ×9.83 | 0.952 | 0.949 |
| sustained-rho0.85 | fifo | 4564 | 525 | ×8.69 | 0.877 | 0.886 |
| sustained-rho0.85 | prioritygate | 4523 | 527 | ×8.57 | 0.875 | 0.889 |
| sustained-rho0.85 | tas | 3874 | 431 | ×8.99 | 0.876 | 0.887 |

Burst latencies scale by ×9.7–9.9. Sustained latencies scale by only ×8.6–9.0.
This is the fixed-cost effect predicted in §7. Timer overshoot and engine
bookkeeping add a roughly constant amount to each call. That is a larger share
of a 2 ms tool call than of a 20 ms one, so the 0.1-scale runs have slightly
more effective work: utilization is about 1 point higher at 85% offered load,
and queueing magnifies it into ~10% higher absolute latency. All three
policies are affected the same way, which is why the ratios agree.
**Absolute milliseconds from the 0.1-scale tables should not be multiplied by
10; the ratios can be used.**

## 4. Choosing TAS's aging (tuning seeds 9000–9002, 3 repetitions)

Two tuning runs on `burst-100` and `sustained-rho0.85`, seeds disjoint from
the evaluation seeds. All TAS variants use MaxWait = 30 s (unscaled).

**Run 1 (call-level aging only)** showed the problem: under sustained load
every α gave a p99 about 1.8× FIFO's (1572–1734 vs 909 ms). Aging on the
current call's wait resets at every step, so long low-weight tasks never
accumulate credit.

**Run 2** added trajectory-level aging (`tas-traj`: the trajectory's
accumulated wait counts). It brought the sustained p99 down to FIFO's level
at α = 1 and below it at α = 2.

**Selection rule:** the largest mean-latency gain over FIFO whose sustained
p99 stays within FIFO's run-to-run range (613–1183 ms). That gives
`tas-traj(a=1)`: sustained p99 904 ms, mean 344 vs 378 ms; burst mean 2157 vs
2774 ms. α = 2 has a better tail (812 ms) but gives back a third of the burst
gain (mean 2417 ms). The rule trades mean against tail, and a deployment that
cares more about the tail should pick α = 2.

Tuning run 1 (call-level aging only):

| Scenario | Variant | mean ms | p50 ms | p99 ms | long p99 ms | max call wait ms | tasks/s |
|---|---|---|---|---|---|---|---|
| tune-burst-100 | fifo | 2742 | 2974 | 3583 | 3584 | 360 | 27.55 |
| tune-burst-100 | tas(a=0) | 1814 | 1779 | 3688 | 3700 | 2980 | 26.67 |
| tune-burst-100 | tas(a=0.05) | 1840 | 1821 | 3691 | 3700 | 2792 | 26.67 |
| tune-burst-100 | tas(a=0.1) | 1873 | 1866 | 3700 | 3706 | 2568 | 26.63 |
| tune-burst-100 | tas(a=0.25) | 1966 | 1991 | 3674 | 3691 | 1976 | 26.73 |
| tune-burst-100 | tas(a=0.5) | 2127 | 2153 | 3675 | 3684 | 1751 | 26.78 |
| tune-burst-100 | tas(a=1) | 2330 | 2463 | 3675 | 3692 | 1363 | 26.73 |
| tune-burst-100 | tas(a=2) | 2496 | 2653 | 3669 | 3690 | 820 | 26.75 |
| tune-burst-100 | tas(a=0,nocap) | 1814 | 1807 | 3663 | 3687 | 3089 | 26.77 |
| tune-sustained-rho0.85 | fifo | 384 | 348 | 909 | 949 | 64 | 23.19 |
| tune-sustained-rho0.85 | tas(a=0) | 348 | 315 | 1734 | 1780 | 1543 | 23.19 |
| tune-sustained-rho0.85 | tas(a=0.05) | 345 | 315 | 1628 | 1836 | 1115 | 23.16 |
| tune-sustained-rho0.85 | tas(a=0.1) | 348 | 316 | 1605 | 1841 | 1255 | 23.17 |
| tune-sustained-rho0.85 | tas(a=0.25) | 353 | 317 | 1653 | 1760 | 1269 | 23.17 |
| tune-sustained-rho0.85 | tas(a=0.5) | 354 | 316 | 1636 | 1887 | 1000 | 23.18 |
| tune-sustained-rho0.85 | tas(a=1) | 350 | 314 | 1581 | 1694 | 559 | 23.15 |
| tune-sustained-rho0.85 | tas(a=2) | 363 | 322 | 1572 | 1731 | 454 | 23.15 |
| tune-sustained-rho0.85 | tas(a=0,nocap) | 353 | 317 | 1661 | 1813 | 1753 | 23.16 |

Tuning run 2 (both modes):

| Scenario | Variant | mean ms | p50 ms | p99 ms | long p99 ms | max call wait ms | tasks/s |
|---|---|---|---|---|---|---|---|
| tune-burst-100 | fifo | 2774 | 3016 | 3606 | 3607 | 383 | 27.36 |
| tune-burst-100 | tas-call(a=0) | 1819 | 1795 | 3668 | 3676 | 3003 | 26.85 |
| tune-burst-100 | tas-call(a=0.25) | 1965 | 1956 | 3668 | 3697 | 2174 | 26.69 |
| tune-burst-100 | tas-call(a=1) | 2337 | 2465 | 3710 | 3720 | 1350 | 26.53 |
| tune-burst-100 | tas-traj(a=0.1) | 1828 | 1808 | 3692 | 3703 | 2984 | 26.65 |
| tune-burst-100 | tas-traj(a=0.25) | 1840 | 1776 | 3696 | 3707 | 3004 | 26.62 |
| tune-burst-100 | tas-traj(a=0.5) | 1992 | 2027 | 3749 | 3753 | 3002 | 26.29 |
| tune-burst-100 | tas-traj(a=1) | 2157 | 2268 | 3678 | 3686 | 2944 | 26.77 |
| tune-burst-100 | tas-traj(a=2) | 2417 | 2634 | 3730 | 3746 | 2417 | 26.36 |
| tune-sustained-rho0.85 | fifo | 378 | 347 | 883 | 912 | 50 | 23.20 |
| tune-sustained-rho0.85 | tas-call(a=0) | 355 | 318 | 1875 | 2022 | 1565 | 23.16 |
| tune-sustained-rho0.85 | tas-call(a=0.25) | 353 | 317 | 1669 | 2001 | 1052 | 23.14 |
| tune-sustained-rho0.85 | tas-call(a=1) | 352 | 318 | 1678 | 1784 | 553 | 23.16 |
| tune-sustained-rho0.85 | tas-traj(a=0.1) | 351 | 320 | 1545 | 1763 | 1412 | 23.17 |
| tune-sustained-rho0.85 | tas-traj(a=0.25) | 346 | 321 | 1280 | 1488 | 941 | 23.15 |
| tune-sustained-rho0.85 | tas-traj(a=0.5) | 346 | 321 | 1155 | 1252 | 1075 | 23.16 |
| tune-sustained-rho0.85 | tas-traj(a=1) | 344 | 325 | 904 | 1011 | 660 | 23.12 |
| tune-sustained-rho0.85 | tas-traj(a=2) | 351 | 337 | 812 | 840 | 484 | 23.10 |

## 5. Scheduler overhead

**Isolated policy cost.** `go test -run XXX -bench BenchmarkPolicyCycle -benchtime 200000x ./scheduler`
measures one full cycle (`CallReady + Next + CallStarted + CallFinished` and
the trajectory bookkeeping) with n trajectories runnable:

| runnable n | FIFO | PriorityGate port | TAS |
|---|---|---|---|
| 10 | 256 ns | 592 ns | 551 ns |
| 100 | 256 ns | 3,150 ns | 707 ns |
| 1,000 | 292 ns | 27,777 ns | 766 ns |
| 10,000 | 464 ns | 340,448 ns | 700 ns |

TAS is O(log n) and stays under 1 µs. The PriorityGate port is O(n), as
the original is: it re-ranks every queued request on every decision. At
10,000 queued calls that is a third of a millisecond per decision.

**In-run overhead** (§3 tables) is higher than the isolated cost, for three
reasons. Each dispatch includes about four timed policy calls, each with a
pair of performance-counter reads (~231 ns per pair measured, so ~1 µs of pure
measurement). Idle workers re-checking `Next()` and finding nothing are
included. The engine lock is warm. Read it as an upper bound. Even so it is at
most 0.04% of worker time for TAS, against 0.16% for the PriorityGate port in
`burst-500`.

## 6. Findings

### 6.1 Where TAS helps

- **Mean and median task latency vs FIFO, under any real queueing.** With
  lengths spread from 5 to 20 calls, finishing nearly-done tasks first
  removes the lock-step pattern of FIFO, where every task finishes near the
  end. Short tasks gain most: `burst-100` short-task p50 was 1032 ms vs FIFO's
  1636 ms.
- **Bursty arrivals.** `bursty-waves` is TAS's strongest case: mean −33% and
  p99 −22% vs FIFO, and −14% / −35% vs PriorityGate. Each new burst no longer
  pushes the previous burst's nearly-finished tasks to the back.
- **Fairness vs strict priority.** PriorityGate's p99 slowdown is 1.4–2.2×
  TAS's in every loaded scenario. Under PriorityGate the batch tenant's
  (analytics) p50 is worse than under FIFO in all 11 scenarios. Under TAS it is
  better than FIFO in 9 of 11 (not in `burst-10` or `hints-none-100`).
- **Better hints help, but noisy ones are enough.** Mean vs FIFO was 0.76 with
  exact hints and 0.79 with σ = 0.5 lognormal noise (`burst-100`).

### 6.2 Where TAS costs something

- **Throughput and p99 in pure bursts (−1% to −6% and +2% to +7%).** SRPT-style
  ordering leaves the longest chains for last. A sequential trajectory can use
  one worker at a time, so once fewer than 8 long trajectories remain, workers
  go idle. Utilization drops from ~0.99 to ~0.96 in the 100-task bursts. FIFO
  keeps every trajectory progressing, so all 8 workers stay busy until the
  end. It is the classic tension between minimising mean completion time
  (shortest first) and minimising makespan (longest chain first). The effect
  is largest when the burst is small relative to the workers (`burst-10`,
  −9% throughput) and disappears at `burst-500` (−0.6%) or with continuous
  arrivals (sustained: −0.3%).
- **Per-call waits are less uniform.** FIFO bounds every single call's wait
  (~360 ms in `burst-100`). TAS lets a long, low-weight trajectory wait up to
  ~3 s for one call. The 30 s (scaled: 3 s) MaxWait bound fired 0.8 times per
  run in `burst-100`.
- **No signal, no gain.** In `hints-none-100` the trajectories look identical
  to TAS until some complete. In a single burst under round-robin-like
  progress that happens late, so TAS's mean equals FIFO's. A long-running
  service would learn the average length from history. A cold burst with no
  hints is TAS's worst case.

### 6.3 TAS vs the PriorityGate port

PriorityGate's strict tiers act like a coarse ordering: support finishes first,
then legal, then engineering, then analytics. In a single burst that ordering
alone cuts the mean a lot (2099 vs FIFO's 2747 ms in `burst-100`), and TAS's
finer ordering adds little or nothing on top (2161 ms). Where load arrives
over time, strict tiers keep pushing the batch tenant back. Its tail then
dominates (sustained p99 1831 vs TAS 1099 ms) and TAS's remaining-work
ordering wins on both mean and tail. Which one is better depends on whether
the deployment wants hard tenant priority (PriorityGate) or the best overall
task latency with bounded unfairness (TAS).

## 7. Limitations

- **Simulated backend.** Latencies are uniform random sleeps, not real LLM
  inference. Real LLM latency depends on output length and batching, and is
  correlated within a task, none of which is modelled.
- **Full time scale checked on two scenarios only.** `burst-100` and
  `sustained-rho0.85` were repeated at `-scale 1.0` (§3.3): ratios agree,
  except sustained p99, which is noisy at either scale. The other nine
  scenarios were run at 0.1 only. Absolute latencies at 0.1 are inflated by a
  few percent by fixed per-call costs, so they should not be multiplied by 10.
- **One machine, Windows, 0.5 ms clock.** Results on Linux with a
  nanosecond clock may differ slightly in absolute terms.
- **Only uniform-ish lengths (5–20 calls).** Heavy-tailed task lengths, where
  size-based scheduling usually shines most, were not tested.
- **The PriorityGate port is not PriorityGate.** It is the ranking policy
  only, non-preemptive and request-level. The original's token-level
  preemption cannot apply to opaque calls. It was not tuned for this workload
  (budgets off, original constants).
- **Aging chosen on two tuning scenarios.** α = 1 with trajectory aging was
  chosen on `burst-100` and `sustained-rho0.85`. It was not re-optimised per
  scenario, which would be tuning on test data.
- **Hint quality is synthetic.** Real agents' length estimates may be biased,
  not just noisy.

## 8. Reproduce

```
cd agentware
go run ./cmd/benchmark -suite tune -reps 3     # writes results/tune.*  (~8 min)
go run ./cmd/benchmark -suite main -reps 5     # writes results/main.*  (~15 min)
go test -run XXX -bench BenchmarkPolicyCycle -benchtime 200000x ./scheduler
```

Same seeds give the same workloads and backend latencies. Timing noise from
the OS remains, so expect small run-to-run differences in absolute numbers.
