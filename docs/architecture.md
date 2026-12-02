# Architecture

## Packages

| Package | Files | Responsibility |
|---|---|---|
| `agent` | `call.go`, `trajectory.go`, `lifecycle.go`, `estimator.go` | Data model: calls, trajectories, the lifecycle state machine, the remaining-work estimator. Not thread-safe by itself; owned by the engine. |
| `scheduler` | `policy.go`, `fifo.go`, `prioritygate.go`, `trajectory_scheduler.go`, `priority_queue.go` | The three dispatch policies behind one `Policy` interface. Pure, single-threaded decision logic. |
| `executor` | `engine.go`, `backend.go`, `mock_backend.go`, `hrclock*.go` | Trajectory manager and worker pool (`Engine`), the `Backend` interface, the deterministic mock LLM/tool backend. |
| `benchmark` | `workload.go`, `runner.go`, `metrics.go`, `report.go`, `suite.go` | Synthetic agent workloads, simulated agents, metrics, JSON/CSV/Markdown output. |
| `cmd/benchmark` | `main.go` | CLI that runs the suites. |

The brief's `TrajectoryManager` and `CallManager` are not separate types. The
trajectory manager is the lifecycle API of `Engine` (`CreateTrajectory`,
`Submit`, `Complete`, `Fail`, `Cancel`, `UpdateEstimate`, `Snapshot`,
`Forget`). Call management is `Engine.Submit` plus `agent.Call`. They share the
engine's mutex. Splitting them would add a second lock and a lock-ordering
rule without any benefit.

## Component diagram

```mermaid
flowchart LR
    subgraph Agents["agent goroutines (one per task)"]
        A1[agent 1]
        A2[agent 2]
        A3[agent N]
    end

    subgraph Engine["executor.Engine (one mutex)"]
        TM["trajectory manager<br/>map id → Trajectory<br/>lifecycle + per-trajectory call queues"]
        EST["Estimator<br/>EWMA μ_LLM, μ_TOOL, L̄"]
        POL["scheduler.Policy<br/>FIFO | PriorityGate | TAS"]
        COND(("sync.Cond<br/>idle workers"))
    end

    subgraph Pool["worker pool (W goroutines)"]
        W1[worker 1]
        W2[worker 2]
        W3[worker W]
    end

    BE["Backend<br/>(MockBackend or real LLM / tool client)"]

    A1 & A2 & A3 -- "CreateTrajectory / Submit / Complete / Cancel" --> TM
    TM -- "CallReady, CallFinished, ..." --> POL
    TM <--> EST
    W1 & W2 & W3 -- "Next() under lock" --> POL
    W1 & W2 & W3 -- "Execute(ctx, call), lock released" --> BE
    TM -- "Signal" --> COND
    COND -. wakes .-> W1
    W1 & W2 & W3 -- "result on call.Notify (buffered 1)" --> A1 & A2 & A3
```

## Scheduling flow (one call)

```mermaid
sequenceDiagram
    participant Ag as agent
    participant En as Engine (locked)
    participant Po as Policy
    participant Wk as worker
    participant Be as Backend

    Ag->>En: Submit(traj, call)
    En->>En: Trajectory.AddCall, Estimator.Update
    En->>Po: CallReady(traj, call)
    En-->>Wk: cond.Signal()
    Wk->>En: lock
    Wk->>Po: Next(now)
    Po-->>Wk: call (TAS: oldest call of the min-key trajectory)
    Wk->>En: Trajectory.Dispatch, Estimator.Update, Policy.CallStarted
    Wk->>En: unlock
    Wk->>Be: Execute(ctx, call)   (no lock held)
    Be-->>Wk: output / error
    Wk->>En: lock
    Wk->>En: Trajectory.Finish, Estimator.ObserveCall + Update
    Wk->>Po: CallFinished (TAS re-keys the trajectory)
    Wk-->>Ag: CallResult on call.Notify
    Wk->>En: unlock, loop to Next()
    Ag->>Ag: decide the next call from the result
```

## Concurrency model

- **One mutex** guards trajectories, the estimator and the policy. It is held
  only for bookkeeping, which takes microseconds (policy cost: §5 of the
  results). **Backend calls run with the lock released**, so a 500 ms LLM
  call never blocks scheduling, submission or other completions.
- **Pull model.** A free worker asks the policy for the most urgent call, as
  in PriorityGate, so a call never waits behind one busy worker while another
  sits idle. Every policy is work-conserving: if any call is runnable and a
  worker is free, it runs.
- **No busy waiting.** Idle workers sleep in `cond.Wait()`. `Submit` signals
  one waiter per new call. After a dispatch, if more calls are queued, the
  dispatching worker signals one more waiter (baton passing). Spurious wake-ups
  are harmless: the woken worker just re-checks `Next()`.
- **Results** go to a per-call channel with buffer size 1. Exactly one value
  is ever sent, so the sender never blocks, and an agent that stops listening
  (for example after `Fail`) leaks nothing.
- **Cancellation.** Each trajectory has a context derived from the engine's
  base context. `Cancel`/`Fail` drop queued calls (their waiters get
  `ErrCancelled`) and cancel the context, so a running backend call returns
  early; its worker records it as cancelled.
- **Shutdown.** `Shutdown(ctx)` stops admission, drops queued calls
  (`ErrClosed`), waits for running calls, and cancels them if `ctx` expires
  first. Cancelling the context passed to `Start` aborts the same way.
  `TestNoGoroutineLeak` checks the goroutine count returns to its starting
  value.
- **Bounded queues.** `MaxQueuedCalls` (default 100 000) and
  `MaxLiveTrajectories` reject work beyond the limits with `ErrQueueFull` /
  `ErrTooManyTrajectories`, rather than letting memory grow without bound.
  Ended trajectories stay readable through `Snapshot` until `Forget` is called.

## Trajectory lifecycle

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> READY: call added
    READY --> RUNNING: call dispatched
    RUNNING --> READY: call finished, more queued
    RUNNING --> WAITING: call finished, none queued
    WAITING --> READY: agent adds next call
    WAITING --> COMPLETED: Complete()
    CREATED --> COMPLETED: Complete() (no calls needed)
    CREATED --> FAILED
    READY --> FAILED
    RUNNING --> FAILED
    WAITING --> FAILED
    CREATED --> CANCELLED
    READY --> CANCELLED
    RUNNING --> CANCELLED
    WAITING --> CANCELLED
```

`WAITING` is distinct from `COMPLETED`. An empty queue means the agent is
thinking or waiting on something outside the engine. Only an explicit
`Complete()` ends a task, and it is refused while calls are queued or
running.

## Relationship to PriorityGate

PriorityGate (Python) schedules **tokens** of single LLM requests on one GPU
with preemption, migration and KV-slot eviction. Its ranking policy is ported
to Go as `scheduler.PriorityGatePolicy`: tier, budget demotion to best-effort,
aging one tier per 30 s capped at normal, VTC fair share with idle lift, then
arrival. `scheduler/testdata/gen_pg_golden.py` runs PriorityGate's own
`scheduler.py` to produce 200 ordering cases, 100 VTC-lift cases and a budget
trace. `TestPriorityGateMatchesPythonOrdering` and its siblings check the Go
port against them. Preemption, migration and eviction are not ported because
an opaque backend call cannot be paused. Within this engine the port is a
non-preemptive request-level priority scheduler. The VTC and budget charge is
execution milliseconds instead of tokens.

## Replacing the mock backend

Implement `executor.Backend`:

```go
type Backend interface {
    Execute(ctx context.Context, c *agent.Call) (output any, err error)
}
```

`c.Type` says LLM or tool, and `c.Payload` carries whatever the agent passed
in `CallSpec.Payload` (prompt, tool arguments). Return promptly when `ctx` is
cancelled. Nothing else in the engine or the policies depends on the mock.
