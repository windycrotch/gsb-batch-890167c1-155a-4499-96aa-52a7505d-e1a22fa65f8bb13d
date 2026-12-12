# Channel Lifecycle Manager

`pkg/lifecycle` converges the full life of a broadcast channel — from
`Start` to complete reclamation — onto a single terminal state. It is a
standard-library-only Go module (see `go.mod`), so the acceptance samples
run with no third-party dependencies and no network.

## Guarantees

| # | Invariant | How it is enforced |
|---|-----------|--------------------|
| 1 | At most one active session per channel at any instant | The channel slot is reserved under the manager lock before any external call; a second `Start` fails with `ErrChannelConflict` and never touches the first session. |
| 2 | No half-built, reusable session after a failed start | Authentication → business registration → orchestrator announcement run in order; any failure compensates every completed step (retract, end stream) and deletes the placeholder, leaving `Get` at `ErrChannelNotFound`. |
| 3 | One reaping path for all three triggers | Stream interruption, heartbeat-failure self-reap and external stop all call the same `Manager.Stop`. `Session.beginReaping` is a one-shot CAS, so exactly one caller performs teardown. |
| 4 | No heartbeat or metadata after teardown | `Stop` waits for the heartbeat goroutine to close `loopDone` *before* issuing retract/end; the loop re-checks `stopC` before every external call and cancels in-flight call contexts as soon as teardown starts. |
| 5 | Repeated stops are idempotent | `Stop` on an unknown or already-reaped channel returns `nil`; concurrent stop callers block on `doneC` and all return `nil`. |
| 6 | Whole-service shutdown within 5 s, no leaked loops | `Shutdown` fans out concurrent `Stop` calls bounded by `ShutdownTimeout` (default 5 s), then waits on a `WaitGroup` covering every heartbeat goroutine. Starts after shutdown begins fail with `ErrShuttingDown`. |

### Session state machine

```
                ┌──────────┐  auth/register/announce ok   ┌────────┐
 Start ───────▶ │ starting │ ───────────────────────────▶ │ active │
                └────┬─────┘                               └───┬────┘
                     │ any step fails                         │ stop / interrupt /
                     ▼                                         │ heartbeat failures / shutdown
                ┌──────────┐  compensation + slot delete      ▼
                │ reaping  │ ◀─────────────────────────── ┌──────────┐
                └────┬─────┘                                │ reaping  │
                     │                                      └────┬─────┘
                     ▼                                           ▼
                (never published)                           ┌──────────┐
                                                            │ reaped   │ → Get = ErrChannelNotFound
                                                            └──────────┘
```

## Layout

```
pkg/lifecycle/
├── go.mod                 # standalone module, stdlib only
├── types.go               # interfaces (Authenticator/BusinessService/Orchestrator), Config, sentinel errors
├── session.go             # per-channel session state machine and its three signals
├── manager.go             # Start / Stop / Shutdown / heartbeat loop
├── mocks/mocks.go         # in-memory doubles with locked fault injection
├── manager_test.go        # normal path, conflicts, rollback, shutdown (incl. 100-channel case)
├── heartbeat_test.go      # heartbeat-failure reaping, trigger convergence, goroutine/memory/latency budgets
└── cmd/lifecycle-demo/    # runnable four-path acceptance sample
```

### Session signals

Each session owns three channels, each closed exactly once:

- `stopC` — teardown has begun; every blocking point selects on it.
- `loopDone` — the heartbeat goroutine has exited (pre-closed for placeholder
  sessions that never own a loop).
- `doneC` — full teardown completed and the session left the map.

This split is what lets a heartbeat-failure self-reap call `Stop` from within
the loop without waiting on itself, while external `Stop` callers still get a
hard "loop fully stopped" guarantee.

## Running the acceptance samples

```bash
cd pkg/lifecycle

# Full test suite, race detector, repeatable:
go test -race -count=1 ./...

# Runnable walkthrough of all four acceptance paths (exits non-zero on failure):
go run ./cmd/lifecycle-demo

# One path at a time:
go run ./cmd/lifecycle-demo -scenario normal
go run ./cmd/lifecycle-demo -scenario conflict
go run ./cmd/lifecycle-demo -scenario rollback
go run ./cmd/lifecycle-demo -scenario shutdown
```

### Coverage of the four required paths

| Required path | Tests | Demo scenario |
|---|---|---|
| Normal start → reclaim | `TestNormalStartAndStopConvergesToNotFound`, `TestNoHeartbeatOrMetadataAfterReap`, `TestStopIsIdempotent`, `TestStartStopInterleaveFinalStateMatchesLastOp` | `normal` |
| Concurrent conflict | `TestConcurrentStartSingleWinner` (50 contenders, exactly 1 winner) | `conflict` |
| Failure rollback | `TestRollbackOnAuthenticationFailure`, `TestRollbackOnRegisterFailure`, `TestRollbackOnAnnounceFailureCompensatesRegistration` | `rollback` |
| Whole-service shutdown | `TestShutdownReapsAllWithinDeadline` (100 channels), `TestShutdownDuringInFlightStart` | `shutdown` |

Heartbeat-specific convergence is covered by
`TestHeartbeatFailureTriggersSameReapPath` and
`TestAllStopTriggersConverge` (all three triggers produce identical terminal
state).

## Performance budgets

Measured by `TestStartLatencyP95UnderBudget` and
`TestNoGoroutineLeakAfterMassReap` (in-memory doubles; the latency test
guards locking/channel overhead rather than network time):

| Budget | Requirement | Observed locally |
|---|---|---|
| Start-to-queryable P95 | ≤ 200 ms | ~0.5 ms |
| Heap growth after 100 channels reaped | ≤ 32 MB | ~0.2–0.3 MB |
| Goroutine drift after reaping | within ±10 of baseline | 0 |
| Shutdown of 100 channels | < 5 s | < 1 ms of teardown work |

## Adapting the existing `pkg/control`

The legacy `Control` in `pkg/control` keeps streams in an unlocked map with
per-channel signalling channels and holds no shutdown deadline. Adopting this
manager means:

1. implementing `lifecycle.Authenticator`, `lifecycle.BusinessService` and
   `lifecycle.Orchestrator` over the existing `service.Service` and
   `orchestrator.Orchestrator` interfaces;
2. replacing `Control.StartStream` / `StopStream` / `Shutdown` with
   `Manager.Start` / `Stop` / `Shutdown`, keeping the WebRTC ingest goroutine
   as a side activity that reports interruption via `Stop(..., "stream-interrupted")`;
3. deleting `metadataCollectors` and the ad-hoc `stopHeartbeat` channels,
   whose roles are subsumed by the session signals.

The package is deliberately kept in its own module so it can be evaluated and
versioned independently of the pion/WebRTC dependencies in the parent module.
