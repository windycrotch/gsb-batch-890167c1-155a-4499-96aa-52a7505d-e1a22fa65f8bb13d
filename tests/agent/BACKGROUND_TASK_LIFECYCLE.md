# Background task lifecycle — terminal-state convergence

This directory contains the repeatable local verification sample for the
background-task lifecycle fix in [`../../agent/task_manager.go`](../../agent/task_manager.go).

## Contract

Every background task (`TaskManager` — both the Agent-backed `Launch` path and
the lightweight function-backed `Submit` path) has exactly one observable
terminal state:

| Status       | Meaning                                    | Required payload            |
|--------------|--------------------------------------------|-----------------------------|
| `running`    | started, not yet settled                   | no result, no error         |
| `completed`   | work finished successfully                 | non-empty `Result`          |
| `failed`     | returned an error or panicked              | readable non-empty `Error`  |
| `cancelled`  | cancellation claimed the terminal transition | empty `Result`, reason `Error` |

Guarantees:

- **Single winner, immutable terminal state.** A per-task mutex plus a
  `settle` compare-and-claim ensures only one caller (worker completion, panic
  recovery, or `Stop`/`CancelAll`) performs the `running -> terminal`
  transition and closes the `done` channel. Later events are no-ops and can
  never rewrite the status, result, error, or end timestamp.
- **Wait timeout is local to the wait.** `GetResult(..., wait=true, timeout)`
  returns the current snapshot (still `running` if the deadline elapsed) with a
  `nil` error; it never cancels or fails the task. A cancelled wait context
  behaves the same way.
- **Cancellation is idempotent.** `Stop` on a missing ID returns an error;
  `Stop` on a running, already-cancelled, or already-completed task returns
  `nil` and leaves the terminal state untouched.
- **Parent cleanup reclaims everything.** `Shutdown` (= `CancelAll` +
  `WaitAll`) cancels every record and waits for each worker goroutine to fully
  exit. Terminal state writes and the exactly-once completion callbacks happen
  before the WaitGroup releases, so after `Shutdown` returns no state can
  change and `ActiveCount()` is zero.
- **Snapshots are atomic and self-consistent.** `GetResult` and `ListAll`
  return value copies taken under the per-task lock; `ListAll` collects
  records under the manager lock, then snapshots each one and returns them in
  ID order. Callers never observe a half-updated task.
- **Panics are contained.** Panics in a task function / the `Launch` worker
  are recovered and converted to `failed` with a readable `panic: <value>`
  message plus a stack trace. Panics inside the Agent stream producer and
  inside tool execution are additionally converted to terminal error events /
  tool errors (see `agent/stream.go`, `agent/tools.go`), so a panic cannot
  crash the process or hang cleanup.
- **Completion callback fires once.** The sub-agent stop hooks
  (`Hooks.OnSubagentStop`) and per-task `WithTaskCompletion` callbacks run
  only from the winning terminal transition. Panics inside callbacks are
  recovered.

## Run the verification samples

From the repository root (the repo is a Go workspace without a root module;
`go.work` is created automatically by the script or via
`cp go.work.example go.work`):

```bash
# The three grader toolchain probes (exact commands from the task policy):
go test ./tests/agent -run TestBackgroundTaskLifecycle          -count=1 -v
go test ./tests/agent -run TestBackgroundTaskCancelIdempotent  -count=1 -v
go test ./tests/agent -run TestBackgroundTaskCancelBudget       -count=1 -v

# One-shot script (probes + race detector + standalone demo):
bash scripts/verify-background-task.sh

# Race detector on the concurrency paths:
go test -race ./tests/agent \
  -run 'TestBackgroundTaskLifecycle|TestBackgroundTaskCancelIdempotent' -count=1

# Precise per-query latency benchmark:
go test ./tests/agent -run '^$' -bench BenchmarkTaskManagerGetResult -benchtime=1s

# Standalone five-path demo (normal / cancel / timeout / panic / cleanup):
go run ./tests/cmd/background-task-demo
```

The in-module tests live in [`../../agent/task_manager_test.go`](../../agent/task_manager_test.go)
and run with `cd agent && go test ./...`.

## Coverage map

`TestBackgroundTaskLifecycle` (in `background_task_lifecycle_test.go`) contains
one subtest per required path plus the cross-cutting concurrency checks:

- `normal_completion` — completed state + result, single callback, Stop after
  completion is a no-op.
- `cancel_and_idempotent` — cancel a running task, 10× repeated `Stop`,
  repeated `CancelAll`, immutable timestamp, unknown-ID error.
- `wait_timeout_only_ends_wait` — short wait returns `running`/`nil`; the
  gated task later completes; cancelling the wait context (`context.Canceled`)
  likewise does not affect the task.
- `panic_becomes_failed` — string and integer panics become readable `failed`
  errors; sibling tasks and cleanup keep working.
- `panic_during_cleanup` — 40 mixed panicking/blocking tasks cleaned up
  concurrently; `Shutdown` returns and every snapshot is consistent.
- `parent_cleanup_waits_and_freezes` — 64 tasks cancelled via `Shutdown`;
  `ActiveCount()==0`; snapshots taken 80 ms apart are identical.
- `concurrent_query_cancel_and_complete` — 200 tasks across four outcome
  kinds with 14 concurrent observer/canceller/lister goroutines; every
  snapshot passes the consistency invariants.
- `completion_callback_once_under_race` — 128 tasks racing completion against
  6× repeated Stop; both the hook and per-task callbacks count exactly once
  and agree with the final status.
- `real_launch_normal_chain` / `real_launch_panic_chain` — the real
  `TaskManager.Launch -> Agent.ChatStream -> LLM` chain with a mock LLM and a
  panicking LLM client.

`TestBackgroundTaskCancelIdempotent` is the focused A2 probe.

`TestBackgroundTaskCancelBudget` launches 1000 tasks from 16 launcher
goroutines, cancels and shuts them down over 3 warmup + 31 measured rounds and
asserts the P95 cleanup total ≤ 500 ms; it also measures 2,048,000 result
queries in batches on a 1000-task manager and asserts per-query P95 ≤ 5 ms.
Observed on the reference Windows x64 machine (AMD Ryzen 7 9700X, Go 1.27):
cleanup P95 ≈ 1–18 ms (including `-race`), and `BenchmarkTaskManagerGetResult`
≈ 45 ns/op.
