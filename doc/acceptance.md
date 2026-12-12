# Local acceptance sample: idempotent draft → sent transition

This document describes the repeatable local sample that verifies the send
chain's concurrency and recovery guarantees without AWS, Docker, or network
access. It drives the **same** state machine used by the Lambda send handler
(`internal/sendtx`) against an in-memory store that emulates the relevant
DynamoDB semantics (conditional writes, transactions, optimistic thread
conditions) and a fake SES provider that counts accepted sends.

## Run it

```bash
# from the repository root
make acceptance
# or
bash script/acceptance.sh
# or directly
go run ./cmd/acceptance
```

The run prints every check to the console and writes a full Markdown report to
`doc/acceptance-report.md` (override with `-out PATH` or
`ACCEPTANCE_REPORT=PATH`). The process exits non-zero if any invariant or
performance budget is violated.

Tune the benchmark shape with flags, e.g.:

```bash
go run ./cmd/acceptance -concurrency 200 -hot 40 -bulk 160 \
  -op-latency-ms 1 -ses-latency-ms 5
```

The sample packages (`cmd/acceptance` and `internal/sendtx`) import only the
Go standard library, so the run does not require the AWS module graph to be
downloaded. `script/acceptance.sh` sets `GOPROXY=https://goproxy.cn,direct`
and `GOSUMDB=off` only when the environment has not already set `GOPROXY`.

## What is verified

### Scenario 1 — conversation appended while the send is in flight

A reply draft belongs to a thread with existing messages. Two kinds of
concurrent-append construction are exercised:

- **Deterministic interleaving**: the store injects two incoming appends that
  commit in the read→commit gap, so the send's optimistic thread condition
  (`size(EmailIDs) = :count`) fails twice. The coordinator re-reads the thread
  and retries (at most 3 retries, each backoff ≤ 50 ms). The final sequence
  is exactly
  `[a1, a2, recv-det-1, recv-det-2, <sent-id>]` — no loss, no duplicate;
  exactly one `IsThreadLatest`, on the tail (the new sent mail); the draft is
  gone.
- **Real goroutine concurrency**: 10 incoming appenders and one sender start
  behind a barrier. The final sequence is the union of all ids, each once,
  with a single latest marker on the actual tail; the provider is called once.

### Scenario 2 — persistence failure after the mail was sent, then recovery

Two failure modes are injected **after** the fake provider accepted the mail
and returned its id:

- A generic commit transaction outage on the first commit attempt.
- Persistent optimistic conflicts that exhaust all 3 retries (4 commit
  attempts, 3 waits of 30 ms in the deterministic harness).

In both cases the returned error is the typed
`SENT_BUT_NOT_PERSISTED` (`*sendtx.Error`), mapped to HTTP 409 with
`retryable: false` and carrying the provider message id. The durable ledger
stays in `committing` with that id and its commit lease is released.

Submitting the **same draft again** then:

1. finds the `committing` ledger record with no live lease,
2. acquires a recovery lease,
3. re-reads the draft/thread and runs the commit,
4. reuses the recorded provider id — the fake SES call count stays at one,
5. reaches `committed`; the draft disappears, the sent mail exists, the thread
   sequence gains the sent id exactly once, and the latest marker moves to it.

A third submission is an idempotent `already_committed` replay.

### Scenario 3 — duplicate submission of one draft

40 goroutines submit the same draft behind a start barrier; the unique claim
winner is held inside the provider call until the other 39 requests have
completed. The result is deterministic:

- exactly **1** request performs the outbound send (`StatusSent`),
- exactly **39** receive `DRAFT_SEND_IN_PROGRESS` / HTTP 409 conflict errors,
- the fake provider recorded exactly **1** send for the draft,
- the thread sequence is `[d1, d2, <sent-id>]` with one latest marker.

The same section also checks the API error mapping: missing draft →
`DRAFT_NOT_FOUND` (404), malformed id → `DRAFT_ID_INVALID` (400), stored sent
item → `DRAFT_ALREADY_SENT` (409), and an immediate second send of a healthy
draft → `already_committed` with no second outbound mail.

### Scenario 4 — 200 concurrent requests with the stated budget

The benchmark launches 200 requests behind a barrier: 40 target one shared hot
draft and 160 target 160 distinct drafts (each with its own thread). The store
emulates ~1 ms per storage call and the provider ~5 ms per send (latencies
are slept outside the store lock so requests run in parallel).

Measured on the evaluation Windows 11 / Go 1.27 machine (16 CPUs) with the
default emulation (1 ms per storage call, 5 ms per SES call). Every `make
acceptance` run asserts the budgets itself and writes the exact numbers to
`doc/acceptance-report.md`; across repeated runs the results stay far inside
the budgets:

| Metric | Budget | Observed across runs |
| --- | --- | --- |
| Single-request P95 | ≤ 300 ms | ≈ 14–17 ms |
| Single-request P99 | ≤ 800 ms | ≈ 15–18 ms |
| Process resident-set increment | ≤ 64 MiB | ≈ 3–14 MiB (absolute RSS ≈ 10–24 MiB) |
| Hot draft: first-send / conflict | 1 / 39 | 1 / 39 (every run) |
| Total provider sends | 161 (one per draft) | 161 |
| Malformed thread sequences | 0 | 0 |

Latency is measured around each `Coordinator.SendWithStats` call including
barrier release and scheduling; memory is the Windows working set
(`GetProcessMemoryInfo`) / Linux `VmRSS` delta across the benchmark phase
(after dataset construction and GC), with `runtime.MemStats` heap delta and
goroutine counts reported alongside. The harness fails the run if any budget
or invariant is violated. The deterministic barrier scenario in Section 3
additionally measures the 39 conflict-rejection requests at ~2 ms each under the
modeled per-call latency.

## How the guarantee is implemented

```
POST /emails/{draftID}/send (api/emails/send)
        │
        ▼
internal/email.Send  ──► internal/sendtx.Coordinator  (storage/transport-agnostic)
        │                     │
        │                     ├── sendtx.Store  (DynamoDB adapter in internal/email/send_flow.go)
        │                     └── sendtx.Mailer (SES via sendEmailViaSES)
        │
        └── sendErrorResponse → apiutil.NewBusinessErrorResponse (stable code + retryable)
```

The three linearization points are:

1. **Conditional claim** — a ledger item `sendledger#<draftID>` is inserted
   with `attribute_not_exists(MessageID)` before any SES call. Only one
   concurrent submission wins; losers re-read the ledger and get a 409.
2. **Durable acceptance marker + commit lease** — after SES returns the
   provider id, the ledger moves `claimed → committing` with the id and a
   lease (conditional on the claim token). A live lease makes concurrent
   finalizers return 409 instead of double-committing the thread; a released
   or expired lease allows exactly one recovery driver.
3. **Atomic commit** — one `TransactWriteItems` deletes the draft, puts the
   sent email (with `IsThreadLatest`), updates the thread with the optimistic
   `size(EmailIDs) = :count` condition (plus `DraftID` ownership), removes the
   previous latest marker, and sets the ledger `committed`. Conflicts are
   retried with fresh thread reads, at most 3 retries and ≤ 50 ms backoff;
   the per-request timer does not block other drafts.

Because the ledger and the email/thread mutations share the DynamoDB
transaction, the terminal state is all-or-nothing; the only ambiguous window
is "SES accepted, commit not yet durable", which the `committing` record
closes for recovery.

## Unit and race tests

```bash
make test-sendtx          # fast focused suite (-race)
make test                 # full repository suite with -race (excludes AWS integration)
go test -race -count=1 ./internal/sendtx/...
go test -race -count=1 ./internal/email/... ./api/emails/send/...
```

`internal/sendtx` contains deterministic barrier-based contention tests,
conflict-retry and exhaustion tests, generic-failure recovery tests, and a
200-request mixed-workload invariant test. `internal/email/send_flow_test.go`
tests the DynamoDB adapter's transaction shapes and error translation with
scripted AWS-shaped mocks; `api/emails/send/main_test.go` tests the HTTP error
mapping. The existing `internal/email` and `internal/thread` suites (including
the original thread-conflict retry tests) remain green.

The `integration/` package additionally targets a local DynamoDB on
`localhost:8000` (it is excluded from `make test`); the acceptance sample is
the dependency-free equivalent required by this task.
