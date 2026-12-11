# Convergent outbound delivery

This document describes the durable, idempotent delivery pipeline introduced to
fix three operational symptoms:

1. After a channel recovers, the same notification to the same recipient was
   delivered multiple times.
2. While the retry backlog grew, the notification creation API slowed down.
3. A service restart dropped all pending retries; notifications were stored
   but never delivered.

It also defines the local, repeatable verification samples for the three
required scenarios.

## Identity and invariants

A **logical delivery** is uniquely identified by

```
Key = (notification_id, channel_id, target)
```

where `target` is the trimmed recipient address for mail and the empty string
for channel-wide webhook destinations (Mattermost/Teams). The database enforces
this identity with

```sql
UNIQUE (notification_id, channel_id, target)
```

on `notification_service.delivery_ledger` (migration `000008`).

The stable `IdempotencyKey` is derived deterministically from the `Key`
(SHA-256, hex prefix) and is identical across every attempt and every restart
of the same logical delivery. It is sent as `Idempotency-Key` header on
Mattermost/Teams webhooks and as a stable `Message-ID` /
`X-Notification-Idempotency-Key` header on mail. The local verification
channel deduplicates physical deliveries by this key, modelling a channel or
deduplicating gateway that accepted a message but lost the acknowledgement.

The convergence invariants are:

- For each `Key`, the ledger has exactly one row and its state machine reaches
  exactly one terminal outcome: `succeeded` **or** `failed`.
- A row in `succeeded` is never claimed again, so a successful state
  transition can never be followed by another send driven by this service.
- A user-facing failure notice is created only after the compare-and-set
  transition to `failed` is won, and notice creation is idempotent per
  delivery id (`notifications.source_delivery_id` partial unique index in
  PostgreSQL; deduplicating sink in the samples).
- A delivery can therefore never be both recorded as succeeded and reported
  via a failure prompt.
- System failure notices are persisted as normal notifications (visible in the
  UI) but flagged `internal = true` with the reserved origin class
  `/internal/delivery-failure`; the planning worker skips `Internal`
  notifications and the failure sink writes through the repository directly,
  so the prompt can never trigger rule forwarding (no loop).

## State machine

```
                 EnsureIntents (idempotent upsert by Key)
   (absent) ───────────────────────────────────────────► pending
                                                            │ ClaimDue (lease)
                                                            ▼
                                              sending ◄────┘  (attempts++)
                                   ┌──────────────────────────┼─────────────────────────┐
                       Send ok +   │ lease token CAS          │ Send error              │ Send error and
                       MarkSucceeded│                          │ MarkRetry               │ attempts >= max
                                   ▼                          ▼                         ▼
                              succeeded (terminal)       waiting (next_attempt_at)   failed (terminal)
                                                            │ due / lease expired       │
                                                            └──────► sending            ▼
                                                                              reporter loop creates the
                                                                              internal failure notice and
                                                                              sets failure_reported
```

Claiming is atomic:

- **PostgreSQL** (`pkg/repository/deliveryrepository`): a CTE selects due rows
  (`pending`/`waiting` with `next_attempt_at <= now`, or `sending` with an
  expired `lease_until`) `FOR UPDATE SKIP LOCKED`, then updates them to
  `sending` with a fresh `lease_token`, `lease_until` and incremented
  `attempts`, `RETURNING *`. This is safe with multiple replicas.
- **In-memory / file ledger** (`pkg/delivery`): the same transitions under a
  mutex with lease tokens.

Every state transition is a compare-and-set on `(id, status='sending',
lease_token)`; a worker whose lease expired and was re-claimed gets
`ErrLeaseLost` and must not touch the row. At startup the engine calls
`RecoverExpiredLeases`, so rows left in `sending` by a killed process become
due immediately (or are reclaimed through the claim query).

Retry timing is exponential backoff with the historical base (1 minute in
production) doubling and ±10% jitter, capped at 10 minutes; the verification
configuration (`Config.WithFastTiming`) uses millisecond bases/caps so scenarios
converge in seconds.

## Ingestion latency and backlog isolation

`NotificationService.CreateNotification` performs only:

1. `NotificationRepository.CreateNotification` — one indexed INSERT;
2. `Engine.SubmitPlanning(storedNotification)` — a non-blocking enqueue into a
   bounded channel (capacity 4096); on overflow the planning runs in a tracked
   detached goroutine. It never blocks the HTTP handler and never drops the
   already-committed notification.

Planning workers evaluate rules (`RuleService.ProcessRules`), expand comma
separated recipients, map actions to `delivery.Intent`s and call
`Ledger.EnsureIntents`, which is idempotent. Dispatcher workers do all channel
I/O with per-attempt timeouts and lease-protected transitions. The create
path therefore does no channel I/O and no ledger scanning; a large retry
backlog only adds load to the independent dispatcher pool.

A durable `notifications.plan_status` (`pending`/`planned`/`failed`) plus a
startup reconciliation re-enqueues notifications whose planning did not
complete (crash between insert and planning).

Measured on a Windows 11 dev machine (Go 1.27, in-memory store, scripted
channel, 800 seeded backlog deliveries + 64 writers × 25 concurrent creates):

```
CreateNotification n=1600 p50≈0.5ms p95≈0.51ms p99≈2.06ms max≈3.1ms
contract: P95 <= 300ms, P99 <= 800ms   -> satisfied with wide margin
```

The production path adds one PostgreSQL INSERT per create (a single indexed
round trip), which is well inside the budget; the threshold is asserted by
`TestServiceScenario_BacklogCreateLatency` against the real service method.

## Shutdown semantics (10 second budget)

`cmd/notification-service/main.go` installs `signal.NotifyContext` for
`os.Interrupt` and `syscall.SIGTERM`. On signal it uses a fresh 10-second
deadline context (the signal context itself is already cancelled and must not be
passed to `Server.Shutdown`):

1. Stop the gocron scheduler (no new connectivity jobs).
2. `http.Server.Shutdown` with a 3-second child budget — listeners close
   immediately, so new requests stop being accepted at once; in-flight create
   handlers finish because they are a single insert + non-blocking enqueue.
3. `NotificationService.Shutdown` → `Engine.Shutdown`: cancel the engine root
   context (in-flight sends derive their timeout context from it and abort
   promptly), wait for workers via WaitGroup up to the remaining budget. Each
   worker persists its terminal/retry transition with independent short-timeout
   contexts before exiting. All pending tasks are already durable in the
   ledger; if the deadline is reached first, the process exits and lease
   recovery on the next start resumes everything to `succeeded` or a failure
   notice.

The sample test `TestServiceScenario_RestartContinuesAfterShutdown` asserts the
generation-1 shutdown returns in under 10 seconds.

## Layout

| Path | Purpose |
| --- | --- |
| `pkg/delivery/` | Framework-agnostic core: identity/key, `Ledger` interface, state machine engine, backoff, in-memory + atomic JSON file ledgers, scriptable `FakeChannel`, recording failure sink, wait helpers |
| `pkg/repository/deliveryrepository/` | PostgreSQL `Ledger` adapter (`FOR UPDATE SKIP LOCKED` claims, CAS transitions, stats) |
| `pkg/repository/migrations/000008_add_delivery_ledger.up.sql` | Ledger table, indexes, `notifications.internal` / `source_delivery_id` / `plan_status` |
| `pkg/services/notificationservice/notificationService.go` | Service wiring; create = insert + non-blocking planning |
| `pkg/services/notificationservice/adapters.go` | Rule→intent planner, channel resolver, mail/Mattermost/Teams sender with idempotency keys |
| `pkg/services/notificationservice/failure_sink.go` | Internal, non-forwarded user-facing failure notices |
| `pkg/services/notificationservice/plan_reconcile.go` | `plan_status` hook and startup re-enqueue |
| `pkg/services/notificationchannelservice/*Service.go` | `SendMessageWithIdempotency` / `SendMailWithIdempotency` carrying stable keys |
| `test/deliveryverify/` | Shared in-memory fakes building the **real** service for samples/tests |
| `cmd/delivery-verify/` | Standalone repeatable verification CLI (`demo`, `restart-phase1`, `restart-phase2`) |
| `scripts/verify-delivery.sh`, `Makefile` (`verify-delivery`, `test-delivery`) | One-command local verification |

## Running the samples

### One command (recommended)

```shell
make verify-delivery
# or without make:
bash scripts/verify-delivery.sh
```

This needs only Go; no Docker, PostgreSQL or network services. It runs:

- `go test ./pkg/delivery/...` — three core scenarios plus lease CAS;
- `go test ./pkg/services/notificationservice/...` — real-service scenarios
  including the P95/P99 latency assertion and two-generation file-ledger
  restart;
- `go run/build cmd/delivery-verify demo` — human-readable report with
  measured percentiles;
- `delivery-verify restart-phase1` then `restart-phase2 --recover` — a genuine
  two-OS-process restart with artifacts under `.verify-work/restart-data/`
  (`delivery-ledger.json`, `delivered.jsonl`, `failure-notices.jsonl`,
  `channel-state.json`, `down-recipients.json`).

### Individual scenarios

```shell
# Scenario 1 + 3 at core level (verbose)
go test ./pkg/delivery/... -count=1 -v -run 'TestScenario'

# Scenario 2 latency contract + service-level restart
go test ./pkg/services/notificationservice/... -count=1 -v -run 'TestServiceScenario'

# Standalone demo report
go run ./cmd/delivery-verify demo

# Manual two-process restart
DATA=$(mktemp -d)/restart
go run ./cmd/delivery-verify restart-phase1 --data-dir "$DATA"
go run ./cmd/delivery-verify restart-phase2 --data-dir "$DATA" --recover
```

### PostgreSQL-backed suite (existing integration tests)

The repository's PostgreSQL integration tests still run via the Makefile
target that starts the test Postgres on port 9632:

```shell
make start-postgres-test-service
go test ./pkg/repository/... ./pkg/web/... -count=1
make stop-postgres-test-service
```

Migration `000008` is applied automatically by `pgtestdb` / service startup.
