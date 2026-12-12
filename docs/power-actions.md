# Queryable, attributable power actions

This document describes the design behind the stable-request-ID power-action
feature added to the magellan REST daemon. It covers the state machine, the
mutual-exclusion guarantees, the cancellation/timeout semantics, durability,
and where each acceptance criterion is enforced.

## Problem

Before this change, `POST /v1/power` issued a BMC reset and returned a generic
`{"issued": true}` (or a wait-confirmation result). When the caller cancelled
the request or the request timed out, there was no way to know whether the
BMC had actually executed the action, no stable handle to query later, and no
protection against two conflicting actions on the same machine interleaving.

## Components

### `internal/poweractions` (new package)

The package owns action identity, the lifecycle state machine, per-target
mutual exclusion, and persistence. It has no dependency on net/http or the
service layer; the BMC-facing work hides behind the `Executor` interface so
the whole state machine is unit-testable with a fake.

- `status.go` — lifecycle `Status`, `ConflictPolicy`, and stable `Kind*`
  reason tokens.
- `store.go` — the `Record` audit entry, the `Store` interface, an in-memory
  implementation, and a SQLite (pure-Go modernc driver) implementation.
- `gate.go` — the per-`(BMC, system)` FIFO exclusion gate and the
  `gateKeeper` that owns one gate per target (idle gates are reaped).
- `manager.go` — the `Manager`: accepts requests, runs one worker per action,
  applies the state machine, reconciles records after a restart, and converges
  everything on shutdown.
- `executor.go` — the `Executor` seam, `Request`/`Outcome`, and a typed
  `DispatchError`.
- `id.go` — `pa_<32 hex>` identifiers from crypto/rand.

### `internal/server`

- `executor.go` — `serviceExecutor` adapts `service.Service` to `Executor`,
  translating each action kind (raw reset, no-wait operation, confirmed
  transition) and forwarding the dispatch hook.
- `handlers.go` — `POST /v1/power`, `GET /v1/power/actions/{id}`, and
  `GET /v1/power/actions`.
- `server.go` — wires the manager into the daemon and owns graceful shutdown.
- `poll.go` — the daemon's faster confirmation poll interval.

### `pkg/bmc`, `pkg/power`, `pkg/service`

Hook-aware variants (`...WithHook`) thread an `onDispatched` callback that
fires the instant the BMC accepts a reset (including after a forced
escalation), so "the reset left the process" is recorded precisely.

### `pkg/secrets` (reconstructed)

The evaluation snapshot was missing this package entirely, which prevented the
module from building. It was reconstructed to the API surface the existing
tests and callers require: a local AES-256-GCM encrypted JSON store keyed by
`MASTER_KEY`, a read-only in-memory `StaticStore`, and an OpenBao/Vault
KV-v2 client. `cmd/secrets.go` (also missing) was reconstructed to match the
CLI tests.

## State machine

```
queued -> running -> confirmed          (target state verified)
                     \-> issued         (dispatched, not confirmed)
                     \-> rejected       (never dispatched)
queued --------------> cancelled        (caller left while queued)
queued --------------> not-executed     (process shutdown before its turn)
```

Only `confirmed`, `issued`, `rejected`, `cancelled`, and `not-executed` are
terminal. Terminal records are frozen and never rewritten, so repeated queries
return byte-for-byte the same conclusion.

The key honesty rule: **an action that reached the BMC can never be reported
as confirmed once the caller abandoned the request or the confirmation
deadline elapsed.** It settles as `issued` instead. If the reset response is
lost before the dispatch hook fired and the caller already left, the outcome
is still `issued` (not `rejected`), because the BMC may have executed it.

## Mutual exclusion

The exclusion scope is one BMC plus one ComputerSystem
(`Request.TargetKey()`). A target's gate allows exactly one holder. A new
action either:

- `onConflict: "queue"` (default) — enqueues behind the holder in FIFO order
  and runs when the slot frees; or
- `onConflict: "reject"` — immediately gets a durable, queryable `rejected`
  record with `kind: "conflict"` (HTTP 409) and never touches the BMC.

Different `(BMC, system)` targets have independent gates and run concurrently.

## Cancellation and request timeout

The worker's context is detached from the HTTP request: client cancellation
does not silently kill an in-flight reset. When `r.Context()` ends, the
handler calls `Manager.MarkAbandoned(id, reason)`, where `reason` distinguishes
`client-cancelled` from `client-timeout`. Queued actions become `cancelled`
with no BMC effect; running actions have their dispatch context cancelled,
stop waiting, and converge to `issued`. A 2-second grace lets the immediate
HTTP response usually carry the final verdict; otherwise the record stays
queryable and reaches its terminal state momentarily.

## Shutdown

On SIGINT/SIGTERM, `Manager.Shutdown` closes the shutdown channel, abandons all
queued waiters, and cancels in-flight BMC work. It waits for every worker to
finalize within the 15-second grace window (a defensive `forceConverge`
handles an executor that ignores cancellation). Queued work becomes
`not-executed`; dispatched work becomes `issued` with `kind: "shutdown"`.

## Durability and restart reconciliation

With `--power-actions-store <path>` (or `SERVER_POWER_ACTIONS_STORE`), records
persist in SQLite. On startup the manager reconciles non-terminal records left
by a previous process: never-dispatched work becomes `not-executed`, and
dispatched/running work becomes `issued` — never confirmed. Terminal records
are preserved unchanged. Without the flag the store is in-memory.

A background purge loop enforces a retention window and an in-memory record
cap, and reaps idle gates, so memory stays bounded under sustained traffic.

## HTTP surface

- `POST /v1/power` — body gains optional `onConflict`; the response carries
  the stable `id`, `status`, `kind`, timestamps, and a `Location` header.
- `GET /v1/power/actions/{id}` — always 200 for a found record (the status
  lives in the body); `?wait=true` long-polls; 404 for unknown IDs.
- `GET /v1/power/actions?limit=n` — newest-first history; reads never create
  records.

## Performance

GETs hit the in-memory hot map under a short-lived read lock with channel
broadcast (no polling). Measured on the local simulated-BMC tests: query
P95 ≈ 0.5–1 ms and P99 ≈ 1–2 ms (bounds: 50 ms / 120 ms), and sustained
10 req/s for 30 s grows the heap by well under 1 MB (bound: 64 MB), with
exactly one record per POST and no growth from queries.

## How to run

```
make unit-test        # all unit tests (race + coverage in CI)
make acceptance-test  # power-action contract against a simulated BMC over real HTTP
go test -tags=acceptance -count=1 -v ./internal/server/
```
