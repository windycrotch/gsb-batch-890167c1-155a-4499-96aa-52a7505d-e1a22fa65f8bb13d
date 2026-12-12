# Pipeline delivery semantics

This document describes how Prensio guarantees a deterministic outcome for the
`read -> transform -> deliver -> commit position` chain under normal operation,
downstream failures and shutdown. It complements `README.md`, which describes
configuration and the event schema.

## The processing loop

Every pipeline is a single-threaded loop over an immutable, ordered stream of
changes:

```
source.Next --(change)--> transform --> encode --> sink.Write --> state.Commit
```

The loop is implemented in `pipeline/engine` and knows nothing about MySQL or
Kafka. Sources, sinks and state stores are injected interfaces, which is what
lets the whole chain be exercised locally (`cmd/acceptance`, `go test
./pipeline/engine/...`) without a database or a broker.

## Position semantics

* A **position** is an opaque, source-defined resume token (a MySQL GTID set in
  production; a monotonic index in tests).
* The position advances **only after** the corresponding change was accepted by
  the sink, or was deliberately dropped by the transformer.
* A failed delivery, a failed encode or a failed transform leaves the position
  where it was. A failed **commit** is also a failure; it is never swallowed.
* On restart the source resumes **strictly after** the last committed position.
  The result is at-least-once: a crash in the small window between delivery and
  commit replays a change, but never skips one.
* MySQL transactions are atomic with respect to the position: row events carry
  no position, and the source emits a payload-free commit marker only at the
  transaction's `XID`. A crash mid-transaction therefore replays the whole
  transaction instead of skipping its tail.
* A change the transformer drops (`ACTION_DROP`) is considered handled: the
  position advances and no downstream message is produced.

## Failure handling

* Delivery and commit share one bounded retry budget (`engine.RetryPolicy`,
  exponential backoff with a cap). The default converges in roughly two seconds.
* If the budget is exhausted the pipeline enters a terminal **Failed** state:
  it stops pulling, records the error in `Status.Err`, and returns. It never
  continues silently and never advances the position past the failure.
* Each attempt is bounded by `AttemptTimeout` so a hung write cannot stall the
  loop forever.
* Multiple pipelines share nothing (no channel, no wait group, no state store).
  A pipeline that fails or stalls cannot stop another from advancing its own
  position.

## Shutdown

`SIGINT`/`SIGTERM` cancels the run context. The engine then:

1. stops pulling new changes (the source closes its event channel),
2. drains the changes that were already read, bounded by `ShutdownGrace`
   (default **5s**, measured from the moment the signal arrived),
3. either finishes each in-flight change (deliver + commit) or counts it in
   `Status.Incomplete` **without advancing the position**, so it is replayed on
   restart,
4. closes the source, sink and state store.

Shutdown is not a terminal failure: the pipeline reports `Stopped`, not
`Failed`. In-flight attempts are independent of the cancelled context and are
bounded only by the drain deadline, which is what keeps the total shutdown time
within the 5s budget.

## Observability

`Engine.Status()` returns an immutable snapshot: lifecycle `State`
(`pending|running|draining|stopped|failed`), the last committed `Position`, and
counters for `Delivered`, `Dropped`, `Attempts`, `Incomplete`, plus `Err`. This
is enough to distinguish a healthy pipeline, a draining one and a terminally
failed one, and to confirm that no position advanced without a corresponding
message.

## Performance budget

Under the local sample workload (2000 changes, a JS transform per change,
in-memory sink and state store) the acceptance suite asserts:

* end-to-end P95 <= 50ms and P99 <= 120ms per round,
* the P95 spread across three rounds stays within 20% (or a small absolute
  floor sized to the host clock, see `performance_test.go`),
* heap growth for the run stays under 64MB.

The measurement is the full dequeue -> transform -> deliver -> commit latency,
not just the sink write. The engine never polls, so an idle pipeline does not
burn CPU and an event is never delayed by a fixed poll interval.

## Running the acceptance suite locally

```console
# scenario + performance + memory checks, no Docker required
go test ./pipeline/engine/... -count=1 -v

# same scenarios as a standalone report
go run ./cmd/acceptance
go run ./cmd/acceptance -perf
```

The Docker/MySQL/Kafka integration suite is gated behind a build tag because it
requires a container runtime:

```console
go test -tags integration ./pipeline/... -count=1
```
