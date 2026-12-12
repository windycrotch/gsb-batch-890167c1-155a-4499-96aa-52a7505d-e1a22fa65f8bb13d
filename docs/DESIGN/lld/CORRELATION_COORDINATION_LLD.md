# Correlation Coordination & Retry Convergence — Design Note

## Problem statement

Two production defects motivated this work:

1. **Two agent Jobs per correlated group.** Concurrent reconcile workers read
   the same group through a stale snapshot, each concluded it was the primary,
   and each created an agent Job. There was no mutual exclusion around the
   evaluate → suppress → dispatch critical section.
2. **Suppressed members parked forever and Failed/Permanent tombstones never
   expired.** `PhaseSuppressed` returned immediately with no re-evaluation, so a
   primary that vanished before dispatch stranded its peers indefinitely and
   pinned the pending count. Terminal objects (except Succeeded) had no
   retention path.

A related defect: the source provider re-dispatched a Failed job by **deleting
and recreating** the `RemediationJob`, which reset `RetryCount` to zero. The
retry cap could therefore never be reached and a persistently broken job
retried forever, burning LLM quota.

## Architecture

### 1. In-process group coordinator (new `internal/coordinator`)

`GroupCoordinator` provides one reference-counted mutex per logical group.

- The lock key is derived from the **deterministic, sorted member-UID set**
  (`coordinator.MemberKey`), so every member of a group — regardless of which
  worker reconciles it or the API server's list ordering — contends on the same
  lock. A rule-generated random `GroupID` is deliberately excluded from this
  key because it changes on every evaluation.
- On the recovery path (restart, peers no longer Pending), the persisted
  `CorrelationGroupID` is used as the key, keeping contention stable across
  process restarts.
- Entries are evicted when their reference count returns to zero, so the map is
  bounded by in-flight groups, not cumulative history. This keeps memory flat
  under repeated coordination rounds.

The API server remains the durable source of truth; the coordinator only
serializes the in-process read-modify-write section.

### 2. Locked, restart-safe correlation critical section

`Reconcile` performs an uncontended pre-lock read to decide whether correlation
applies, then (for group members) takes the group lock and **re-fetches the
object inside the lock** before deciding. Inside `reconcileCorrelationLocked`:

- `groupAlreadyDispatched` is a restart-safe backstop: if any group member is
  Dispatched/Running or terminal with a `JobRef`, no second Job is created and
  the candidate is suppressed instead.
- The elected primary runs `dispatchAsPrimary` (suppress peers → persist group
  identity → concurrency gate → single Job) entirely under the lock.
- A non-primary whose primary disappeared waits out a grace period
  (`3 × window + window` from creation), then `reelectFromMembers` picks a
  single deterministic replacement via the exported
  `correlator.SelectPrimary` (same ranking rules as the built-in rules).
- A Pending job carrying a persisted group ID goes through
  `recoverCorrelationGroup`, which reconstructs survivors, re-elects only among
  Pending members, and dispatches exactly one replacement primary.

### 3. Suppressed-member liveness and convergence

`reconcileSuppressed` replaces the old permanent no-op:

- **Primary alive, non-terminal** → stay Suppressed, requeue on a short timer.
- **Primary terminal** → close the member into `Cancelled` so it is reclaimed by
  retention rather than hanging.
- **Primary gone past the grace period** → return the member to Pending
  (`unSuppressToPending`), clearing only its role label while retaining the
  group ID for auditing and lock stability. The locked recovery path then elects
  one survivor. Suppressed members are never re-dispatched directly.

### 4. Bounded, converging retries

- The first-entry-into-Failed guard still increments `RetryCount` exactly once.
- A below-cap `Failed` job is now **reset in place** to Pending by
  `resetFailedForRetry`, which deletes the terminal owned batch/v1 Job first so
  the deterministic Job name is reused. `RetryCount` is preserved, so the cap is
  reachable across rounds; the next dispatch creates no duplicate Job.
- At/over the cap the object becomes `PermanentlyFailed` and never dispatches.
- `SourceProviderReconciler` no longer deletes Failed jobs; it treats them as
  already covered and lets the RemediationJobReconciler own re-dispatch.

### 5. Retention / terminal cleanup

`reconcileTerminalTTL` gives `PermanentlyFailed`, `Cancelled`, and
defensively Failed-at-cap objects a retention clock (CompletedAt, else
creation). After the TTL they are deleted, so the pending count converges and a
later finding with the same fingerprint can be recreated. Succeeded retains its
existing PR-merge-aware long/short TTL logic.

## Dependency note

The snapshot pinned `sigs.k8s.io/controller-runtime v0.19.3` against
`k8s.io/* v0.37.0`, an incompatible pairing (the v0.19 cache does not satisfy
the v0.37 informer registration interface), so the module did not compile. The
minimal fix bumps controller-runtime to `v0.25.3`, the release that targets k8s
v0.37.0 and the same Go 1.26 floor; no application API usage changed.

## Verification

- Unit/integration tests across all packages pass (`go test ./...`), including
  under `-race`.
- New acceptance tests (`remediation_acceptance_test.go`) cover: single Job per
  group; 8 workers × 5 rounds with no double dispatch and no object growth;
  recovery after a vanished primary; suppressed members never resurrected;
  retry-count-once convergence and cap; terminal cleanup + same-fingerprint
  recreate; suppressed-member close-out.
- Performance budget (200 Pending jobs, 10s window): measured P95 ≈ 8–13 ms and
  P99 ≈ 8–21 ms against a 300 ms/800 ms budget; steady-state heap growth across
  five coordination rounds 0.0–3.5% against a 30% budget, with the coordinator
  lock table empty after every round.
