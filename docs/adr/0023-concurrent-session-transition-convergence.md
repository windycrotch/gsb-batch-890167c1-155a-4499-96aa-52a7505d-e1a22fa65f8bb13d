# ADR 0023: Concurrent session transition convergence

- Status: Accepted
- Date: 2026-12-12
- Scope: session refresh, sign-out, and plugin request/response hooks

## Context

When a user opens several tabs, every tab presents the same session cookie.
Three operations then race against each other:

1. `POST /refresh-session` conditionally revokes the presented token and
   creates a replacement in one transaction;
2. `POST /sign-out` revokes the presented token and clears the cookie;
3. plugin `before`/`after`/`onResponse` hooks read the request's session, user
   and failure reason around those writes.

The storage layer already made rotation atomic (`RotateSession` updates the
old row only while `revokedAt IS NULL` and inserts the replacement in one
transaction), so two rotations could never both commit. Two gaps remained:

- losers of a refresh race still paid for a full rotation attempt, including
  minting a replacement session that had to be discarded, and nothing
  serialized a refresh against a sign-out carrying the same token;
- the plugin pipeline resolved the session once, before the endpoint ran, so
  a hook could observe a session that a concurrent lane holder was rotating
  or revoking in the same instant. The hook snapshot therefore did not always
  match the state finally written to storage.

Sign-out additionally performed third-party end-session discovery before
local revocation; a misbehaving identity provider could delay or fail the
local cookie/session teardown.

## Decision

### Per-token transition lanes

`Server` owns a fixed, sharded coordinator (`sessionLanes`, 64 stripes padded
to cache lines). Refresh and sign-out hash the presented session token to a
stripe and hold its mutex for the whole transition. Requests carrying
different tokens hash to independent stripes and never wait on each other;
missing or malformed cookies take no lock at all.

The stripe count is fixed at construction instead of growing a map keyed by
token, so a flood of distinct or garbage tokens cannot grow resident memory.
Within a stripe, transitions for one token are strictly ordered, which makes
the terminal state deterministic:

- refresh/refresh: exactly one rotation commits; every loser revalidates
  inside the lane, finds the row revoked, and returns the generic
  `401 UNAUTHORIZED`;
- refresh/sign-out: the first durable write wins. A later refresh cannot
  resurrect a revoked row because the conditional update requires an active
  row, and a later sign-out is idempotent. Two simultaneously valid tokens are
  impossible because the old row is revoked inside the same transaction that
  inserts the replacement;
- sign-out/sign-out: both return `200 {"success":true}` and clear the cookie;
  revocation of an already-revoked row is a no-op success.

No replacement row is created on the losing path, so failed rotations leave no
orphan session records.

### Hook snapshot reconciliation

For the two transition routes, the generic pipeline no longer resolves the
session eagerly and no longer runs `before` hooks before entering the core
handler. Instead the lane holder:

1. revalidates the presented token inside the stripe;
2. publishes the resolved session/user and any failure onto the request's
   `HookContext`;
3. runs the matching `before` hooks against that protected snapshot;
4. invokes the endpoint, whose conditional write is the authoritative state
   change;
5. reconciles the snapshot with the outcome before `after`/`onResponse` hooks
   run — the replacement session after a committed refresh, no session after
   a sign-out, or the generic unauthorized failure with cleared snapshot.

A before-hook short-circuit response is rendered into the pipeline capture
through an internal sentinel so the core router never overwrites it, and
response hooks still observe the final response.

### Bounded hook execution

`Config.PluginHookTimeout` (default 5s, bounded 50ms–30s) wraps every request
and response hook invocation. A hook that exceeds the deadline fails its
request, but the storage rotation is already an atomic transaction: a hook
failure before the handler leaves the original session untouched, while a
failure after a committed rotation cannot undo or partially apply it. Hook
panics keep their existing containment and never leak internals.

### Best-effort provider logout

Third-party RP-initiated logout discovery is fully best effort: account
listing, token decryption, provider calls and URL validation each fail closed
to "no provider URL". Local revocation and cookie clearing run unconditionally
and cannot be blocked by an external identity provider.

## Consequences

- HTTP routes, methods, request/response bodies and status codes are
  unchanged. Sign-out stays idempotent and refresh keeps its single
  `200`/`401` contract.
- Same-token transitions serialize across 64 stripes; different tokens remain
  concurrent. Measured lane overhead is sub-millisecond per request, leaving
  the 200-request P95/P99 budget (150ms/400ms) intact, and the fixed stripe
  array adds no per-request allocation that could survive the load.
- Every unusable token — missing, malformed, expired, revoked, or owned by a
  disabled user — reaches the same generic unauthorized destination on
  refresh, while sign-out returns success and clears the cookie, so responses
  never disclose whether a session exists.
- Plugin hooks now read session, user and failure state consistent with the
  durably committed outcome of the same request.
