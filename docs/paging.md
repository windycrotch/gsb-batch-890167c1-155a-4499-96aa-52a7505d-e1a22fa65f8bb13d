# LDAP Simple Paged Results (RFC 2696)

IDM implements the LDAP paged results control (`1.2.840.113556.1.4.319`) for the
`ldif` handler. This document describes the behaviour, the guarantees, and how
to reproduce the verification locally.

## Behaviour

A paged search is started by sending a search request with the paging control
carrying a page size and an empty cookie. The server answers with up to
`pageSize` entries plus a cookie. Passing that cookie back in the next request
returns the following page. When no entries remain, the response carries an
empty cookie, which signals the end of the sequence.

* **Snapshot semantics.** When a paged sequence starts, the matching entries are
  resolved once (index lookup or tree walk) and kept in an ordered, immutable
  snapshot. Every page of the cursor is served from that snapshot, so a
  continuation returns exactly the entries a one-shot search would return — no
  duplicates, no gaps, stable order.
* **Independent cursors.** Each paged search gets its own random cookie and its
  own snapshot. Concurrent clients cannot see or disturb each other's offset.
* **Abandon.** A request that carries an existing cookie with page size `0`
  abandons the cursor: the cursor is removed from the store immediately and the
  request succeeds with an empty result and empty cookie. Any later use of the
  same cookie is rejected with `unwillingToPerform (53)`.
* **Concurrent continuation of one cookie.** Continuation requests for the same
  cookie are serialized per cursor. Each gets a distinct page; the union is
  exactly the full result set.
* **Reload.** Reloading the LDIF data drops all active cursors. A cookie issued
  before the reload is rejected with `unwillingToPerform (53)`.
* **Restart.** Cookies are process memory only; after a restart no old cookie
  is known and it is rejected.
* **Disconnect.** Cursors owned by a connection are released when the connection
  closes, so abandoned sessions cannot leak paging state. An idle cursor is
  additionally expired after 5 minutes as a safety net.
* **Search binding.** A cookie is bound to the base DN, scope and filter of the
  search it was created for. Using it with different search parameters is
  rejected with `unwillingToPerform (53)`.

Error result codes are per-request results, not protocol failures: the LDAP
connection remains usable for further operations afterwards.

## Resource bounds

The store holds at most 4096 concurrent cursors (`pagingMaxCursors`). When it is
full, the least recently used idle cursor is evicted. A cursor that is being
served is never evicted. An attempt to start a new paged search when every
cursor is in use fails with `busy (51)`.

## Local verification

The tests exercise the behaviour through a real LDAP listener on loopback, so no
external directory is needed.

```bash
# Everything: unit tests, end-to-end tests and the performance/memory bounds.
sh scripts/verify-paging.sh

# Unit tests for the cursor store (ordering, concurrency, abandon, expiry).
go test ./server/handler/ldif/ -run 'TestPaging|TestNewPaging' -race

# End-to-end tests: full search equivalence, concurrency, abandon, reload,
# disconnect, restart, performance and memory bounds.
go test ./server/handler/ldif/ -run 'TestPagingEndToEnd' -v

# Everything at once.
go test ./server/handler/ldif/ -run 'Paging' -count=1
```

The performance test (`TestPagingEndToEndPerformanceAndMemory`) builds a
directory with 5000 users and asserts:

* paging through all 50 pages costs no more than 3x a one-shot full search;
* the retained heap with 20 concurrent paging cursors grows by no more than
  8 MB over the single-cursor baseline;
* the p95 continuation latency stays under 200 ms;
* the active cursor count returns to 0 after all clients finish.

The timing assertions are skipped automatically when the test binary is built
with the race detector (`-race`), because the race runtime dominates request
latency. With `-short` the performance test is skipped as well.

## Manual reproduction with an LDAP client

The behavior can also be reproduced against a running `idmd` with `ldapsearch`
or any LDAP client library. Generate a few hundred entries and run a paged
search such as:

```bash
ldapsearch -H ldap://127.0.0.1:10389 -x -b dc=lg,dc=local \
  -E pr=100/noprompt '(objectClass=inetOrgPerson)' uid
```

`noprompt` makes `ldapsearch` follow the cookie until the sequence ends.
To check abandon semantics, capture the cookie from the first page and send it
again with page size 0, then reuse it — the server answers with result code 53.
