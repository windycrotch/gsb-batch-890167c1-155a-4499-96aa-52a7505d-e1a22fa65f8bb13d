# local-sync — incremental sync local sample

A self-contained, repeatable local sample for the incremental Coinpaprika
sync. It runs entirely in-process: a simulated Coinpaprika API
(`internal/sim`) with configurable latency, rate-limit (HTTP 429) and failure
injection, plus an in-memory state backend. No network access or API token is
required.

Run:

```sh
go run ./examples/local-sync
```

Scenarios (each prints PASS/FAIL; the process exits non-zero on any failure):

1. **normal resume** — a rerun continues from the saved position and only
   fetches the missing tail; confirmed ranges are not re-produced.
2. **failure rollback** — when a partition request fails, progress stays at
   the last confirmed partition; the rerun resumes exactly there.
3. **cancel recovery** — after cancellation the sync stops issuing requests
   promptly, keeps the confirmed state, and a later run finishes the rest.
4. **concurrent writes (8 coins)** — 8 coins synced in parallel with
   intermittent 429s never overwrite each other's progress; every coin's
   state is monotonic and ends at the window end.
5. **performance P95** — one coin, 30 days, 1h granularity: full sync P95
   must be ≤ 3s; with injected 429 rate limiting that recovers via backoff
   retry, total P95 must be ≤ 8s.

The same invariants are covered by automated tests:

```sh
go test ./resources/services/coins/ -run TestTickers -v
```
