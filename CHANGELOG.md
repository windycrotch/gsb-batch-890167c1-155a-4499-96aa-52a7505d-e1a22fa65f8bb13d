## Unreleased

### Resumable, interruption-safe capture

- Upstream timeouts, upstream error responses, and client disconnects before the response is written are now stored as traceable failure records (`upstream_timeout`, `upstream_error`, `client_disconnect`) instead of disappearing.
- Failure records carry the redacted request, a kind, a detail, and a duration; they never present a response and never consume an interaction number, so successful interactions keep a contiguous `1, 2, 3, ...` sequence.
- `record` resumes an existing cassette by default: numbering continues after the highest stored interaction and failure id with no reuse and no gaps. `--overwrite` still replaces the file.
- Failure details are scrubbed of credential-named query parameters, so a failing upstream URL never stores a token in the cassette.
- Every record is committed as one complete line; interrupting the process leaves readable interactions and no half-line residue. A truncated final fragment is repaired on resume.
- Resuming a 2,000-interaction cassette and serving the first new interaction stays well inside the 2s readiness budget.

### Replay terminal states and consumption

- A consumed request key now returns `429 quota_exhausted` with `X-Equal-Replay-Exhausted: 1`, distinct from the `404 no_matching_interaction` miss.
- Concurrent requests for the same key consume each recorded response exactly once; no response is returned twice and none is lost to a race.
- In `--strict` mode, a failed or out-of-order request no longer advances the global sequence.
- Failure records are skipped by replay, verify, and export; `inspect` reports them separately.

### Performance

- `TestReplayLatencyBudget` enforces P95 <= 50ms and P99 <= 120ms replaying 2,000 interactions through 16 concurrent clients.
- `TestRecordMemoryBudget` enforces <= 64MiB retained-heap growth while recording 500 interactions with 64KiB request bodies.

## 0.2.1 - 2026-11-15

### Fixed

- A cassette whose request URI does not parse, or that carries raw whitespace, is refused when it is loaded. The message names the interaction and the URI, and the cassette never reaches replay, verify, inspect or export.
# Changelog

## 0.2.0 — 2026-11-04

The local API sandbox release.

- Add `equal export`: generate a valid OpenAPI 3.1 JSON document from recorded traffic.
- Preserve observed query/path parameters, request bodies, responses, inferred JSON schemas, examples, binary encodings, and interaction provenance.
- Generalize numeric and UUID path segments as documented inferred parameters.
- Reframe the product around a clear primary workflow: record real traffic, run it locally, and export OpenAPI. Differential verification remains available for replacements and migrations.
- Add a public cassette/OpenAPI example and an independently validated generated document.
- Expand the end-to-end proof to 22 checks.

## 0.1.0 — 2026-11-04

Initial public release.

- Record ordinary HTTP SDK traffic into portable `equal/v1` JSONL cassettes.
- Redact common credential headers, query parameters, and nested JSON fields before storage.
- Replay offline with canonical request matching, ordered response queues, optional strict global order, and no upstream fallback.
- Verify another implementation with status/header comparison, semantic JSON diffs, JSON Pointer ignores, binary comparison, credential injection, JSON reports, and exit code 3 on incompatibility.
- Inspect cassette provenance and interactions in text or JSON.
- Static Linux, macOS, and Windows binaries for amd64 and arm64.
- Reproducible functional proof and local Hoverfly comparison with raw samples.
