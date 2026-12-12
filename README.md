# Dionysia

> A live streaming platform based on open source software

## What is this?

This project is a live streaming platform based on open source software. The main goal is to create a platform that can be used by anyone to stream their content, be it a game, a podcast, a talk show, etc.

It plugs many open source projects together to create a seamless experience for video developers.

Among the features that are planned for this project are:
* Ingest streams from RTMP, SRT, RTSP, and other protocols;
* Transcode/encode streaming using customizable profiles;
* ABR (Adaptive Bitrate) streaming for different devices and network conditions;
* Distribute transcoding/encoding to many workers as needed;
* Output streams in HLS (DASH coming soon);
* API to manage inputs, workers, and metrics.

If you are interested in reading my ideas and thoughts about this project, you can read the [dev log](docs/DEV_LOG.md)

## How does it work?

The platform is composed of several components:

![System design](docs/static/architecture.png)

* **Media Server**: The server that will receive the stream that will be pulled by a worker.
* **Management API**: An API used to manage streams, check status, watch metrics, etc.
* **Workers**: A worker that will pull the stream from the media server, encode and transcode the video to enable playback on various devices and under different network conditions, and distribute it to viewers through a CDN.
* **Routing API**: An API used to route CDN requests to the right origins.

Let's see how the components interact in detail:

The **Management API** is used to manage the streams, workers, and metrics. It can be used to defined how the stream will be ingested, and how it will be transcoded.

A **Media Server** is useful to receive the content from streamers. It supports many ingest protocols like RTMP, RTSP, SRT and so on. Each protocol has its own characteristics. This Media Server can be deployed behind a load balancer to scale horizontally.

**Workers** are responsible for pulling the stream from the Media Server, transcoding the video, and saving all the data locally in the nodes. The workers can be deployed in a cluster to scale horizontally.

**Routing API** is used to route the CDN requests to the right origins. It can be used to distribute the requests to the right worker. The Routing API is a module under the Management API.

## Tech Stack

The platform is built using the following technologies:

* [Go](https://go.dev/) for all the services and workers
    * Easy to write concurrent code, and easy to deploy
* [mediamtx](https://github.com/bluenviron/mediamtx) for the media server
    * Supports a wide range of ingest protocols
* [gpac](https://gpac.io/) for the encoding, transcoding, and packaging
    * Awesome tool to handle complex video tasks like transcoding and packaging
* [asynq](https://github.com/hibiken/asynq) for distributing tasks to workers
    * Scalable, easy to use task queue for Go

## Idempotent packaging triggers

Operators trigger packaging for an input with
`POST /api/v1/notifications/package?id=<input-id>`. The trigger is a
repeatable **single-flight** operation: while one packaging run for an input is
in progress, every concurrent trigger is coalesced into that run and still
returns success (`200` with `"status":"coalesced"`); exactly one packaging
command is executed. When the run finishes (success or failure), the per-input
gate is released and the next trigger starts a fresh round.

The guarantee is implemented by a token-fenced state machine on the real call
chain (`HTTP handler → NotificationHandler → RunLock.Acquire → queue →
PackageRunner.Process → PackageExecutor`):

1. **Dedup gate** — `RunLock.Acquire(inputID, runID, ttl)` is an atomic
   `SET key runID NX PX` in Redis (an equivalent mutex-backed in-memory
   implementation is used for local runs). The unique `runID` travels with the
   task as the fencing token. `Release`/`Renew` are compare-and-swap Lua
   scripts, so a stale release from an old run can never remove a newer run's
   lock. A heartbeat renews the TTL while a (possibly long-lived) packaging
   command runs; the TTL is only a crash safety net.
2. **Origin record with ownership** — at task start the runner writes the
   routing origin address under the input ID (the key the routing read path
   already uses) plus a companion owner tag ` <input-id>:owner = runID`, both
   with TTL, via `RecordOriginStore.PutRecord`. It then reads the record back
   (`Get`) and requires a valid address before executing the command, so the
   input is resolvable by the routing module while packaging runs.
3. **Token-scoped cleanup** — on every exit path (command success, command
   failure, or setup error) the runner calls
   `DeleteRecordOwned(inputID, runID)`, a Lua compare-and-delete that removes
   the address and owner keys only when the owner tag equals this run's token.
   An old task therefore cannot delete the fresh address that a later task may
   already have written for the same input. Cleanup is eager — it does not wait
   for the TTL.
4. **No infinite retry** — package tasks are enqueued with `asynq.MaxRetry(0)`
   and the handler wraps execution failures with `asynq.SkipRetry`. The cleanup
   and lock release run before the error is returned, so a failed input is
   immediately triggerable again; nothing is stuck.

The production `api` and `worker` commands share the same Redis lock/origin
keys (wired in `cmd/api.go` and `cmd/worker.go`). The Redis implementations
live in `internal/db/redistore/guard.go`; in-memory implementations in
`internal/service/dedup.go` and `internal/service/origin_record.go` power the
dependency-free verification sample.

### Repeatable acceptance sample

No Redis, Postgres or Docker is required for the sample: it boots the real gin
router, the real in-process queue workers, the in-memory lock/origin stores and
a real `cmd/pack-helper` OS process as the packaging command (built on demand
with the Go toolchain). It proves:

* **Concurrency** — 20 triggers for one input released behind a barrier arrive
  within a 200 ms window; exactly one helper process executes (counter log +
  metrics); all 20 calls return `2xx` within 300 ms; the winning run's origin
  record is observed (with its run token and positive TTL) while the command
  runs, and is gone immediately afterwards; a post-completion trigger starts a
  second round.
* **Latency** — 300 trigger calls at concurrency 50 in two phases: against
  the single contended input (coalesced fast path) and spread over 50 distinct
  seeded inputs (full accepted path). The report prints min/P50/P95/P99/max for
  each phase and asserts **P95 ≤ 200 ms** and **P99 ≤ 500 ms** from
  client-side end-to-end HTTP timing.
* **Failure recovery** — the helper is programmed to exit 1: exactly one
  invocation occurs (no retry), the origin/lock are cleaned on the failure
  exit, and after switching the command to success the next trigger completes a
  new successful run with exactly one more invocation.
* **Cleanup boundary** — the token CAS sequence is exercised on the in-memory
  store **and** against a real Redis-protocol server (`miniredis`) running the
  production Lua scripts, plus a chain-level interleaving where run B writes a
  new address while run A's command is blocked; A's cleanup leaves B's record
  intact.

Run it with:

```sh
go run ./cmd/verify            # builds pack-helper automatically and runs all scenarios
just verify                    # same via the Justfile target
scripts/verify.sh             # bash wrapper (Git Bash / Linux / macOS)
powershell -File scripts/verify.ps1
```

The same scenarios run as part of the test suite (`go test ./...`, or
`go test ./internal/verify/...` for just the sample). The command exits non-zero
and prints `[FAIL]` checks if any threshold or boundary is violated; the full
report (including measured percentiles and counters) is printed to stdout.
Useful flags: `-burst 20 -concurrency 50 -requests 300 -job-sleep 350ms
-p95-limit 200ms -p99-limit 500ms -keep -verbose`. A prebuilt helper can be
supplied with `-helper-bin .verify-bin/pack-helper(.exe)` (or
`PACK_HELPER_BIN`), e.g. `just verify-built`.

Focused unit tests cover the gate handler
(`internal/service/notification_test.go`), the runner lifecycle/boundary and
SkipRetry mapping (`internal/service/runner_test.go`), the Redis CAS scripts
(`internal/db/redistore/guard_test.go`), and the fx graph wiring for both
processes (`cmd/wiring_test.go`).

## Development

### Running

All tasks are managed by a Justfile. You can see all the available tasks by running:

```sh
just -l
```

To run the platform, you need to have Docker and docker compose installed. Then, you can run the following command:

```sh
docker compose up
```

### Code Quality

To run the test suite:

```sh
just test
```

Integrations test can be run with:

```sh
just test-all
```

To run code linting:

```sh
just lint
```

## Contributing

Feel free to contribute to this project by opening issues or pull requests.

How could you contribute?

* Opening an issue to report a bug or suggest a new feature;
* Writing new features;
* Covering the code with tests;
* Improving the code quality;
* Improving the documentation.

If you want to contribute, please read the [CONTRIBUTING.md](.github/CONTRIBUTING.md) file.

For more **advanced** contributions, please, create an issue to discuss the feature you want to implement. If it is a complex decision or a big feature, it is better to create an ADR (Architecture Decision Record) to write down the decision and the reasons behind it. Check the [adr](docs/adr) folder for more information.

## Roadmap

- [ ] Video and audio transcoding (profiles)
- [ ] Playback authentication
- [ ] API authentication

## Why the name?

> Dionysia is a festival in ancient Greece in honor of Dionysus, the god of wine, fertility, and theater. It was a time of celebration, where people would gather to watch plays, dance, and drink wine.

Thank you @josethz00 for the name suggestion!
