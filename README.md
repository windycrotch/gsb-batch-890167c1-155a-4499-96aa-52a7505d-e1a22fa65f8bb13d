# A "go, please" server

A simple game server designed for turn-based games, communicating via WebSockets.

## Getting Started

Copy the sample configuration and start the server:
```bash
cp config.sample.yaml .config.yaml
go run ./cmd/server
```

## Configuration
The server reads `.config.yaml` from its working directory and does not start without it.
[`config.sample.yaml`](config.sample.yaml) describes every setting and its default:
the address and port to listen on (`127.0.0.1:8090`), socket timeouts, the content server
that finished matches are reported to, and the key for verifying game tickets.
Keys left out of `.config.yaml` take their defaults; unknown keys are an error.


## Connection and room lifecycle

Every match seat has exactly one valid owner at a time:

- A `Session` keeps a monotonically increasing **seat generation** per player. The
  connection present at match birth owns generation 1; every successful
  `rejoin_match` takes the seat over on a new WebSocket connection and bumps the
  generation. A disconnect event tagged with an older generation is a late event
  from a superseded connection and is fenced (`Session.HandleDisconnectEpoch`),
  so it can neither reopen the 60-second reconnect window nor convict the match
  the new connection owns. The Hub's player→connection map is a second fast fence.
- The three terminal paths — reconnect timeout, abandon/surrender, and a normal
  game over — converge on one phase transition and one `sync.Once`-guarded
  `OnGameOver` callback, so a match produces exactly one result and one report.
  The callback releases the session, both rejoin-token seats, the player bindings
  and the matchmaker arena, and closes the session event channels so the pump
  goroutines exit.
- Friend-room codes (6 characters, 10-minute TTL) live in a mutex-guarded map
  whose create / join-claim / cancel / expiry transitions are mutually exclusive.
  A code leaves the map exactly once; a cancelled or expired code answers
  `friend_room_not_found` / `friend_room_expired` and never starts a game.
  `cancel_friend_room` optionally accepts `{"join_code":"..."}` and replies with
  `friend_room_cancelled`.

The windows can be shortened for local verification with the
`GAME_RECONNECT_GRACE` and `GAME_FRIEND_ROOM_TTL` environment variables
(Go durations, e.g. `120ms`); production defaults remain 60s and 10m.


## Verification

Dependencies are vendored (`vendor/`), so `go test` and `go build` work offline.

```bash
# Full suite (includes the new lifecycle and real-WebSocket acceptance tests)
go test ./... -count=1

# Race detector over the concurrency-sensitive packages
go test -race ./... -count=1

# Targeted acceptance probes
go test ./test/arena_test -run 'TestRejoin|TestDisconnectEndsMatchAfterGrace|TestAbandonLoses|TestSeatEpoch' -count=1 -v
go test ./ws -run 'TestRejoin|TestWSRepeatedReconnect|TestWSTimeout|TestWSFriendRoom' -count=1 -v
go test ./match -run 'TestFriendRoom|TestJoinOwnFriendRoom' -count=1 -v
```

The budget stress driver opens 200 connections (100 matches), has 50 players
reconnect 3 times each with the same token, and then verifies registry release
within 5s and heap growth under 8MB:

```bash
go run ./scripts/stress -conns 200 -players 50 -cycles 3 -grace 200ms -ttl 200ms
```

The script prints server-side rejoin P50/P95/P99 (thresholds P95 ≤ 50ms,
P99 ≤ 150ms), client RTT, cleanup latency, goroutine delta and GC heap growth,
and exits non-zero if any budget is missed. It uses only loopback and the
in-process server stack; no external credentials or content server are needed.


## Contributing
We don't have a formal set of rules for contributions yet; everyone is welcome! We appreciate everything from critiques and suggestions to bug fixes and new features. Feel free to open an Issue or submit a Pull Request.
