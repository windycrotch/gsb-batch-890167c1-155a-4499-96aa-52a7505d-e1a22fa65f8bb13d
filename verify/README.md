# Drain feature verification assets

This directory contains reproducible, real-TCP-link verification for the
backend draining / connection-count convergence feature. It is not part of
the Go module build (`./src/...`); the graded acceptance tests live next to
the TCP server in `../src/server/tcp/drain_test.go` and
`drain_helpers_test.go`.

## Acceptance probes (the contract used by the workbench)

Run from the repository root (the root `go.work` wires the wrapper module at
the repo root to the `./src` library module, so the recorded paths resolve):

```bash
go test ./src/server/tcp/... -run TestDrainNormal        -count=1 -v   # A1
go test ./src/server/tcp/... -run TestDrainBudgetExpiry  -count=1 -v   # A2
go test ./src/server/tcp/... -run TestDrainRecover       -count=3 -race # A3
go test ./src/server/tcp/... -run TestDrainConcurrent    -count=5 -race # A4
go test ./src/server/tcp/... -run TestDrainZeroBudget    -count=1 -v   # A5
go test ./src/server/tcp/... -run TestDrainDeleteDuring  -count=1 -v   # A6
go test ./src/server/tcp/... -run TestDrainLatency       -count=3 -v   # A7
go test ./src/server/tcp/... -run TestDrainStateConsistency -count=3 -v # A8
```

`bash verify/run_probes.sh` runs all eight sequentially and writes per-probe
logs to `verify/.probe-logs/`.

The tests spin up loopback fake backends that answer the `probe` health-check
protocol on the same listener that serves proxied echo/HOLD traffic, start
the real `tcp.Server` (scheduler + healthcheck + stats + management data
path), and drive raw TCP clients and the real HTTP stats endpoint. No proxy
data path is mocked.

## Standalone binary end-to-end sample

```bash
go build -o bin/gobetween.exe .          # from repo root (or `make build`)
python verify/e2e_drain.py --gobetween bin/gobetween.exe
```

The Python script generates a TOML config with
`[servers.<name>.healthcheck] drain_timeout = "2s"`, starts a Python fake
backend and the compiled binary, and asserts drain entry, in-budget request
success, budget-expiry closure, 500ms count convergence and recovery.
