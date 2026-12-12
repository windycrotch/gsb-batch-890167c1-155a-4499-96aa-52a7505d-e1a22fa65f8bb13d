#!/usr/bin/env bash
# Reproducible verification for the disconnect / migration convergence work.
# Usage: ./scripts/verify-disconnect.sh [repeat]
#   repeat (default 3) runs the convergence probe N times to shake out races.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

REPEAT="${1:-3}"

echo "== go build ./... =="
go build ./...

echo "== go vet (changed packages) =="
go vet ./channel ./mnet ./world ./login ./cashshop ./common

echo "== probe: TestDisconnectConvergence x${REPEAT} =="
for i in $(seq 1 "$REPEAT"); do
  echo "-- convergence run $i/$REPEAT --"
  go test ./channel -run TestDisconnectConvergence -count=1 -v
done

echo "== probe: TestDisconnectBudget =="
go test ./channel -run TestDisconnectBudget -count=1 -v

echo "== full test suite =="
go test ./... -count=1

echo "== local sample lab =="
go run ./cmd/disconnectlab

echo "ALL VERIFICATION STEPS PASSED"
