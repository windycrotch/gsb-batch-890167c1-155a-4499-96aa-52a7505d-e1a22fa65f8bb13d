#!/usr/bin/env bash
# Repeatable verification for the Netiscope session/GUI work.
# Runs formatting checks, vet and the full automated test suite.
# Usage: scripts/verify.sh [extra go test flags, e.g. -race]
set -euo pipefail

cd "$(dirname "$0")/.."

echo "==> gofmt check"
unformatted="$(gofmt -l .)"
if [ -n "${unformatted}" ]; then
  echo "The following files are not gofmt-formatted:"
  echo "${unformatted}"
  exit 1
fi

echo "==> go vet"
go vet ./...

echo "==> go test"
go test ./... -count=1 "$@"

echo "==> verification complete"
