#!/usr/bin/env bash
# Repeatable acceptance sample for idempotent packaging triggers.
# Usage: scripts/verify.sh [extra flags passed to cmd/verify]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

go run ./cmd/verify "$@"
