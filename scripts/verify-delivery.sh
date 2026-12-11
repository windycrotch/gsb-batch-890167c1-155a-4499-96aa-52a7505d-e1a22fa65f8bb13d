#!/usr/bin/env bash
#
# scripts/verify-delivery.sh
#
# Repeatable local verification for the convergent outbound-delivery semantics:
#   1. Go scenario tests (channel fail->recover, backlog concurrent create
#      latency P95/P99, shutdown/restart continuation, lease CAS).
#   2. The standalone cmd/delivery-verify demo (same scenarios, report).
#   3. A real two-OS-process restart: phase1 persists a down-channel backlog
#      and shuts down; phase2 reopens the file ledger after channel recovery
#      and asserts exactly-once success + exactly-one failure prompt.
#
# Requires only the Go toolchain (no Docker, PostgreSQL or external services).
# Works on Linux/macOS and in Git Bash on Windows.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

GO_BIN="${GO:-go}"
GOOS="$("${GO_BIN}" env GOOS)"
EXE_SUFFIX=""
if [[ "${GOOS}" == "windows" ]]; then
  EXE_SUFFIX=".exe"
fi
VERIFY_BIN="bin/delivery-verify${EXE_SUFFIX}"
WORK_DIR="${REPO_ROOT}/.verify-work"
RESTART_DATA="${WORK_DIR}/restart-data"

echo "==> [1/4] Running delivery core scenario tests"
"${GO_BIN}" test ./pkg/delivery/... -count=1 -v -run 'TestScenario|TestLedger'

echo
echo "==> [2/4] Running notification-service convergence + latency tests"
"${GO_BIN}" test ./pkg/services/notificationservice/... -count=1 -v -run 'TestServiceScenario|Test_NotificationService'

echo
echo "==> [3/4] Building and running the delivery-verify demo"
mkdir -p bin
"${GO_BIN}" build -o "${VERIFY_BIN}" ./cmd/delivery-verify/
"${VERIFY_BIN}" demo

echo
echo "==> [4/4] Two-process restart verification (file-backed ledger)"
rm -rf "${RESTART_DATA}"
mkdir -p "${WORK_DIR}"
"${VERIFY_BIN}" restart-phase1 --data-dir "${RESTART_DATA}"
# The channel recovers between processes; the permanently-down recipient gate stays.
"${VERIFY_BIN}" restart-phase2 --data-dir "${RESTART_DATA}" --recover

echo
echo "============================================================"
echo " All delivery convergence verification steps passed."
echo " Artifacts (ledger/deliveries/notices): ${RESTART_DATA}"
echo "============================================================"
