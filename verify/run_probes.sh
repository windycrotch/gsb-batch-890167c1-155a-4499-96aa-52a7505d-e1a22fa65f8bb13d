#!/usr/bin/env bash
# run_probes.sh - execute the eight acceptance probe commands from
# prompt-1.json exactly as the GSB post-run probe runner will (same
# commands, repo root as cwd), and summarize pass/fail.
set -u

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT" || exit 2

export GOPROXY="https://goproxy.cn,direct"
export GOSUMDB=off

LOG_DIR="$REPO_ROOT/verify/.probe-logs"
mkdir -p "$LOG_DIR"

run() {
  local id="$1"; shift
  local log="$LOG_DIR/$id.log"
  echo "=== [$id] $* ==="
  "$@" >"$log" 2>&1
  local code=$?
  if [ "$code" -eq 0 ] && grep -q "PASS" "$log"; then
    echo "[$id] RESULT=PASS (exit 0, PASS in output)"
  elif [ "$code" -eq 0 ]; then
    echo "[$id] RESULT=PASS? (exit 0 but no PASS marker; see $log)"
  else
    echo "[$id] RESULT=FAIL (exit $code; see $log)"
  fi
  return 0
}

# Probe commands verbatim from the task quality plan (cwd = repo root).
run A1 go test ./src/server/tcp/... -run TestDrainNormal -count=1 -v
run A2 go test ./src/server/tcp/... -run TestDrainBudgetExpiry -count=1 -v
run A3 go test ./src/server/tcp/... -run TestDrainRecover -count=3 -race
run A4 go test ./src/server/tcp/... -run TestDrainConcurrent -count=5 -race
run A5 go test ./src/server/tcp/... -run TestDrainZeroBudget -count=1 -v
run A6 go test ./src/server/tcp/... -run TestDrainDeleteDuring -count=1 -v
run A7 go test ./src/server/tcp/... -run TestDrainLatency -count=3 -v
run A8 go test ./src/server/tcp/... -run TestDrainStateConsistency -count=3 -v

echo
echo "===== SUMMARY ====="
for id in A1 A2 A3 A4 A5 A6 A7 A8; do
  log="$LOG_DIR/$id.log"
  if grep -qE "^(--- )?PASS|^ok " "$log" && ! grep -q "FAIL" "$log"; then
    echo "$id PASS"
  else
    echo "$id CHECK_LOG ($log)"
    tail -5 "$log" | sed 's/^/    /'
  fi
done
