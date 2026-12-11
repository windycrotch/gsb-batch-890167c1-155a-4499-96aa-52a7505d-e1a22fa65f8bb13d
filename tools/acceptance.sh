#!/usr/bin/env bash
# Reproducible acceptance for the ad-break decision lock work (task A1..A8).
#
# Runs the exact graded probe commands from the task's acceptance plan against
# the local self-made ad server and the generated one-second fMP4 source
# segments (all in-process httptest servers; no Docker, Postgres or network
# needed). Output is tee'd to acceptance-out/acceptance-results.txt.
#
# Usage:
#   bash tools/acceptance.sh            # the 8 graded probes
#   bash tools/acceptance.sh --full     # also run the complete engine + schedule suites
#
# The timing probe prints P50/P95/P99/max of one engine step under a
# continuously timing-out ad server; the recovery probe prints the measured
# time from ad-server recovery to the next break becoming ready (<= 3 s).

set -u
cd "$(dirname "$0")/.." || exit 2

OUT=acceptance-out
mkdir -p "$OUT"
LOG="$OUT/acceptance-results.txt"
: > "$LOG"

# A vendored tree (if present) makes the run independent of GOPATH/proxy.
if [ -d vendor ]; then export GOFLAGS="${GOFLAGS:-} -mod=vendor"; fi
export GOTOOLCHAIN=local

run() {
  local name="$1"; shift
  echo "==================================================================" | tee -a "$LOG"
  echo "+ $name: go test $*" | tee -a "$LOG"
  echo "==================================================================" | tee -a "$LOG"
  go test "$@" -count=1 -v 2>&1 | tee -a "$LOG"
  return "${PIPESTATUS[0]}"
}

fail=0

run "A7/A8 schedule guards" ./pkg/schedule/ \
  -run 'TestInsertIntoLiveBreakRejected|TestConcurrentNoOverlap' -timeout 180s || fail=1

run "A1 decision locked (timely pod)" ./services/engine/ \
  -run '^TestAdBreakDecisionLocked$' -timeout 180s || fail=1
run "A2 give-up locked (late pod never switches)" ./services/engine/ \
  -run '^TestAdBreakGiveUpLocked$' -timeout 180s || fail=1
run "A3 resume at the interrupted second" ./services/engine/ \
  -run '^TestResumeAfterBreak$' -timeout 180s || fail=1
run "A4 tick P95/P99 budget under ad timeout" ./services/engine/ \
  -run '^TestTickBudgetUnderAdTimeout$' -timeout 180s || fail=1
run "A5 recovery: next break ready within 3 s" ./services/engine/ \
  -run '^TestAdRecoveryAfterOutage$' -timeout 240s || fail=1
run "A6 restart does not re-announce a live break" ./services/engine/ \
  -run '^TestRestartNoReannounce$' -timeout 180s || fail=1

if [ "${1:-}" = "--full" ]; then
  run "full pkg/schedule suite (race)" ./pkg/schedule/ -race -timeout 300s || fail=1
  run "full services/engine suite" ./services/engine/ -timeout 900s || fail=1
fi

echo "==================================================================" | tee -a "$LOG"
if [ "$fail" -eq 0 ]; then
  echo "ACCEPTANCE PROBES: ALL PASSED (see $LOG)" | tee -a "$LOG"
else
  echo "ACCEPTANCE PROBES: FAILURES (see $LOG)" | tee -a "$LOG"
fi
exit "$fail"
