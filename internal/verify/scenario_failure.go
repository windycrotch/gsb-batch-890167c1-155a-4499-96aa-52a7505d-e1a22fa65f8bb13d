package verify

import (
	"context"
	"fmt"
	"time"
)

// runFailureRecovery proves the failure semantics:
//   - a packaging command that exits non-zero is attempted exactly once (no
//     automatic retry loop at the queue/runner level);
//   - the run still writes and verifies the origin at start and cleans its own
//     record + lock on the failure exit;
//   - the input is immediately triggerable again; after switching the command
//     to success, the next trigger completes a fresh successful round with
//     exactly one additional command execution.
func runFailureRecovery(ctx context.Context, opts Options) ScenarioReport {
	start := time.Now()
	sr := ScenarioReport{Name: "failure-recovery", Title: "failing command: no retry, re-arm on next trigger", Stats: map[string]string{}}

	h, err := NewHarness(ctx, opts)
	if err != nil {
		sr.Checks = append(sr.Checks, check("harness", false, err.Error()))
		sr.Duration = time.Since(start)
		sr.OK = false
		return sr
	}
	defer h.Close()

	// Round 1: the real helper process records the invocation then exits 1.
	h.Helper.SetSleep(20 * time.Millisecond)
	h.Helper.SetFail(true)

	first := h.Trigger(ctx, h.InputID)
	if first.err != nil || first.status < 200 || first.status >= 300 {
		sr.Checks = append(sr.Checks, check("first_failure_trigger_accepted", false,
			fmt.Sprintf("status=%d err=%v body=%s", first.status, first.err, first.rawBody)))
		sr.Duration = time.Since(start)
		sr.OK = false
		return sr
	}

	sr.Checks = append(sr.Checks, check("first_failure_trigger_accepted", true,
		fmt.Sprintf("HTTP %d status=%s run=%s", first.status, first.resp.Data.Status, first.resp.Data.RunID)))

	if !h.WaitProcessed(ctx, 1, 10*time.Second) {
		sr.Checks = append(sr.Checks, check("failed_run_settles", false, "timed out waiting for the failed run to finish"))
		sr.Duration = time.Since(start)
		sr.OK = false
		return sr
	}

	// Give any hypothetical queue retry a chance to show itself. The memory
	// queue has no retry; the production asynq path is pinned with
	// MaxRetry(0)+SkipRetry and covered by unit tests.
	time.Sleep(200 * time.Millisecond)

	callsAfterFailure, err := h.HelperCalls()
	if err != nil {
		sr.Checks = append(sr.Checks, check("helper_count_after_failure", false, err.Error()))
	} else {
		sr.Checks = append(sr.Checks, check(
			"failing_command_executed_exactly_once_no_retry",
			callsAfterFailure == 1,
			fmt.Sprintf("helper invocations after failed round=%d (expected 1)", callsAfterFailure),
		))
	}

	snap := h.Metrics.Snapshot()
	sr.Checks = append(sr.Checks, check(
		"failure_metrics",
		snap.ExecutorInvocations == 1 && snap.ExecutorFailures == 1 &&
			snap.ProcessFailedTotal == 1 && snap.ProcessSucceededTotal == 0,
		fmt.Sprintf("executor_calls=%d executor_failures=%d process_failed=%d process_succeeded=%d",
			snap.ExecutorInvocations, snap.ExecutorFailures, snap.ProcessFailedTotal, snap.ProcessSucceededTotal),
	))

	sr.Checks = append(sr.Checks, check(
		"origin_was_verified_before_failing_command",
		snap.OriginWrites == 1 && snap.OriginReadyChecks == 1 && snap.OriginReadyFailures == 0,
		fmt.Sprintf("writes=%d ready_checks=%d ready_failures=%d",
			snap.OriginWrites, snap.OriginReadyChecks, snap.OriginReadyFailures),
	))

	if _, _, _, exists := h.Origins.Inspect(h.InputID); exists {
		sr.Checks = append(sr.Checks, check("origin_cleaned_after_failure", false, "origin record survived the failed run"))
	} else {
		sr.Checks = append(sr.Checks, check("origin_cleaned_after_failure", true, "token-scoped cleanup ran on the failure exit"))
	}

	sr.Checks = append(sr.Checks, check(
		"lock_released_after_failure",
		!h.Locks.Held(h.InputID),
		"the failed run released its single-flight lock",
	))

	sr.Checks = append(sr.Checks, check(
		"failure_cleanup_owned",
		snap.OriginCleanupsOwned == 1 && snap.LockReleases == 1,
		fmt.Sprintf("owned_origin_deletes=%d lock_releases=%d", snap.OriginCleanupsOwned, snap.LockReleases),
	))

	// Round 2: command now succeeds; the input must be executable again.
	h.Helper.SetFail(false)
	h.Helper.SetSleep(0)

	second := h.Trigger(ctx, h.InputID)
	if second.err != nil || second.status < 200 || second.status >= 300 {
		sr.Checks = append(sr.Checks, check("recovery_trigger_succeeds", false,
			fmt.Sprintf("status=%d err=%v body=%s", second.status, second.err, second.rawBody)))
	} else {
		sr.Checks = append(sr.Checks, check("recovery_trigger_succeeds", true,
			fmt.Sprintf("HTTP %d status=%s run=%s", second.status, second.resp.Data.Status, second.resp.Data.RunID)))
	}

	if !h.WaitProcessed(ctx, 2, 10*time.Second) {
		sr.Checks = append(sr.Checks, check("recovery_run_completes", false, "timed out waiting for the recovery run"))
	} else {
		callsAfterRecovery, _ := h.HelperCalls()
		snap2 := h.Metrics.Snapshot()

		recoveryOK := callsAfterRecovery == 2 &&
			snap2.ExecutorInvocations == 2 &&
			snap2.ExecutorFailures == 1 && // only round 1 failed
			snap2.ProcessSucceededTotal == 1 &&
			snap2.ProcessFailedTotal == 1

		sr.Checks = append(sr.Checks, check(
			"next_trigger_starts_new_successful_round",
			recoveryOK,
			fmt.Sprintf("helper_calls=%d executor_calls=%d failures=%d succeeded=%d failed=%d",
				callsAfterRecovery, snap2.ExecutorInvocations, snap2.ExecutorFailures,
				snap2.ProcessSucceededTotal, snap2.ProcessFailedTotal),
		))

		if _, _, _, exists := h.Origins.Inspect(h.InputID); exists {
			sr.Checks = append(sr.Checks, check("recovery_origin_cleaned", false, "origin record残留 after recovery run"))
		} else {
			sr.Checks = append(sr.Checks, check("recovery_origin_cleaned", true, "recovery run cleaned its origin record"))
		}

		sr.Checks = append(sr.Checks, check("recovery_lock_released", !h.Locks.Held(h.InputID), "lock free after recovery run"))
	}

	sr.Stats["helper_calls_final"] = fmt.Sprintf("%d", mustCount(h))
	sr.Duration = time.Since(start)
	sr.OK = allChecksPass(sr.Checks)

	return sr
}
