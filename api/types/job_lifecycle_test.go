package types

import "testing"

func TestTerminalClassification(t *testing.T) {
	terminal := []string{JobCompleted, JobCancelled, JobError}
	for _, s := range terminal {
		if !IsTerminal(s) {
			t.Errorf("%q should be terminal", s)
		}
		if IsActive(s) {
			t.Errorf("%q should not be active", s)
		}
		if IsIntermediate(s) {
			t.Errorf("%q should not be intermediate", s)
		}
	}

	active := []string{JobQueued, JobRestarting, JobDownloading, JobProbing, JobEncoding, JobUploading}
	for _, s := range active {
		if IsTerminal(s) {
			t.Errorf("%q should not be terminal", s)
		}
		if !IsActive(s) {
			t.Errorf("%q should be active", s)
		}
	}

	intermediate := []string{JobDownloading, JobProbing, JobEncoding, JobUploading}
	for _, s := range intermediate {
		if !IsIntermediate(s) {
			t.Errorf("%q should be intermediate", s)
		}
	}
}

func TestRestartAndCancelRules(t *testing.T) {
	for _, s := range []string{JobCancelled, JobError} {
		if !CanRestart(s) {
			t.Errorf("%q must be restartable", s)
		}
	}
	for _, s := range []string{JobCompleted, JobQueued, JobDownloading, JobProbing, JobEncoding, JobUploading, JobRestarting} {
		if CanRestart(s) {
			t.Errorf("%q must not be restartable", s)
		}
	}
	for _, s := range ActiveJobStatuses {
		if !CanCancel(s) {
			t.Errorf("active status %q must be cancellable", s)
		}
	}
	for _, s := range TerminalJobStatuses {
		if CanCancel(s) {
			t.Errorf("terminal status %q must not be cancellable via the active rule", s)
		}
	}
}

func TestEveryStatusIsExactlyOneClass(t *testing.T) {
	for _, s := range JobStatuses {
		active, terminal := IsActive(s), IsTerminal(s)
		if active == terminal {
			t.Errorf("status %q has ambiguous classification active=%v terminal=%v", s, active, terminal)
		}
	}
}
