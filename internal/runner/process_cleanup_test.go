package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// processAlive reports whether a pid still exists. On POSIX kill(pid, 0) is
// the standard liveness probe; the platform-specific wrappers live beside the
// process cleanup code.
func assertProcessGone(t *testing.T, pid int, deadline time.Time) {
	t.Helper()
	for time.Now().Before(deadline) {
		if !processIsAlive(pid) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if processIsAlive(pid) {
		t.Fatalf("process %d survived past the orphan deadline", pid)
	}
}

// TestCancellationKillsWholeProcessTree verifies the no-orphan guarantee: a
// scanner that spawns a grandchild and then blocks must have its whole tree
// reaped after cancellation, with no survivor one second after the runner
// returns. POSIX uses a shell; the Windows variant uses its own job test.
func TestCancellationKillsWholeProcessTree(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell process-tree fixture is POSIX-only; Windows job coverage is separate")
	}
	root := t.TempDir()
	grandchildPIDFile := filepath.Join(root, "grandchild.pid")
	// The direct child writes the grandchild pid, then sleeps. The grandchild
	// (a separate process in the same group) is the orphan that naive
	// kill-the-direct-child cleanup would leave behind.
	script := `
		( sleep 30 & echo $! > "` + grandchildPIDFile + `" )
		while true; do sleep 1; done
	`
	ctx, cancel := context.WithCancel(context.Background())
	runnerDone := make(chan error, 1)
	go func() {
		_, err := (defaultCommandRunner{Env: EnvMap(nil)}).RunContext(ctx, "sh", []string{"-c", script}, root, 30*time.Second)
		runnerDone <- err
	}()

	grandPID := waitForPIDFile(t, grandchildPIDFile, 3*time.Second)
	if grandPID <= 0 {
		t.Fatalf("grandchild pid not recorded: %d", grandPID)
	}
	cancel()
	select {
	case err := <-runnerDone:
		if err == nil {
			t.Fatal("canceled command returned without an error")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled command error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not return after cancellation")
	}
	// Requirement: no orphan survives one second after the process exits.
	deadline := time.Now().Add(1 * time.Second)
	assertProcessGone(t, grandPID, deadline)
}

// TestCancellationKillsDirectChild covers the direct child even when it never
// spawns descendants.
func TestCancellationKillsDirectChild(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell fixture")
	}
	ctx, cancel := context.WithCancel(context.Background())
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	script := `echo $$ > "` + pidFile + `"; exec sleep 30`
	runnerDone := make(chan error, 1)
	go func() {
		_, err := (defaultCommandRunner{Env: EnvMap(nil)}).RunContext(ctx, "sh", []string{"-c", script}, t.TempDir(), 30*time.Second)
		runnerDone <- err
	}()
	pid := waitForPIDFile(t, pidFile, 3*time.Second)
	cancel()
	select {
	case <-runnerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not return after cancellation")
	}
	assertProcessGone(t, pid, time.Now().Add(1*time.Second))
}

func waitForPIDFile(t *testing.T, path string, budget time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(path)
		if err == nil {
			pid, parseErr := strconv.Atoi(strings.TrimSpace(string(raw)))
			if parseErr == nil {
				return pid
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return -1
}
