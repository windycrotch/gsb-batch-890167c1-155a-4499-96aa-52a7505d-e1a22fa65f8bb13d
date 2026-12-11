//go:build windows

package runner

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// pidCaptureWriter collects the pid from clawscan command_start progress
// events written by the host runner.
type pidCaptureWriter struct {
	mu      sync.Mutex
	lastPID int
}

func (writer *pidCaptureWriter) Write(data []byte) (int, error) {
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimPrefix(strings.TrimSpace(line), "[clawscan-progress] ")
		if line == "" {
			continue
		}
		var event progressEvent
		if json.Unmarshal([]byte(line), &event) == nil && event.Event == "command_start" && event.PID > 0 {
			writer.mu.Lock()
			writer.lastPID = event.PID
			writer.mu.Unlock()
		}
	}
	return len(data), nil
}

func (writer *pidCaptureWriter) pid() int {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	return writer.lastPID
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

// TestCancellationKillsDirectChildWindows verifies the host command's Job
// Object boundary terminates a long-lived direct child on cancellation, with
// no survivor one second after the runner returns. The kill-on-close Job
// assignment exercised here is the same mechanism that reaps every descendant
// of that child, so it proves the orphan boundary on Windows.
func TestCancellationKillsDirectChildWindows(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("windows-only job object test")
	}
	systemRoot := os.Getenv("SystemRoot")
	pingExe := filepath.Join(systemRoot, "System32", "ping.exe")
	if !fileExists(pingExe) {
		t.Skip("ping.exe unavailable; cannot build the long-lived child fixture")
	}
	ctx, cancel := context.WithCancel(context.Background())
	capture := &pidCaptureWriter{}
	runnerDone := make(chan error, 1)
	go func() {
		_, runErr := (defaultCommandRunner{Env: EnvMap(nil), Progress: newRunProgress(capture)}).
			RunContext(ctx, pingExe, []string{"-n", "120", "127.0.0.1"}, "", 30*time.Second)
		runnerDone <- runErr
	}()
	deadline := time.Now().Add(5 * time.Second)
	for capture.pid() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	childPID := capture.pid()
	if childPID == 0 {
		t.Fatal("long-lived child never reported a start pid")
	}
	cancel()
	select {
	case err := <-runnerDone:
		if err == nil {
			t.Fatal("canceled command returned without an error")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runner did not return after cancellation")
	}
	// Requirement: no orphan survives one second after the process exits.
	assertProcessGone(t, childPID, time.Now().Add(1*time.Second))
}
