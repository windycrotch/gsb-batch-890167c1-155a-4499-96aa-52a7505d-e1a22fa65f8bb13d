//go:build windows

package main

import (
	"context"
	"os/exec"
	"strconv"
	"time"
)

// configureManagedCommand applies Windows-specific process attributes to a
// managed child. Tree termination is handled via taskkill /T.
func configureManagedCommand(_ *exec.Cmd) {
	// No extra attributes required on Windows.
}

// signalGeneration terminates a managed generation. The direct child is killed
// immediately with the reliable TerminateProcess syscall so the supervisor can
// reap and converge state without waiting on an external command. A best-effort
// taskkill /T /F then removes descendant processes (e.g. a server that spawned
// children); it runs off the caller's critical path and is bounded so a
// stalled taskkill can never block stop/reload/API operations.
func signalGeneration(g *generation, _ bool) {
	if g == nil || g.cmd == nil || g.cmd.Process == nil {
		return
	}
	pid := g.cmd.Process.Pid
	_ = g.cmd.Process.Kill()
	go func(pid int) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, "taskkill", "/PID", strconv.Itoa(pid), "/T", "/F").Run()
	}(pid)
}
