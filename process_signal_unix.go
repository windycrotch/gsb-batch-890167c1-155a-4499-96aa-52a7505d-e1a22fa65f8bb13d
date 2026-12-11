//go:build !windows

package main

import (
	"log"
	"os/exec"
	"strconv"
	"syscall"
)

// configureManagedCommand puts every managed child in its own process group so
// that signals can be delivered to the whole tree (the child and its
// descendants), matching the behaviour of taskkill /T on Windows.
func configureManagedCommand(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// signalGeneration sends a signal to the managed generation's process group.
// hard selects SIGKILL; otherwise SIGTERM is sent and the caller is expected
// to escalate to SIGKILL after the graceful grace period.
func signalGeneration(g *generation, hard bool) {
	if g == nil || g.cmd == nil || g.cmd.Process == nil {
		return
	}
	pid := g.cmd.Process.Pid
	sig := syscall.SIGTERM
	if hard {
		sig = syscall.SIGKILL
	}
	// Negative pid targets the process group created by configureManagedCommand.
	if err := syscall.Kill(-pid, sig); err != nil {
		if err := g.cmd.Process.Signal(sig); err != nil && !isProcessDone(err) {
			log.Println("Failed to signal process " + strconv.Itoa(pid) + ": " + err.Error())
		}
	}
	if hard {
		_ = g.cmd.Process.Kill()
	}
}
