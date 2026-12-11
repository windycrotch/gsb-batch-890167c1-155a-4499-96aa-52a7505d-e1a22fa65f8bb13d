//go:build !windows

package runner

import (
	"os/exec"
	"syscall"
)

// processTreeCleanup is the per-command platform handle. On POSIX the command
// runs in its own process group; the group id equals the child pid.
type processTreeCleanup struct {
	pgid int
}

// configureProcessCleanup places the command in its own POSIX process group so
// cancellation can signal the whole tree instead of only the direct child.
// The group shares the child's lifetime; WaitDelay reaps it after the kill.
// Every command ClawScan starts gets this boundary, so a canceled run cannot
// leave scanner or judge descendants running behind it.
func configureProcessCleanup(cmd *exec.Cmd) *processTreeCleanup {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	cleanup := &processTreeCleanup{}
	cmd.Cancel = func() error {
		return killProcessTree(cmd, cleanup)
	}
	cmd.WaitDelay = processReapGrace
	return cleanup
}

// attachProcessCleanup records the group id once the process exists. With
// Setpgid the child leads a new group whose id equals its pid.
func attachProcessCleanup(cmd *exec.Cmd, cleanup *processTreeCleanup) {
	if cleanup == nil || cmd.Process == nil {
		return
	}
	cleanup.pgid = cmd.Process.Pid
}

// releaseProcessCleanup has nothing to release on POSIX: process groups vanish
// with their last member and WaitDelay bounds the final reap.
func releaseProcessCleanup(cleanup *processTreeCleanup) {}

// killProcessTree terminates every process in the command's group. A negative
// pid addresses the group itself. ESRCH means the tree is already gone, which
// is the desired end state. The call is idempotent.
func killProcessTree(cmd *exec.Cmd, cleanup *processTreeCleanup) error {
	pgid := 0
	if cleanup != nil && cleanup.pgid != 0 {
		pgid = cleanup.pgid
	} else if cmd.Process != nil {
		pgid = cmd.Process.Pid
	}
	if pgid == 0 {
		return nil
	}
	err := syscall.Kill(-pgid, syscall.SIGKILL)
	if err == syscall.ESRCH {
		return nil
	}
	return err
}
