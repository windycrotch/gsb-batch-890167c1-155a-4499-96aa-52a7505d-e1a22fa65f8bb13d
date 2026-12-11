//go:build !windows

package runner

import "syscall"

func processIsAlive(pid int) bool {
	err := syscall.Kill(pid, 0)
	if err == syscall.ESRCH {
		return false
	}
	// nil means we may signal it; EPERM means it exists but is owned by
	// another user. Both prove the process is still present.
	return true
}
