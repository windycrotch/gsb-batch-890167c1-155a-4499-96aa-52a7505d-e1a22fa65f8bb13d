//go:build unix

package dockertest

import (
	"errors"
	"syscall"
)

// pidProbe is kill(pid, 0): an existence check that sends no signal.
func pidProbe(pid int) error {
	return syscall.Kill(pid, 0)
}

// pidIsESRCH reports whether the probe failed because no such process exists.
func pidIsESRCH(err error) bool {
	return errors.Is(err, syscall.ESRCH)
}
