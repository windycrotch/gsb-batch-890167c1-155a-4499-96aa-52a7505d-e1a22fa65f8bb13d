//go:build unix

package attachsrv

import (
	"errors"
	"syscall"
)

// pidProbe performs the kernel's process-existence check without delivering
// a signal: kill(pid, 0).
func pidProbe(pid int) error {
	return syscall.Kill(pid, 0)
}

// pidIsESRCH reports whether the probe failed because no such process exists.
func pidIsESRCH(err error) bool {
	return errors.Is(err, syscall.ESRCH)
}
