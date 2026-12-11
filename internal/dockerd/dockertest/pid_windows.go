package dockertest

import (
	"errors"

	"golang.org/x/sys/windows"
)

// pidProbe is the Windows equivalent of kill(pid, 0): open a least-privilege
// process handle to test existence.
func pidProbe(pid int) error {
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return err
	}
	return windows.CloseHandle(h)
}

// pidIsESRCH classifies open failures that mean the pid is gone. Access
// denied means the process exists but the handle was not granted.
func pidIsESRCH(err error) bool {
	var errno windows.Errno
	if errors.As(err, &errno) {
		return errno == windows.ERROR_INVALID_PARAMETER || errno == windows.ERROR_NOT_FOUND
	}
	return false
}
