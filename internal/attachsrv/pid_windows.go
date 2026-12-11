package attachsrv

import (
	"errors"

	"golang.org/x/sys/windows"
)

// pidProbe is the Windows equivalent of kill(pid, 0): opening a process
// handle with the least privilege that still answers existence. A handle
// open succeeds for a live process even when it is owned by another user
// (access is then denied only for higher access rights).
func pidProbe(pid int) error {
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return err
	}
	return windows.CloseHandle(h)
}

// pidIsESRCH classifies the Windows open failures that mean the pid does not
// name a running process. ERROR_ACCESS_DENIED is deliberately NOT here: it
// means the process exists but the handle was not granted.
func pidIsESRCH(err error) bool {
	var errno windows.Errno
	if errors.As(err, &errno) {
		return errno == windows.ERROR_INVALID_PARAMETER || errno == windows.ERROR_NOT_FOUND
	}
	return false
}
