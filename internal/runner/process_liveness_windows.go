//go:build windows

package runner

import "syscall"

const processQueryLimitedInformation = 0x00001000

var procWaitForSingleObject = kernel32.NewProc("WaitForSingleObject")

// processIsAlive opens the process with a limited query right and inspects its
// wait state. A failed open or a signaled handle both mean it is gone.
func processIsAlive(pid int) bool {
	handle, _, _ := procOpenProcess.Call(processQueryLimitedInformation, 0, uintptr(pid))
	if handle == 0 {
		return false
	}
	defer syscall.CloseHandle(syscall.Handle(handle))
	const waitTimeout = 0
	status, _, _ := procWaitForSingleObject.Call(handle, waitTimeout)
	// WAIT_OBJECT_0 (0x0) means the process terminated; WAIT_TIMEOUT (0x102)
	// means it is still running.
	return status == 0x102
}
