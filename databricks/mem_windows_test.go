//go:build windows

package databricks

import (
	"syscall"
	"unsafe"
)

var (
	psapiDLL                 = syscall.NewLazyDLL("psapi.dll")
	procGetProcessMemoryInfo = psapiDLL.NewProc("GetProcessMemoryInfo")
	kernel32DLL              = syscall.NewLazyDLL("kernel32.dll")
	procGetCurrentProcess    = kernel32DLL.NewProc("GetCurrentProcess")
)

type processMemoryCounters struct {
	Cb                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
}

// processWorkingSetBytes returns the current resident set (working set) size
// of the test process via the Windows PSAPI. Returns 0 if the call fails.
func processWorkingSetBytes() uint64 {
	var pmc processMemoryCounters
	pmc.Cb = uint32(unsafe.Sizeof(pmc))
	current, _, _ := procGetCurrentProcess.Call()
	ret, _, _ := procGetProcessMemoryInfo.Call(
		current,
		uintptr(unsafe.Pointer(&pmc)),
		uintptr(pmc.Cb),
	)
	if ret == 0 {
		return 0
	}
	return uint64(pmc.WorkingSetSize)
}
