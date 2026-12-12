//go:build windows

package channel

import (
	"syscall"
	"unsafe"
)

// processMemoryCounters is the subset of the Win32 PROCESS_MEMORY_COUNTERS
// layout needed for the working-set (resident memory) measurement.
type processMemoryCounters struct {
	CB                         uint32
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

var (
	psapiDLL                 = syscall.NewLazyDLL("psapi.dll")
	procGetProcessMemoryInfo = psapiDLL.NewProc("GetProcessMemoryInfo")
)

// CurrentResidentBytes returns the process working set (RSS) in bytes via the
// Win32 GetProcessMemoryInfo API. It returns 0 if the API call fails.
func CurrentResidentBytes() uint64 {
	var counters processMemoryCounters
	counters.CB = uint32(unsafe.Sizeof(counters))
	// GetCurrentProcess() returns the pseudo-handle (HANDLE)-1.
	handle := uintptr(^uintptr(0))
	r1, _, _ := procGetProcessMemoryInfo.Call(
		handle,
		uintptr(unsafe.Pointer(&counters)),
		uintptr(counters.CB),
	)
	if r1 == 0 {
		return 0
	}
	return uint64(counters.WorkingSetSize)
}
