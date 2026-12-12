//go:build windows

package main

import (
	"syscall"
	"unsafe"
)

// processMemoryCounters mirrors the Win32 PROCESS_MEMORY_COUNTERS layout.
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

// residentBytes returns the current process working set (resident memory) in
// bytes via GetProcessMemoryInfo. It returns 0 if the API is unavailable.
func residentBytes() uint64 {
	var counters processMemoryCounters
	counters.CB = uint32(unsafe.Sizeof(counters))

	psapi := syscall.NewLazyDLL("psapi.dll")
	if proc := psapi.NewProc("GetProcessMemoryInfo"); proc.Find() == nil {
		r1, _, _ := proc.Call(^uintptr(0), uintptr(unsafe.Pointer(&counters)), uintptr(counters.CB))
		if r1 != 0 {
			return uint64(counters.WorkingSetSize)
		}
	}

	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	if proc := kernel32.NewProc("K32GetProcessMemoryInfo"); proc.Find() == nil {
		r1, _, _ := proc.Call(^uintptr(0), uintptr(unsafe.Pointer(&counters)), uintptr(counters.CB))
		if r1 != 0 {
			return uint64(counters.WorkingSetSize)
		}
	}
	return 0
}
