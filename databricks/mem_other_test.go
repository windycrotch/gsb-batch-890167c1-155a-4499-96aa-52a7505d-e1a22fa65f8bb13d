//go:build !windows

package databricks

import "runtime"

// processWorkingSetBytes is a portable fallback used outside Windows. The
// memory budget test uses runtime MemStats heap growth on those platforms.
func processWorkingSetBytes() uint64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.Sys
}
