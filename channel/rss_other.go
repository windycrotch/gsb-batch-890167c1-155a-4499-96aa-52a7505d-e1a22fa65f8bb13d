//go:build !windows

package channel

import (
	"os"
	"strconv"
	"strings"
)

// CurrentResidentBytes returns the resident set size in bytes by reading
// /proc/self/statm (size, resident, shared pages). It returns 0 when the
// platform does not expose /proc.
func CurrentResidentBytes() uint64 {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0
	}
	residentPages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	pageSize := uint64(os.Getpagesize())
	if pageSize == 0 {
		pageSize = 4096
	}
	return residentPages * pageSize
}
