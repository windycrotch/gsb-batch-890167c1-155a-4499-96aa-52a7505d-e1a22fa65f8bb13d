//go:build !windows

package main

import (
	"bufio"
	"os"
	"strconv"
	"strings"
)

// residentBytes returns the current process resident set size in bytes by
// reading VmRSS from /proc/self/status (Linux containers/CI). Returns 0 when
// unavailable.
func residentBytes() uint64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kb, err := strconv.ParseUint(fields[1], 10, 64)
				if err == nil {
					return kb * 1024
				}
			}
		}
	}
	return 0
}
