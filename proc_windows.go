//go:build windows

package main

import (
	"encoding/csv"
	"os/exec"
	"strconv"
	"strings"
)

// filterAlive returns the subset of pids that still exist. A single
// tasklist snapshot is parsed so callers checking many PIDs do not pay one
// process spawn per PID.
func filterAlive(pids []int) []int {
	out, err := exec.Command("tasklist", "/NH", "/FO", "CSV").Output()
	if err != nil {
		// If the snapshot cannot be taken, fail open: report everything as
		// alive so the caller keeps polling until the deadline.
		return append([]int(nil), pids...)
	}

	live := make(map[int]struct{})
	rows := csv.NewReader(strings.NewReader(string(out)))
	records, err := rows.ReadAll()
	if err == nil {
		for _, rec := range records {
			if len(rec) < 2 {
				continue
			}
			if pid, parseErr := strconv.Atoi(strings.TrimSpace(rec[1])); parseErr == nil {
				live[pid] = struct{}{}
			}
		}
	}

	var alive []int
	for _, pid := range pids {
		if _, ok := live[pid]; ok {
			alive = append(alive, pid)
		}
	}
	return alive
}
