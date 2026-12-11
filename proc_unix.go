//go:build !windows

package main

import "syscall"

// filterAlive returns the subset of pids that still exist. Signal 0 performs
// existence/permission checks without delivering a signal. Zombies count as
// alive, but the stream supervisor always Wait()s children (with WaitDelay
// as backstop), so reaped processes cannot linger as zombies.
func filterAlive(pids []int) []int {
	var alive []int
	for _, pid := range pids {
		err := syscall.Kill(pid, 0)
		if err == nil || err == syscall.EPERM {
			alive = append(alive, pid)
		}
	}
	return alive
}
