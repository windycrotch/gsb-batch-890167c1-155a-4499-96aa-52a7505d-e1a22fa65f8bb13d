//go:build windows

package executor

import (
	"os/exec"
	"syscall"
	"unsafe"
)

// configureProcessKill kills the whole process tree when the context expires.
//
// The previous implementation shelled out to "taskkill /F /T" inside Cancel.
// Spawning taskkill takes seconds on a loaded or AV-scanned machine, and Go's
// watchCtx serializes Cancel before it wakes Wait — so every timed-out
// command was stalled by the full taskkill latency, and the timeout did not
// bound the response (D-03b). The tree kill is now done in-process via the
// Toolhelp snapshot API: enumerate the shell's descendants first (parent-PID
// links stay recorded on children even after the parent dies), then kill the
// root and every descendant. This is fast (pure syscalls, no process spawn),
// so Cancel returns immediately and Wait is bounded by the deadline plus
// WaitDelay, which force-closes pipes still held by anything that escaped.
func configureProcessKill(c *exec.Cmd) {
	c.Cancel = func() error {
		killProcessTree(c)
		return nil
	}
}

// killProcessTree kills the shell and its whole descendant tree. Besides
// Cancel, runShell calls it after Wait when the deadline fired: if the shell
// exited early (it backgrounded the real work), Go's watchCtx hands off
// without ever calling Cancel, and the orphaned descendants must be swept
// explicitly (D-03b). Processes that detached into a new session (e.g.
// start-spawned and re-parented by the kernel) have no surviving parent-PID
// link and are deliberately left alone.
func killProcessTree(c *exec.Cmd) {
	if c.Process == nil {
		return
	}
	root := uint32(c.Process.Pid)
	// Snapshot descendants BEFORE killing the root: once the root is gone the
	// tree can no longer be walked by tools like taskkill /T, but the
	// parent-PID links recorded on the children remain visible to a Toolhelp
	// snapshot.
	descendants := descendantPIDs(root)
	_ = c.Process.Kill()
	for _, pid := range descendants {
		terminatePID(pid)
	}
}

var (
	kernel32             = syscall.NewLazyDLL("kernel32.dll")
	procCreateSnapshot   = kernel32.NewProc("CreateToolhelp32Snapshot")
	procProcess32First   = kernel32.NewProc("Process32FirstW")
	procProcess32Next    = kernel32.NewProc("Process32NextW")
	procOpenProcess      = kernel32.NewProc("OpenProcess")
	procTerminateProcess = kernel32.NewProc("TerminateProcess")
	procCloseHandle      = kernel32.NewProc("CloseHandle")
)

const (
	th32csSnapProcess = 0x00000002
	processTerminate  = 0x0001
	maxPath           = 260
)

// processEntry32 mirrors PROCESSENTRY32W.
type processEntry32 struct {
	dwSize              uint32
	cntUsage            uint32
	th32ProcessID       uint32
	th32DefaultHeapID   uintptr
	th32ModuleID        uint32
	cntThreads          uint32
	th32ParentProcessID uint32
	pcPriClassBase      int32
	dwFlags             uint32
	szExeFile           [maxPath]uint16
}

// descendantPIDs returns the PIDs of every descendant of root, discovered by
// walking a Toolhelp process snapshot. Children are reported before their
// own children; order does not matter to the caller. A snapshot failure
// yields nil — the caller still kills the root, and WaitDelay backstops the
// rest.
func descendantPIDs(root uint32) []uint32 {
	snapshot, _, err := procCreateSnapshot.Call(uintptr(th32csSnapProcess), 0)
	if snapshot == ^uintptr(0) { // INVALID_HANDLE_VALUE
		_ = err
		return nil
	}
	defer procCloseHandle.Call(snapshot)

	children := make(map[uint32][]uint32)
	var entry processEntry32
	entry.dwSize = uint32(unsafe.Sizeof(entry))
	ret, _, _ := procProcess32First.Call(snapshot, uintptr(unsafe.Pointer(&entry)))
	for ret != 0 {
		children[entry.th32ParentProcessID] = append(children[entry.th32ParentProcessID], entry.th32ProcessID)
		ret, _, _ = procProcess32Next.Call(snapshot, uintptr(unsafe.Pointer(&entry)))
	}

	var out []uint32
	queue := []uint32{root}
	for len(queue) > 0 {
		pid := queue[0]
		queue = queue[1:]
		for _, child := range children[pid] {
			out = append(out, child)
			queue = append(queue, child)
		}
	}
	return out
}

// terminatePID force-kills a single process by PID. Errors are ignored: the
// process may already have exited, and PID reuse within the millisecond
// window between snapshot and kill is accepted (same caveat as taskkill).
func terminatePID(pid uint32) {
	h, _, _ := procOpenProcess.Call(processTerminate, 0, uintptr(pid))
	if h == 0 {
		return
	}
	defer procCloseHandle.Call(h)
	procTerminateProcess.Call(h, 1)
}
