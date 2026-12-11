//go:build windows

package runner

import (
	"os/exec"
	"syscall"
	"unsafe"
)

// Windows has no SIGKILL-equivalent that follows child descendants. A Job
// Object with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE owns the whole command tree:
// terminating the job kills every descendant at once, and the kernel closes
// the job (and kills survivors) if this process itself exits unexpectedly.
// That makes the no-orphan guarantee independent of userspace reaping.

const (
	jobObjectExtendedLimitInfoClass = 9
	jobObjectLimitKillOnJobClose    = 0x00002000
	createSuspended                 = 0x00000004
	processAllAccess                = 0x001FFFFF
)

type jobObjectBasicLimitInformation struct {
	PerProcessUserTimeLimit int64
	PerJobUserTimeLimit     int64
	LimitFlags              uint32
	MinimumWorkingSetSize   uintptr
	MaximumWorkingSetSize   uintptr
	ActiveProcessLimit      uint32
	Affinity                uintptr
	PriorityClass           uint32
	SchedulingClass         uint32
}

type jobObjectExtendedLimitInformation struct {
	BasicLimitInformation jobObjectBasicLimitInformation
	IoInfo                [2]uint64
	ProcessMemoryLimit    uintptr
	JobMemoryLimit        uintptr
	PeakProcessMemoryUsed uintptr
	PeakJobMemoryUsed     uintptr
}

var (
	kernel32               = syscall.NewLazyDLL("kernel32.dll")
	ntdll                  = syscall.NewLazyDLL("ntdll.dll")
	procCreateJobObject    = kernel32.NewProc("CreateJobObjectW")
	procSetInformationJob  = kernel32.NewProc("SetInformationJobObject")
	procAssignProcessToJob = kernel32.NewProc("AssignProcessToJobObject")
	procTerminateJobObject = kernel32.NewProc("TerminateJobObject")
	procOpenProcess        = kernel32.NewProc("OpenProcess")
	procNtResumeProcess    = ntdll.NewProc("NtResumeProcess")
)

// processTreeCleanup is the per-command platform handle. On Windows it is the
// Job Object owning the command's descendant processes.
type processTreeCleanup struct {
	job *jobHandle
}

type jobHandle struct {
	handle syscall.Handle
}

func newKillOnCloseJob() (*jobHandle, error) {
	handle, _, lastErr := procCreateJobObject.Call(0, 0)
	if handle == 0 {
		return nil, lastErr
	}
	info := jobObjectExtendedLimitInformation{}
	info.BasicLimitInformation.LimitFlags = jobObjectLimitKillOnJobClose
	ret, _, lastErr := procSetInformationJob.Call(
		handle,
		jobObjectExtendedLimitInfoClass,
		uintptr(unsafe.Pointer(&info)),
		unsafe.Sizeof(info),
	)
	if ret == 0 {
		syscall.CloseHandle(syscall.Handle(handle))
		return nil, lastErr
	}
	return &jobHandle{handle: syscall.Handle(handle)}, nil
}

func (job *jobHandle) assign(process syscall.Handle) error {
	ret, _, lastErr := procAssignProcessToJob.Call(uintptr(job.handle), uintptr(process))
	if ret == 0 {
		return lastErr
	}
	return nil
}

func (job *jobHandle) terminate() {
	if job == nil || job.handle == 0 {
		return
	}
	// Exit code 1 mirrors a forced termination; callers never read it.
	procTerminateJobObject.Call(uintptr(job.handle), 1)
}

func (job *jobHandle) close() {
	if job == nil || job.handle == 0 {
		return
	}
	// With KILL_ON_JOB_CLOSE, closing also reaps anything still alive.
	syscall.CloseHandle(job.handle)
	job.handle = 0
}

// openProcessHandle re-opens the started child by pid because os.Process hides
// its underlying handle. The returned handle must be closed by the caller.
func openProcessHandle(pid int) (syscall.Handle, error) {
	handle, _, lastErr := procOpenProcess.Call(processAllAccess, 0, uintptr(pid))
	if handle == 0 {
		return 0, lastErr
	}
	return syscall.Handle(handle), nil
}

// configureProcessCleanup gives the command a kill-on-close Job Object and
// creates its process suspended so attachProcessCleanup can assign it before
// any scanner code runs. A nil result means job setup failed; the caller keeps
// Go's direct-child cancellation behavior.
func configureProcessCleanup(cmd *exec.Cmd) *processTreeCleanup {
	job, err := newKillOnCloseJob()
	if err != nil {
		return nil
	}
	cleanup := &processTreeCleanup{job: job}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= createSuspended
	cmd.Cancel = func() error {
		// When assignment succeeded, terminating the job kills the whole
		// descendant tree. If the job was detached after an assignment failure,
		// fall back to terminating the direct child so cancellation still works.
		if cleanup.job != nil {
			cleanup.job.terminate()
			return nil
		}
		if cmd.Process != nil {
			return cmd.Process.Kill()
		}
		return nil
	}
	cmd.WaitDelay = processReapGrace
	return cleanup
}

// attachProcessCleanup assigns the started process to its job and releases it
// to run. It must be called immediately after a successful cmd.Start.
func attachProcessCleanup(cmd *exec.Cmd, cleanup *processTreeCleanup) {
	if cleanup == nil || cleanup.job == nil || cmd.Process == nil {
		return
	}
	handle, err := openProcessHandle(cmd.Process.Pid)
	if err != nil {
		cleanup.job.close()
		cleanup.job = nil
		return
	}
	defer syscall.CloseHandle(handle)
	if err := cleanup.job.assign(handle); err != nil {
		// Resume regardless so a failed assignment cannot leave a suspended
		// orphan; closing the job keeps kill-on-close semantics either way.
		procNtResumeProcess.Call(uintptr(handle))
		cleanup.job.close()
		cleanup.job = nil
		return
	}
	procNtResumeProcess.Call(uintptr(handle))
}

// releaseProcessCleanup closes the job handle after Wait. Kill-on-close means
// any straggler is reaped here even if cancellation never fired.
func releaseProcessCleanup(cleanup *processTreeCleanup) {
	if cleanup == nil {
		return
	}
	cleanup.job.close()
	cleanup.job = nil
}

// killProcessTree terminates the whole job when one is bound. It is idempotent:
// a second call finds an already-closed handle and does nothing.
func killProcessTree(cmd *exec.Cmd, cleanup *processTreeCleanup) error {
	if cleanup != nil && cleanup.job != nil {
		cleanup.job.terminate()
		return nil
	}
	if cmd.Process == nil {
		return nil
	}
	return cmd.Process.Kill()
}
