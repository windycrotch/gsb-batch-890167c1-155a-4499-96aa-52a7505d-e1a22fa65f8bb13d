package main

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// consoleScrollbackLimit is the maximum number of console lines retained per
// managed process. It is deliberately unchanged from the original behaviour
// (2500 lines).
const consoleScrollbackLimit = 2500

// crashRestartLimit is the maximum number of automatic restarts after crashes
// for a single continuously desired running tenure.
const crashRestartLimit = 3

// stopGracePeriod is how long a graceful (TERM) stop is allowed before the
// whole process tree is force-killed.
const stopGracePeriod = 3 * time.Second

// removalTimeout bounds how long teardown waits for a generation to be reaped
// before giving up on bookkeeping (the OS kill is still issued).
const removalTimeout = 15 * time.Second

// ErrProcessRemoved is returned by start intents that race with configuration
// removal: once a server has been removed from the desired configuration it is
// terminal and must never be resurrected by a stale request.
var ErrProcessRemoved = errors.New("server has been removed from the configuration")

// isProcessDone reports whether an error originates from operating on a process
// that has already exited.
func isProcessDone(err error) bool {
	return errors.Is(err, os.ErrProcessDone)
}

// generation represents exactly one real child process of a managed Process.
// At most one generation is live for a Process at any time: a new generation is
// only spawned after the previous one has been waited on and cleared.
type generation struct {
	id            uint64
	cmd           *exec.Cmd
	reaped        chan struct{} // closed once the monitor has finished reaping this generation
	stopRequested atomic.Bool   // a stop/kill intent was issued for this generation
}

// Process defines a process running in octyne. All lifecycle mutations are
// serialised through lifeMu and every child generation is owned by exactly
// one monitor goroutine which captures the generation itself (never the shared
// Process.Command field), so stale monitors can never wait on or restart a
// newer generation.
type Process struct {
	ServerConfigMutex sync.RWMutex
	ServerConfig
	Name string

	// CommandMutex guards Command and Stdin pointers. Critical sections are
	// short; the monitor never holds this lock while waiting for a child.
	CommandMutex sync.RWMutex
	Command      *exec.Cmd
	Stdin        io.WriteCloser // Synchronised by CommandMutex.

	Online   atomic.Int32   // 0 for offline, 1 for online, 2 for failure
	Output   *io.PipeReader // Never change, don't need synchronisation.
	Input    *io.PipeWriter // Never change, don't need synchronisation.
	Crashes  atomic.Int32
	Uptime   atomic.Int64
	ToDelete atomic.Bool

	// lifeMu serialises lifecycle intents and generation transitions.
	lifeMu sync.Mutex
	genSeq uint64
	// current is the generation that has been spawned but not yet reaped,
	// or nil when no child exists.
	current *generation
	// wanted is the last effective desired running state: true after a START
	// intent (including crash-driven automatic restarts), false after a STOP /
	// KILL / configuration-removal intent.
	wanted bool
	// removing is set once the server disappeared from the configuration.
	// Removal is terminal: no new generation may be spawned afterwards.
	removing bool
	// restarts counts consecutive automatic crash restarts in the current
	// desired-running tenure.
	restarts int
	// removeDone is closed when the registry entry has been removed and the
	// console stream has been terminated.
	removeDone chan struct{}

	connector *Connector
	exposed   *ExposedProcess
}

// parseCommand splits a configured command line into an executable and
// arguments. It is a small quote-aware tokeniser: the historical implementation
// used strings.Split on spaces, which made quoted arguments (paths with spaces
// etc.) impossible. Plain commands such as "node server.js --port 3000" parse
// identically.
func parseCommand(command string) (string, []string) {
	var args []string
	var cur strings.Builder
	inQuotes := false
	hasToken := false
	flush := func() {
		if hasToken {
			args = append(args, cur.String())
			cur.Reset()
			hasToken = false
		}
	}
	for i := 0; i < len(command); i++ {
		ch := command[i]
		switch {
		case ch == '"':
			inQuotes = !inQuotes
			hasToken = true
		case (ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n') && !inQuotes:
			flush()
		default:
			cur.WriteByte(ch)
			hasToken = true
		}
	}
	flush()
	if len(args) == 0 {
		return "", nil
	}
	return args[0], args[1:]
}

// CreateProcess creates a managed process, registers it with the connector and
// starts it when the configuration enables it.
func CreateProcess(name string, config ServerConfig, connector *Connector) *Process {
	output, input := io.Pipe()
	process := &Process{
		Name:         name,
		ServerConfig: config,
		Output:       output,
		Input:        input,
		removeDone:   make(chan struct{}),
		connector:    connector,
	}
	// Register first so status reads and console subscribers can find the
	// process while it is starting. AddProcess also starts the single console
	// pump that owns this Process's output pipe.
	connector.AddProcess(process)
	if config.Enabled {
		_ = process.StartProcess(connector) // Start errors are reflected via Online=2.
	} else {
		process.Online.Store(0)
	}
	return process
}

// StartProcess is the START intent. It is idempotent and safe to call
// concurrently:
//   - when a healthy generation is already live, it is a no-op (no second child);
//   - when no generation exists, a new one is spawned synchronously and Online
//     is updated before return;
//   - when the previous generation is still exiting after a racing STOP, the
//     intent is recorded as wanted and the reap path spawns the successor once
//     the old child has been fully reaped, guaranteeing at most one child.
func (process *Process) StartProcess(connector *Connector) error {
	process.lifeMu.Lock()
	if process.removing {
		process.lifeMu.Unlock()
		return ErrProcessRemoved
	}
	process.wanted = true
	process.restarts = 0 // An explicit start begins a fresh restart budget.
	var err error
	if process.current == nil {
		err = process.spawnLocked(connector)
	}
	process.lifeMu.Unlock()
	return err
}

// requestStop records a stop intent and signals the current generation. It is
// idempotent: repeated clicks only re-signal the same generation.
func (process *Process) requestStop(hard bool) {
	process.lifeMu.Lock()
	if process.removing {
		process.lifeMu.Unlock()
		return
	}
	process.wanted = false
	g := process.current
	process.lifeMu.Unlock()
	if g == nil {
		return
	}
	g.stopRequested.Store(true)
	if hard {
		info.Println("Killing server " + process.Name)
		process.SendConsoleOutput("[Octyne] Killing server " + process.Name)
	} else {
		info.Println("Stopping server " + process.Name)
		process.SendConsoleOutput("[Octyne] Stopping server " + process.Name)
	}
	signalGeneration(g, hard)
	if !hard {
		// Escalate a graceful stop to a forced tree kill if the child does not
		// exit within the grace period.
		go func(g *generation) {
			select {
			case <-g.reaped:
				return
			case <-time.After(stopGracePeriod):
				g.stopRequested.Store(true)
				signalGeneration(g, true)
			}
		}(g)
	}
}

// StopProcess requests a graceful stop (SIGTERM on Unix; tree termination on
// platforms without POSIX signals).
func (process *Process) StopProcess() {
	process.requestStop(false)
}

// KillProcess force-stops the whole process tree.
func (process *Process) KillProcess() {
	process.requestStop(true)
}

// MarkRemoved marks the server as removed from the configuration and tears the
// current generation down. The registry entry is removed only after the child
// has been reaped (see finishRemoval), so the panel never lists a removed
// server as running and subscribers receive the terminal console signal.
func (process *Process) MarkRemoved(connector *Connector) {
	process.lifeMu.Lock()
	if process.removing {
		process.lifeMu.Unlock()
		return
	}
	process.removing = true
	process.wanted = false
	process.ToDelete.Store(true)
	if process.removeDone == nil {
		process.removeDone = make(chan struct{})
	}
	g := process.current
	process.lifeMu.Unlock()

	process.SendConsoleOutput("[Octyne] Server " + process.Name +
		" was removed from the configuration and is being stopped.")
	if g != nil {
		g.stopRequested.Store(true)
		signalGeneration(g, true)
		// The monitor reaping g performs finishRemoval. As a safety net in case
		// the monitor is not running, wait briefly and complete teardown.
		go func(g *generation) {
			select {
			case <-g.reaped:
			case <-time.After(removalTimeout):
				process.finishRemoval(connector)
			}
		}(g)
	} else {
		go process.finishRemoval(connector)
	}
}

// MonitorProcess is retained as a compatibility entry point. Every generation
// is now supervised automatically by the monitor started in spawnLocked; this
// call simply waits for the current generation to finish reaping. It never
// calls Cmd.Wait twice and never spawns a second supervisor.
func (process *Process) MonitorProcess(_ *Connector) error {
	process.lifeMu.Lock()
	g := process.current
	process.lifeMu.Unlock()
	if g == nil {
		return nil
	}
	<-g.reaped
	return nil
}

// SendCommand sends an input to stdin of the process.
func (process *Process) SendCommand(command string) {
	process.CommandMutex.RLock()
	defer process.CommandMutex.RUnlock()
	if process.Stdin != nil {
		_, _ = fmt.Fprintln(process.Stdin, command)
	}
}

// SendConsoleOutput injects an Octyne-generated line into the console pipe so
// that it is treated exactly like child output: capped in the scrollback and
// fanned out to subscribers. The write is asynchronous because the pipe is
// synchronous and the console pump is the sole reader.
func (process *Process) SendConsoleOutput(command string) {
	go func() {
		defer func() { _ = recover() }()
		_, _ = fmt.Fprintln(process.Input, command)
	}()
}

// spawnLocked creates and starts a new generation. The caller must hold
// lifeMu and must guarantee process.current == nil, !removing and wanted.
func (process *Process) spawnLocked(connector *Connector) error {
	name := process.Name
	process.ServerConfigMutex.RLock()
	commandLine := process.ServerConfig.Command
	directory := process.ServerConfig.Directory
	process.ServerConfigMutex.RUnlock()

	// Note: ServerConfig.Enabled only decides whether CreateProcess auto-starts
	// the child. An explicit StartProcess intent (HTTP START, crash restart)
	// always spawns, even for a server whose configuration has "enabled": false.
	cmdName, cmdArgs := parseCommand(commandLine)
	if cmdName == "" {
		err := fmt.Errorf("server %q has an empty command", name)
		log.Println("Failed to start server " + name + ": " + err.Error())
		process.Online.Store(2)
		return err
	}

	cmd := exec.Command(cmdName, cmdArgs...)
	cmd.Dir = directory
	configureManagedCommand(cmd)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		log.Println("Failed to create stdin pipe for server " + name + ": " + err.Error())
	}
	// stdout and stderr share the single console pipe owned for the Process's
	// whole lifetime; restarting a generation reuses it, which is what makes
	// history continuity (and no re-push) possible.
	cmd.Stdout = process.Input
	cmd.Stderr = process.Input

	if startErr := cmd.Start(); startErr != nil {
		log.Println("Failed to start server " + name + "! The following error occurred: " + startErr.Error())
		process.Online.Store(2)
		process.Uptime.Store(0)
		process.CommandMutex.Lock()
		process.Command = cmd
		process.Stdin = stdin
		process.CommandMutex.Unlock()
		process.SendConsoleOutput("[Octyne] Failed to start server " + name + ": " + startErr.Error())
		return startErr
	}

	process.genSeq++
	g := &generation{
		id:     process.genSeq,
		cmd:    cmd,
		reaped: make(chan struct{}),
	}
	process.current = g
	process.CommandMutex.Lock()
	process.Command = cmd
	process.Stdin = stdin
	process.CommandMutex.Unlock()

	process.Online.Store(1)
	process.Uptime.Store(time.Now().UnixNano())
	info.Println("Started server " + name + " with PID " + strconv.Itoa(cmd.Process.Pid))
	process.SendConsoleOutput("[Octyne] Started server " + name + " with PID " + strconv.Itoa(cmd.Process.Pid))
	go process.monitorGeneration(connector, g)
	return nil
}

// spawnAfterReap starts a successor after a generation was reaped, preserving
// the crash-restart budget. It is called by the monitor without holding lifeMu.
func (process *Process) spawnAfterReap(connector *Connector) {
	process.lifeMu.Lock()
	if process.removing || !process.wanted || process.current != nil {
		process.lifeMu.Unlock()
		return
	}
	_ = process.spawnLocked(connector)
	process.lifeMu.Unlock()
}

// monitorGeneration waits for exactly its own generation and converges the
// Process state machine once the child exits. There is one monitor per
// generation and it captures g, so restart races can never double-wait or
// misattribute an exit to a newer child.
func (process *Process) monitorGeneration(connector *Connector, g *generation) {
	defer func() {
		if r := recover(); r != nil {
			log.Println("Monitor panic for server "+process.Name+":", r)
		}
	}()

	waitErr := g.cmd.Wait()

	exitCode := -1
	if g.cmd.ProcessState != nil {
		exitCode = g.cmd.ProcessState.ExitCode()
	}
	cleanExit := g.cmd.ProcessState != nil && g.cmd.ProcessState.Success()
	intentionalStop := g.stopRequested.Load()

	process.lifeMu.Lock()
	if process.current == g {
		process.current = nil
	}
	removing := process.removing
	wanted := process.wanted
	restartBudgetLeft := process.restarts < crashRestartLimit
	process.lifeMu.Unlock()

	// The generation is fully reaped; release any waiter.
	defer close(g.reaped)

	switch {
	case removing:
		process.Online.Store(0)
		process.Uptime.Store(0)
		process.finishRemoval(connector)

	case intentionalStop && !wanted:
		// The last effective operation was STOP/KILL and no newer START raced.
		process.Online.Store(0)
		process.Uptime.Store(0)
		process.Crashes.Store(0)
		process.lifeMu.Lock()
		process.restarts = 0
		process.lifeMu.Unlock()
		info.Println("Server " + process.Name + " has stopped.")
		process.SendConsoleOutput("[Octyne] Server " + process.Name + " has stopped.")

	case intentionalStop && wanted:
		// STOP and START interleaved: the stop superseded the old generation
		// but the last effective intent is START, so converge to a fresh child.
		process.Online.Store(0)
		process.Uptime.Store(0)
		process.spawnAfterReap(connector)

	case cleanExit || exitCode == 130 || exitCode == 143:
		// The child exited successfully or due to SIGINT/SIGTERM outside an
		// Octyne stop intent. Historical behaviour: mark offline, do not restart.
		process.Online.Store(0)
		process.Uptime.Store(0)
		process.Crashes.Store(0)
		process.lifeMu.Lock()
		process.restarts = 0
		process.lifeMu.Unlock()
		info.Println("Server " + process.Name + " has stopped.")
		process.SendConsoleOutput("[Octyne] Server " + process.Name + " has stopped.")

	default:
		// Unexpected exit = crash.
		process.Online.Store(2)
		process.Uptime.Store(0)
		crashes := process.Crashes.Add(1)
		process.lifeMu.Lock()
		process.restarts++
		attempt := process.restarts
		canRestart := wanted && !removing && restartBudgetLeft
		process.lifeMu.Unlock()

		process.SendConsoleOutput("[Octyne] Server " + process.Name + " has crashed! (exit code " +
			strconv.Itoa(exitCode) + ", crash #" + strconv.Itoa(int(crashes)) + ")")
		info.Println("Server "+process.Name+" has crashed! exit code:", exitCode, "wait error:", waitErr)
		if canRestart {
			process.SendConsoleOutput("[Octyne] Restarting server " + process.Name +
				" (attempt " + strconv.Itoa(attempt) + "/" + strconv.Itoa(crashRestartLimit) + ").")
			// Small exponential-ish backoff keeps a crash-looping command from
			// spinning CPU and churning PIDs; tests only wait for convergence.
			backoff := time.Duration(attempt) * 100 * time.Millisecond
			if backoff > 500*time.Millisecond {
				backoff = 500 * time.Millisecond
			}
			time.Sleep(backoff)
			process.spawnAfterReap(connector)
		} else {
			process.SendConsoleOutput("[Octyne] Server " + process.Name +
				" crashed repeatedly and automatic restart is disabled.")
		}
	}
}

// finishRemoval unregisters the Process from the connector using a
// compare-and-delete on the exact ExposedProcess instance, then terminates the
// console stream so subscribers receive the explicit end signal. A stale
// teardown (e.g. an old generation of a name that was removed and re-added)
// must never delete a newer registry entry.
func (process *Process) finishRemoval(connector *Connector) {
	ep := process.exposed
	if ep != nil && connector != nil {
		connector.removeExposedIfSame(ep)
		ep.closeConsole()
	}
	process.lifeMu.Lock()
	done := process.removeDone
	process.lifeMu.Unlock()
	if done != nil {
		select {
		case <-done:
		default:
			close(done)
		}
	}
}

// waitRemoved blocks until the process has been fully removed from the
// registry and its console terminated. Primarily useful for tests and
// graceful shutdown.
func (process *Process) waitRemoved(timeout time.Duration) bool {
	if process.removeDone == nil {
		return true
	}
	select {
	case <-process.removeDone:
		return true
	case <-time.After(timeout):
		return false
	}
}
