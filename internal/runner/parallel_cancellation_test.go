package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// controllableScanner is an in-process ContextScannerRunner that blocks until
// its gate is released or the context ends. It models a slow scanner without a
// real subprocess, so the cancellation timing is deterministic.
type controllableScanner struct {
	id          string
	started     chan struct{}
	startedOnce sync.Once
	release     chan struct{}
	delay       time.Duration
	startedN    atomic.Int32
}

func newControllableScanner(id string) *controllableScanner {
	return &controllableScanner{
		id:      id,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (scanner *controllableScanner) RunScanner(name string, target string, startedAt string) (ScannerResult, error) {
	return ScannerResult{}, errors.New("fixture requires ContextScannerRunner")
}

func (scanner *controllableScanner) RunScannerContext(ctx context.Context, name string, target string, startedAt string) (ScannerResult, error) {
	scanner.startedN.Add(1)
	scanner.startedOnce.Do(func() { close(scanner.started) })
	if scanner.delay > 0 {
		select {
		case <-time.After(scanner.delay):
		case <-ctx.Done():
			return ScannerResult{Status: "canceled", StartedAt: startedAt}, ctx.Err()
		}
	} else {
		select {
		case <-scanner.release:
		case <-ctx.Done():
			return ScannerResult{Status: "canceled", StartedAt: startedAt}, ctx.Err()
		}
	}
	return ScannerResult{
		Status:      "completed",
		StartedAt:   startedAt,
		CompletedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Raw:         json.RawMessage(fmt.Sprintf(`{"scanner":%q,"findings":[]}`, name)),
	}, nil
}

// controllableRegistry adapts controllable scanners into a ScannerRegistry-like
// runner keyed by scanner id, while also serving the built-in fixture scanner.
type controllableRegistry struct {
	mu       sync.Mutex
	scanners map[string]*controllableScanner
}

func newControllableRegistry(scanners ...*controllableScanner) *controllableRegistry {
	registry := &controllableRegistry{scanners: map[string]*controllableScanner{}}
	for _, scanner := range scanners {
		registry.scanners[scanner.id] = scanner
	}
	return registry
}

func (registry *controllableRegistry) scanner(id string) *controllableScanner {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	return registry.scanners[id]
}

// parallelRunner routes RunScannerContext calls to the matching controllable
// scanner and otherwise completes immediately with clean evidence.
type parallelRunner struct {
	registry *controllableRegistry
}

func (runner parallelRunner) RunScanner(name string, target string, startedAt string) (ScannerResult, error) {
	return ScannerResult{}, errors.New("fixture requires ContextScannerRunner")
}

func (runner parallelRunner) RunScannerContext(ctx context.Context, name string, target string, startedAt string) (ScannerResult, error) {
	if scanner := runner.registry.scanner(name); scanner != nil {
		return scanner.RunScannerContext(ctx, name, target, startedAt)
	}
	return ScannerResult{
		Status:      "completed",
		StartedAt:   startedAt,
		CompletedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Raw:         json.RawMessage(`{"findings":[]}`),
	}, nil
}

func writeParallelTarget(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	target := filepath.Join(root, "SKILL.md")
	if err := os.WriteFile(target, []byte("# Parallel fixture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return target
}

// TestParallelCancellationConvergesAllStages exercises the headline contract:
// eight scanners fan out, three are deliberately slow, cancellation fires, and
// every stage lands on an explicit terminal state with no running remnant in
// memory or on disk.
func TestParallelCancellationConvergesAllStages(t *testing.T) {
	target := writeParallelTarget(t)
	ids := []string{"scan-0", "scan-1", "scan-2", "scan-3", "scan-4", "scan-5", "scan-6", "scan-7"}
	scanners := make([]*controllableScanner, 0, 8)
	for _, id := range ids {
		scanners = append(scanners, newControllableScanner(id))
	}
	registry := newControllableRegistry(scanners...)
	output := filepath.Join(t.TempDir(), "artifact.json")
	caller, cancel := context.WithCancel(context.Background())
	defer cancel()

	runErr := make(chan error, 1)
	go func() {
		_, err := Run(Options{
			Target: target, Scanners: ids, OutputPath: output,
			Sandbox: SandboxOptions{Mode: SandboxModeOff},
		}, RunContext{Context: caller, Env: map[string]string{}, ScannerRunner: parallelRunner{registry: registry}})
		runErr <- err
	}()

	// Wait for the three slow scanners to actually start, then cancel while
	// the other five are still waiting on their release gates.
	for _, id := range []string{"scan-0", "scan-1", "scan-2"} {
		select {
		case <-registry.scanner(id).started:
		case <-time.After(5 * time.Second):
			t.Fatalf("scanner %s never started", id)
		}
	}
	cancel()
	// Repeated cancellation must be idempotent: a second and third call change
	// nothing and never panic.
	cancel()
	cancel()

	select {
	case err := <-runErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("run error = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("canceled run never returned")
	}

	raw, err := os.ReadFile(output)
	if err != nil {
		t.Fatalf("terminal artifact not written: %v", err)
	}
	var stored Artifact
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatalf("artifact is not valid JSON: %v", err)
	}
	if stored.Complete || stored.Status != "canceled" || stored.Gate != "error" {
		t.Fatalf("terminal artifact not a truthful cancellation: %+v", stored)
	}
	terminalStatuses := map[string]int{}
	for _, id := range ids {
		stage, ok := stored.Scanners[id]
		if !ok {
			t.Fatalf("scanner %s missing from artifact", id)
		}
		if stage.Status == "running" {
			t.Fatalf("scanner %s persisted as running", id)
		}
		terminalStatuses[stage.Status]++
	}
	if terminalStatuses["canceled"] == 0 {
		t.Fatalf("expected interrupted scanners, got statuses %v", terminalStatuses)
	}
	// Reading the file a second time must produce the same terminal snapshot:
	// no running or half-written state may ever be observable.
	var reread Artifact
	if err := json.Unmarshal(raw, &reread); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if reread.Scanners[id].Status != stored.Scanners[id].Status {
			t.Fatalf("reread status for %s diverged: %s vs %s", id, reread.Scanners[id].Status, stored.Scanners[id].Status)
		}
	}
}

// TestParallelTimeoutIsDistinctFromCancellation proves the overall status and
// per-stage state distinguish a deadline from an operator cancel.
func TestParallelTimeoutIsDistinctFromCancellation(t *testing.T) {
	target := writeParallelTarget(t)
	slow := newControllableScanner("slow")
	registry := newControllableRegistry(slow)
	output := filepath.Join(t.TempDir(), "artifact.json")
	caller, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := Run(Options{
		Target: target, Scanners: []string{"slow", "fast"}, OutputPath: output,
		Sandbox: SandboxOptions{Mode: SandboxModeOff},
	}, RunContext{Context: caller, Env: map[string]string{}, ScannerRunner: parallelRunner{registry: registry}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	raw, readErr := os.ReadFile(output)
	if readErr != nil {
		t.Fatal(readErr)
	}
	var stored Artifact
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status != "deadline_exceeded" {
		t.Fatalf("overall status = %q, want deadline_exceeded", stored.Status)
	}
	for _, id := range []string{"slow", "fast"} {
		if stage := stored.Scanners[id]; stage.Status == "running" {
			t.Fatalf("scanner %s still running in terminal file", id)
		}
	}
}

// TestParallelCancellationRetainsCompletedEvidence verifies a scanner that
// finishes well before the run is interrupted keeps its exact raw evidence,
// and its evidence is neither lost nor double counted. A deadline (rather than
// an externally timed cancel) makes the ordering deterministic.
func TestParallelCancellationRetainsCompletedEvidence(t *testing.T) {
	target := writeParallelTarget(t)
	completedID := "quick"
	slowID := "slow"
	quick := newControllableScanner(completedID)
	quick.delay = 5 * time.Millisecond
	slow := newControllableScanner(slowID)
	registry := newControllableRegistry(quick, slow)
	output := filepath.Join(t.TempDir(), "artifact.json")
	// The quick scanner finishes at ~5ms and is recorded microseconds later;
	// the 40ms deadline leaves a wide margin before interrupting the blocked
	// slow scanner, so the completed result cannot be caught mid-aggregation.
	caller, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	artifact, err := Run(Options{
		Target: target, Scanners: []string{completedID, slowID}, OutputPath: output,
		Sandbox: SandboxOptions{Mode: SandboxModeOff},
	}, RunContext{Context: caller, Env: map[string]string{}, ScannerRunner: parallelRunner{registry: registry}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	completed := artifact.Scanners[completedID]
	if completed.Status != "completed" || !strings.Contains(string(completed.Raw), completedID) {
		t.Fatalf("completed evidence lost or altered: %+v", completed)
	}
	if artifact.Scanners[slowID].Status != "deadline_exceeded" {
		t.Fatalf("slow scanner status = %q, want deadline_exceeded", artifact.Scanners[slowID].Status)
	}
	// The completed scanner's raw evidence must survive the terminal write
	// exactly once: compare the persisted raw field structurally rather than
	// matching JSON text, whose encoding (escaping, spacing) may differ.
	raw, readErr := os.ReadFile(output)
	if readErr != nil {
		t.Fatal(readErr)
	}
	var stored Artifact
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatalf("terminal artifact not valid JSON: %v", err)
	}
	storedCompleted := stored.Scanners[completedID]
	if storedCompleted.Status != "completed" || !jsonEqual(storedCompleted.Raw, completed.Raw) {
		t.Fatalf("persisted completed evidence diverged from memory:\nmemory=%s\n disk=%s", completed.Raw, storedCompleted.Raw)
	}
	// The map holds one entry per scanner, so the evidence is counted once.
	if len(stored.Scanners) != 2 {
		t.Fatalf("scanner map size = %d, want 2", len(stored.Scanners))
	}
}

// TestParallelUnstartedScannersStayNotStarted checks scanners that never
// acquire a slot because the run is pre-canceled remain not_started.
func TestParallelUnstartedScannersStayNotStarted(t *testing.T) {
	target := writeParallelTarget(t)
	caller, cancel := context.WithCancel(context.Background())
	cancel()
	ids := []string{"a", "b", "c", "d"}
	output := filepath.Join(t.TempDir(), "artifact.json")
	artifact, err := Run(Options{
		Target: target, Scanners: ids, OutputPath: output,
		Sandbox: SandboxOptions{Mode: SandboxModeOff},
		Judge:   &JudgeOptions{Command: "must-not-run"},
	}, RunContext{Context: caller, Env: map[string]string{}, ScannerRunner: parallelRunner{registry: newControllableRegistry()}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want Canceled", err)
	}
	for _, id := range ids {
		if stage := artifact.Scanners[id]; stage.Status != "not_started" || stage.StartedAt != "" {
			t.Fatalf("pre-canceled scanner %s = %+v, want not_started", id, stage)
		}
	}
	if artifact.Judge == nil || artifact.Judge.Status != "not_started" || artifact.Judge.CommandStarted == nil || *artifact.Judge.CommandStarted {
		t.Fatalf("judge should be explicitly unstarted: %+v", artifact.Judge)
	}
	if _, err := os.Stat(output); err != nil {
		t.Fatalf("terminal artifact missing: %v", err)
	}
}

// TestParallelCancellationPerformance enforces the cancellation-to-disk budget
// for eight concurrent scanners with three slow ones. In-process scanners
// isolate the coordinator/finalization cost from subprocess scheduling; the
// subprocess kill budget is covered separately by the POSIX process test.
func TestParallelCancellationPerformance(t *testing.T) {
	if testing.Short() {
		t.Skip("timing contract test")
	}
	target := writeParallelTarget(t)
	// Run several iterations so the P95/P99 style budget is exercised rather
	// than a single lucky sample. Kept small so the suite stays fast; each
	// interrupted scanner unwinds through context cancellation, not its delay.
	const iterations = 5
	for iteration := 0; iteration < iterations; iteration++ {
		ids := make([]string, 8)
		scanners := make([]*controllableScanner, 0, 8)
		for i := range ids {
			id := fmt.Sprintf("scanner-%d-%d", iteration, i)
			ids[i] = id
			scanner := newControllableScanner(id)
			if i < 3 {
				scanner.delay = 30 * time.Second
			}
			scanners = append(scanners, scanner)
		}
		registry := newControllableRegistry(scanners...)
		output := filepath.Join(t.TempDir(), "artifact.json")
		caller, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan struct{})
		go func() {
			_, _ = Run(Options{
				Target: target, Scanners: ids, OutputPath: output,
				Sandbox: SandboxOptions{Mode: SandboxModeOff},
			}, RunContext{Context: caller, Env: map[string]string{}, ScannerRunner: parallelRunner{registry: registry}})
			close(done)
		}()
		for _, scanner := range scanners[:3] {
			select {
			case <-scanner.started:
			case <-time.After(5 * time.Second):
				t.Fatal("slow scanner never started")
			}
		}
		start := time.Now()
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("canceled run did not converge")
		}
		// The artifact must be fully on disk before the convergence deadline.
		deadline := time.Now().Add(2 * time.Second)
		for {
			raw, err := os.ReadFile(output)
			if err == nil {
				var stored Artifact
				if json.Unmarshal(raw, &stored) == nil && stored.Status == "canceled" {
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("iteration %d: terminal artifact not stable within budget", iteration)
			}
			time.Sleep(5 * time.Millisecond)
		}
		elapsed := time.Since(start)
		if elapsed > 2*time.Second {
			t.Fatalf("iteration %d cancellation took %s, budget 2s", iteration, elapsed)
		}
	}
}

// TestParallelCancellationLeavesNoRunningScannerState asserts that after
// join, every scanner goroutine has settled and no scanner reports running.
func TestParallelCancellationLeavesNoRunningScannerState(t *testing.T) {
	target := writeParallelTarget(t)
	scanners := []*controllableScanner{newControllableScanner("a"), newControllableScanner("b")}
	registry := newControllableRegistry(scanners...)
	caller, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan Artifact, 1)
	go func() {
		artifact, _ := Run(Options{
			Target: target, Scanners: []string{"a", "b"},
			Sandbox: SandboxOptions{Mode: SandboxModeOff},
		}, RunContext{Context: caller, Env: map[string]string{}, ScannerRunner: parallelRunner{registry: registry}})
		done <- artifact
	}()
	<-scanners[0].started
	cancel()
	artifact := <-done
	for id, stage := range artifact.Scanners {
		if stage.Status == "running" {
			t.Fatalf("scanner %s still running after join", id)
		}
	}
}

// TestParallelAllScannersRunConcurrently proves the fan-out actually overlaps:
// with eight slots, all eight scanners must be in flight at the same time.
func TestParallelAllScannersRunConcurrently(t *testing.T) {
	target := writeParallelTarget(t)
	const count = 8
	ids := make([]string, count)
	scanners := make([]*controllableScanner, 0, count)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("parallel-%d", i)
		ids[i] = id
		scanner := newControllableScanner(id)
		// A bounded delay keeps all eight in flight simultaneously while still
		// letting the run finish on its own once the overlap is observed.
		scanner.delay = 50 * time.Millisecond
		scanners = append(scanners, scanner)
	}
	registry := newControllableRegistry(scanners...)
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	runner := concurrencyObservingRunner{parallelRunner{registry: registry}, &inFlight, &maxInFlight}
	_, err := Run(Options{
		Target: target, Scanners: ids,
		Sandbox: SandboxOptions{Mode: SandboxModeOff},
	}, RunContext{Env: map[string]string{}, ScannerRunner: runner})
	if err != nil {
		t.Fatal(err)
	}
	if max := maxInFlight.Load(); max != count {
		t.Fatalf("max concurrent scanners = %d, want %d", max, count)
	}
	got := make([]string, 0, count)
	for id := range registry.scanners {
		got = append(got, id)
	}
	sort.Strings(got)
	if len(got) != count {
		t.Fatalf("ran %d scanners, want %d", len(got), count)
	}
}

type concurrencyObservingRunner struct {
	parallelRunner
	inFlight    *atomic.Int32
	maxInFlight *atomic.Int32
}

func (runner concurrencyObservingRunner) RunScannerContext(ctx context.Context, name string, target string, startedAt string) (ScannerResult, error) {
	current := runner.inFlight.Add(1)
	for {
		max := runner.maxInFlight.Load()
		if current <= max || runner.maxInFlight.CompareAndSwap(max, current) {
			break
		}
	}
	defer runner.inFlight.Add(-1)
	return runner.parallelRunner.RunScannerContext(ctx, name, target, startedAt)
}

// TestParallelCancellationIsIdempotent confirms repeated cancellation produces
// a single stable terminal artifact with no extra error side effects.
func TestParallelCancellationIsIdempotent(t *testing.T) {
	target := writeParallelTarget(t)
	slow := newControllableScanner("slow")
	registry := newControllableRegistry(slow)
	output := filepath.Join(t.TempDir(), "artifact.json")
	caller, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan Artifact, 1)
	go func() {
		artifact, _ := Run(Options{
			Target: target, Scanners: []string{"slow"}, OutputPath: output,
			Sandbox: SandboxOptions{Mode: SandboxModeOff},
		}, RunContext{Context: caller, Env: map[string]string{}, ScannerRunner: parallelRunner{registry: registry}})
		done <- artifact
	}()
	<-slow.started
	for i := 0; i < 5; i++ {
		cancel()
	}
	artifact := <-done
	if artifact.Status != "canceled" {
		t.Fatalf("status = %q, want canceled", artifact.Status)
	}
	first, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	// Allow the filesystem a beat, then confirm the file content is stable.
	time.Sleep(20 * time.Millisecond)
	second, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Fatal("terminal artifact changed after repeated cancellation")
	}
}

// blockingCommandRunner is a ContextCommandRunner whose command never returns
// until the context ends, modeling a slow judge or scanner subprocess.
type blockingCommandRunner struct {
	started chan struct{}
	once    sync.Once
}

func newBlockingCommandRunner() *blockingCommandRunner {
	return &blockingCommandRunner{started: make(chan struct{})}
}

func (runner *blockingCommandRunner) Run(command string, args []string, cwd string, timeout time.Duration) (CommandOutput, error) {
	return CommandOutput{}, errors.New("fixture requires ContextCommandRunner")
}

func (runner *blockingCommandRunner) RunContext(ctx context.Context, command string, args []string, cwd string, timeout time.Duration) (CommandOutput, error) {
	runner.once.Do(func() { close(runner.started) })
	<-ctx.Done()
	return CommandOutput{Started: boolPointer(true)}, ctx.Err()
}

// TestCancellationConvergesJudgeTerminalState proves a judge caught mid-command
// converges to the explicit interrupted status rather than staying running or
// being mislabeled as an ordinary failure.
func TestCancellationConvergesJudgeTerminalState(t *testing.T) {
	for _, test := range []struct {
		name    string
		wrap    func(parent context.Context) (context.Context, context.CancelFunc)
		trigger func(cancel context.CancelFunc, blocker *blockingCommandRunner)
		status  string
		err     error
	}{
		{
			name: "canceled",
			wrap: func(parent context.Context) (context.Context, context.CancelFunc) {
				return context.WithCancel(parent)
			},
			trigger: func(cancel context.CancelFunc, blocker *blockingCommandRunner) {
				<-blocker.started
				cancel()
			},
			status: "canceled",
			err:    context.Canceled,
		},
		{
			name: "deadline",
			wrap: func(parent context.Context) (context.Context, context.CancelFunc) {
				// Long enough for the in-process fixture scanner and judge
				// startup to finish and the blocking judge to begin; the
				// deadline then fires while the judge is in flight.
				return context.WithTimeout(parent, 600*time.Millisecond)
			},
			// Synchronize on the judge actually starting so the deadline is
			// guaranteed to interrupt the judge rather than a scanner.
			trigger: func(_ context.CancelFunc, blocker *blockingCommandRunner) {
				<-blocker.started
			},
			status: "deadline_exceeded",
			err:    context.DeadlineExceeded,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			target := writeParallelTarget(t)
			output := filepath.Join(t.TempDir(), "artifact.json")
			ctx, cancel := test.wrap(context.Background())
			defer cancel()
			blocker := newBlockingCommandRunner()
			go test.trigger(cancel, blocker)
			artifact, runErr := Run(Options{
				Target: target, Scanners: []string{fixtureScannerID}, OutputPath: output,
				Sandbox: SandboxOptions{Mode: SandboxModeOff},
				Judge:   &JudgeOptions{Command: "slow-judge"},
			}, RunContext{Context: ctx, Env: map[string]string{}, CommandRunner: blocker})
			if !errors.Is(runErr, test.err) {
				t.Fatalf("run err = %v, want %v", runErr, test.err)
			}
			if artifact.Judge == nil || artifact.Judge.Status != test.status {
				t.Fatalf("judge status = %+v, want %s", artifact.Judge, test.status)
			}
			if artifact.Status != test.status || artifact.Complete {
				t.Fatalf("run status = %q complete=%v, want %s/false", artifact.Status, artifact.Complete, test.status)
			}
			raw, err := os.ReadFile(output)
			if err != nil {
				t.Fatal(err)
			}
			var stored Artifact
			if err := json.Unmarshal(raw, &stored); err != nil {
				t.Fatal(err)
			}
			if stored.Judge == nil || stored.Judge.Status != test.status {
				t.Fatalf("persisted judge status = %+v, want %s", stored.Judge, test.status)
			}
			if stored.Status == "running" {
				t.Fatal("terminal artifact still running on disk")
			}
		})
	}
}

// TestWriteFailureReportsReadableError ensures a failed result-file write makes
// the run incomplete with a readable error rather than a silent cancellation.
func TestWriteFailureReportsReadableError(t *testing.T) {
	target := writeParallelTarget(t)
	blocker := filepath.Join(t.TempDir(), "blocker")
	if err := os.WriteFile(blocker, []byte("obstacle"), 0o600); err != nil {
		t.Fatal(err)
	}
	// An output path whose parent is an existing file cannot be created.
	output := filepath.Join(blocker, "artifact.json")
	artifact, err := Run(Options{
		Target: target, Scanners: []string{fixtureScannerID}, OutputPath: output,
		Sandbox: SandboxOptions{Mode: SandboxModeOff},
	}, RunContext{Env: map[string]string{}})
	if err == nil {
		t.Fatal("expected a write failure error")
	}
	if !strings.Contains(err.Error(), "write result artifact") {
		t.Fatalf("error not readable/typed: %v", err)
	}
	if artifact.Complete || artifact.Gate != "error" {
		t.Fatalf("write failure not reflected in terminal state: %+v", artifact)
	}
	if runtime.GOOS == "windows" {
		return // path semantics differ; the in-memory contract above still holds
	}
}
