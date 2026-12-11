package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"
)

type ContextCommandRunner interface {
	RunContext(context.Context, string, []string, string, time.Duration) (CommandOutput, error)
}

type ContextScannerRunner interface {
	RunScannerContext(context.Context, string, string, string) (ScannerResult, error)
}

func workContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

type boundCommandRunner struct {
	ctx       context.Context
	runner    CommandRunner
	mu        sync.Mutex
	failure   error
	attempted bool
}

// processCleanupStatus reports how child process cleanup is guaranteed.
const (
	// processCleanupTreeTerminated means the runner owns a kill boundary
	// (POSIX process group or Windows Job Object) that reaps the whole tree.
	processCleanupTreeTerminated = "tree_terminated"
	// processCleanupUnknown means no in-process boundary can prove descendant
	// cleanup: the Docker client or an injected runner leaves it to a
	// supervisor, or a legacy callback cannot be canceled mid-flight.
	processCleanupUnknown = "unknown"
)

// processCleanupForRunner names the cleanup guarantee a command runner
// provides. The default host runner configures a real process-tree boundary;
// the Docker client delegates container lifecycle to an external supervisor,
// and injected test runners make no claim.
func processCleanupForRunner(runner CommandRunner) string {
	switch runner.(type) {
	case defaultCommandRunner, *defaultCommandRunner:
		return processCleanupTreeTerminated
	default:
		return processCleanupUnknown
	}
}

func (runner *boundCommandRunner) Run(command string, args []string, cwd string, timeout time.Duration) (CommandOutput, error) {
	if err := runner.ctx.Err(); err != nil {
		runner.markFailure(err)
		return CommandOutput{Started: boolPointer(false)}, err
	}
	if deadline, ok := runner.ctx.Deadline(); ok && (timeout <= 0 || time.Until(deadline) < timeout) {
		timeout = time.Until(deadline)
	}
	var output CommandOutput
	var err error
	runner.setAttempted()
	if contextual, ok := runner.runner.(ContextCommandRunner); ok {
		output, err = contextual.RunContext(runner.ctx, command, args, cwd, timeout)
	} else {
		if runner.ctx.Done() != nil {
			err = errors.New("cancelable work requires a ContextCommandRunner")
			runner.markFailure(err)
			return CommandOutput{Started: boolPointer(false)}, err
		}
		output, err = runner.runner.Run(command, args, cwd, timeout)
	}
	if callerErr := runner.ctx.Err(); callerErr != nil {
		err = errors.Join(callerErr, err)
		output.ExitCode = nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, exec.ErrWaitDelay) {
		runner.markFailure(err)
		output.ExitCode = nil
	}
	return output, err
}

func (runner *boundCommandRunner) RunContext(ctx context.Context, command string, args []string, cwd string, timeout time.Duration) (CommandOutput, error) {
	bound := &boundCommandRunner{ctx: ctx, runner: runner.runner}
	output, err := bound.Run(command, args, cwd, timeout)
	if bound.attempted {
		runner.setAttempted()
	}
	if bound.failure != nil {
		runner.markFailure(bound.failure)
	}
	return output, err
}

func (runner *boundCommandRunner) markFailure(err error) {
	runner.mu.Lock()
	defer runner.mu.Unlock()
	runner.failure = errors.Join(runner.failure, err)
	runner.attempted = true
}

// failureSnapshot reads the accumulated command failure under the lock so
// concurrent scanner goroutines cannot race the writers in markFailure.
func (runner *boundCommandRunner) failureSnapshot() error {
	runner.mu.Lock()
	defer runner.mu.Unlock()
	return runner.failure
}

func (runner *boundCommandRunner) setAttempted() {
	runner.mu.Lock()
	defer runner.mu.Unlock()
	runner.attempted = true
}

func boolPointer(value bool) *bool { return &value }

func pendingArtifact(opts Options, startedAt string, env map[string]string) Artifact {
	artifact := NewArtifact(opts, "", startedAt, "", env)
	artifact.Status = "running"
	for _, scanner := range opts.Scanners {
		artifact.Scanners[scanner] = ScannerResult{Status: "not_started"}
	}
	if opts.Judge != nil {
		artifact.Judge = &JudgeResult{Status: "not_started", CommandStarted: boolPointer(false)}
	}
	if opts.Overview != nil {
		artifact.Overview = &OverviewResult{Status: "not_started", CommandStarted: boolPointer(false)}
	}
	return artifact
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (reader contextReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.reader.Read(buffer)
}

func readContextFile(ctx context.Context, path string) ([]byte, error) {
	ctx = workContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("refusing non-regular input: %s", path)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(contextReader{ctx: ctx, reader: file})
}

func finishArtifact(artifact *Artifact, opts Options, ctx context.Context, now func() time.Time, runErr *error) {
	*runErr = errors.Join(*runErr, ctx.Err())
	// Convergence guard: no terminal artifact may ever carry a running or
	// half-started stage. Anything still in flight when finalization begins is
	// reconciled to the explicit terminal state its context dictates.
	terminalErr := *runErr
	canceled := errors.Is(terminalErr, context.Canceled)
	deadlineExceeded := errors.Is(terminalErr, context.DeadlineExceeded)
	for scanner, result := range artifact.Scanners {
		if result.Status != "running" && result.Status != "failed" {
			continue
		}
		// A stage that failed (or was still running) while the run itself is
		// being interrupted is an interrupted stage, not an operational
		// failure: the operator canceled the whole run. Genuinely failed
		// stages of an otherwise intact run keep "failed".
		if (canceled || deadlineExceeded) && result.Status == "failed" {
			result.Status = interruptedStatus(canceled, deadlineExceeded)
			if result.Error == "" {
				result.Error = "scanner interrupted before completion"
			}
			artifact.Scanners[scanner] = result
			continue
		}
		if result.Status == "running" {
			result.CompletedAt = now().UTC().Format(time.RFC3339Nano)
			result.Status = interruptedStatus(canceled, deadlineExceeded)
			if result.Error == "" {
				result.Error = "scanner did not finish"
			}
			artifact.Scanners[scanner] = result
		}
	}
	if artifact.Judge != nil && artifact.Judge.Status == "running" {
		artifact.Judge.Status = interruptedStatus(canceled, deadlineExceeded)
		if artifact.Judge.Error == "" {
			artifact.Judge.Error = "judge interrupted before completion"
		}
	}
	if artifact.Overview != nil && artifact.Overview.Status == "running" {
		artifact.Overview.Status = interruptedStatus(canceled, deadlineExceeded)
		if artifact.Overview.Error == "" {
			artifact.Overview.Error = "overview interrupted before completion"
		}
	}
	artifact.Gate = "pass"
	artifact.GateRules = []FiredGateRule{}
	evaluateGate(artifact, opts)
	artifact.Status = "completed"
	artifact.Complete = terminalErr == nil
	for scanner, result := range artifact.Scanners {
		adjudicatedPartial := usablePartialScanner(scanner, result) && artifact.Judge != nil && artifact.Judge.Status == "completed"
		if result.Status != "completed" && result.Status != "skipped" && !adjudicatedPartial {
			artifact.Complete = false
		}
	}
	if artifact.Judge != nil && artifact.Judge.Status != "completed" {
		artifact.Complete = false
	}
	if !artifact.Complete {
		artifact.Status = "failed"
		artifact.Gate = "error"
	}
	// The overall run status distinguishes the two interruption kinds from an
	// ordinary operational failure. Deadline takes precedence when both are
	// present: a deadline that fired is itself a form of cancellation with the
	// stricter contract.
	if deadlineExceeded {
		artifact.Status = "deadline_exceeded"
	} else if canceled {
		artifact.Status = "canceled"
	}
	if terminalErr != nil {
		artifact.Error = terminalErr.Error()
	}
	artifact.CompletedAt = now().UTC().Format(time.RFC3339Nano)
	if opts.OutputPath != "" {
		outputErr := WriteRunTargetsResultBundle(opts.OutputPath, RunTargetsResult{Single: artifact})
		if outputErr != nil {
			// A result file that cannot be written is an operational error: the
			// run is incomplete, the gate becomes error, and the returned error
			// carries a readable reason. An interrupted run still truthfully
			// keeps its canceled / deadline_exceeded status rather than having
			// the write failure rewrite why the run ended.
			*runErr = errors.Join(terminalErr, fmt.Errorf("write result artifact: %w", outputErr))
			artifact.Complete = false
			if artifact.Status == "completed" || artifact.Status == "" {
				artifact.Status = "failed"
			}
			artifact.Gate = "error"
			artifact.Error = (*runErr).Error()
			return
		}
		*runErr = terminalErr
	}
}

// interruptedStatus names the terminal status for a stage caught mid-flight.
func interruptedStatus(canceled, deadlineExceeded bool) string {
	switch {
	case deadlineExceeded:
		return "deadline_exceeded"
	case canceled:
		return "canceled"
	default:
		return "failed"
	}
}

func (result RunTargetsResult) OperationalError() error {
	if result.Single != nil && result.Single.Status != "" && !result.Single.Complete {
		return errors.New("scan incomplete: " + result.Single.Status)
	}
	if result.Batch != nil {
		if len(result.Batch.Errors) > 0 {
			return errors.New("profile batch incomplete")
		}
		for _, artifact := range result.Batch.Runs {
			if artifact.Status != "" && !artifact.Complete {
				return errors.New("scan batch incomplete")
			}
		}
	}
	return nil
}

func checkpointArtifact(opts Options, artifact *Artifact, ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if opts.OutputPath == "" {
		return nil
	}
	if err := artifact.outputSafety.validateWrite(opts.OutputPath); err != nil {
		return err
	}
	return WriteJSONFile(outputBundleSpecFor(opts.OutputPath).ArtifactPath, artifact)
}
