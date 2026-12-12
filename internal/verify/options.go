// Package verify implements the repeatable acceptance scenarios for the
// idempotent packaging trigger:
//
//   - concurrency: 20 triggers for one input within 200ms -> exactly one real
//     packaging command execution; every call returns successfully within
//     300ms; the run re-arms afterwards;
//   - latency: the trigger endpoint under 50 concurrency meets P95 <= 200ms
//     and P99 <= 500ms;
//   - failure recovery: a failing packaging command is attempted exactly once
//     (no retry loop), its origin record and lock are cleaned up, and the
//     next trigger starts a fresh successful run;
//   - cleanup boundary: token compare-and-delete removes only the record owned
//     by the finishing run, never a newer address written by a later run, on
//     both the in-memory store and a real Redis-protocol server (miniredis)
//     exercising the production Lua scripts.
//
// All scenarios drive the real HTTP router, the real trigger service, the
// real queue worker, the real PackageRunner lifecycle and a real helper
// process for the packaging command. Nothing is stubbed at the trigger,
// dedup, execution or cleanup boundary.
package verify

import (
	"context"
	"fmt"
	"os"
	"time"
)

// Options tunes the verification run. Zero values are replaced by
// DefaultOptions.
type Options struct {
	// HelperBin is an optional prebuilt pack-helper binary. When empty the
	// harness builds ./cmd/pack-helper from the repository root with the Go
	// toolchain.
	HelperBin string

	// TempDir is the parent directory for artifacts. Empty uses os.TempDir.
	TempDir string

	// KeepArtifacts keeps the temporary artifact directory after the run.
	KeepArtifacts bool

	// BurstN is the number of concurrent triggers in the burst scenario.
	BurstN int

	// BurstWindow is the maximum allowed spread of request start offsets.
	BurstWindow time.Duration

	// CallMaxLatency is the per-call return limit for the burst scenario.
	CallMaxLatency time.Duration

	// JobSleep is the simulated packaging duration for the burst helper.
	JobSleep time.Duration

	// Concurrency is the number of concurrent clients in the latency scenario.
	Concurrency int

	// LatencyRequests is the total number of trigger calls in the latency
	// scenario.
	LatencyRequests int

	// P95Limit / P99Limit are the acceptance latency thresholds.
	P95Limit time.Duration
	P99Limit time.Duration

	// QueueWorkers is the in-process queue worker pool size.
	QueueWorkers int

	// Verbose enables runner/helper logging in the report output.
	Verbose bool
}

// DefaultOptions returns the acceptance thresholds from the task statement.
func DefaultOptions() Options {
	return Options{
		BurstN:          20,
		BurstWindow:     200 * time.Millisecond,
		CallMaxLatency:  300 * time.Millisecond,
		JobSleep:        350 * time.Millisecond,
		Concurrency:     50,
		LatencyRequests: 300,
		P95Limit:        200 * time.Millisecond,
		P99Limit:        500 * time.Millisecond,
		QueueWorkers:    8,
	}
}

// Check is one asserted fact.
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// ScenarioReport is the result of one scenario.
type ScenarioReport struct {
	Name     string            `json:"name"`
	Title    string            `json:"title"`
	Duration time.Duration     `json:"duration"`
	OK       bool              `json:"ok"`
	Checks   []Check           `json:"checks"`
	Stats    map[string]string `json:"stats"`
}

// Report is the full verification run result.
type Report struct {
	OK          bool             `json:"ok"`
	Scenarios   []ScenarioReport `json:"scenarios"`
	ArtifactDir string           `json:"artifact_dir,omitempty"`
	HelperBin   string           `json:"helper_bin,omitempty"`
	GoVersion   string           `json:"go_version,omitempty"`
}

// Run executes every acceptance scenario and returns the aggregated report.
// A non-nil error means the harness itself could not be constructed (for
// example the helper binary could not be built); scenario assertion failures
// are reported in Report with OK=false instead.
func Run(ctx context.Context, opts Options) (*Report, error) {
	opts = withDefaults(opts)

	report := &Report{GoVersion: goVersion()}

	// Build the real pack-helper command once and share it across scenarios.
	// A prebuilt -helper-bin / PACK_HELPER_BIN takes precedence.
	if opts.HelperBin == "" {
		buildDir, err := os.MkdirTemp(opts.TempDir, "dionysia-verify-bin-*")
		if err != nil {
			return report, fmt.Errorf("create helper build dir: %w", err)
		}

		bin, err := EnsureHelperBinary("", buildDir)
		if err != nil {
			return report, err
		}

		opts.HelperBin = bin
		report.HelperBin = bin
		report.ArtifactDir = buildDir
	} else {
		report.HelperBin = opts.HelperBin
	}

	scenarios := []struct {
		name  string
		title string
		run   func(context.Context, Options) ScenarioReport
	}{
		{"concurrency", "20 triggers / 200ms -> exactly one packaging execution", runConcurrency},
		{"latency", "50-concurrency trigger latency P95/P99", runLatency},
		{"failure-recovery", "command failure is terminal and the input re-arms", runFailureRecovery},
		{"cleanup-boundary", "token-scoped cleanup never deletes a newer record", runCleanupBoundary},
	}

	allOK := true

	for _, sc := range scenarios {
		if err := ctx.Err(); err != nil {
			return report, err
		}

		sr := sc.run(ctx, opts)
		report.Scenarios = append(report.Scenarios, sr)

		if !sr.OK {
			allOK = false
		}
	}

	report.OK = allOK

	return report, nil
}

func withDefaults(opts Options) Options {
	def := DefaultOptions()

	if opts.BurstN <= 0 {
		opts.BurstN = def.BurstN
	}

	if opts.BurstWindow <= 0 {
		opts.BurstWindow = def.BurstWindow
	}

	if opts.CallMaxLatency <= 0 {
		opts.CallMaxLatency = def.CallMaxLatency
	}

	if opts.JobSleep <= 0 {
		opts.JobSleep = def.JobSleep
	}

	if opts.Concurrency <= 0 {
		opts.Concurrency = def.Concurrency
	}

	if opts.LatencyRequests <= 0 {
		opts.LatencyRequests = def.LatencyRequests
	}

	if opts.P95Limit <= 0 {
		opts.P95Limit = def.P95Limit
	}

	if opts.P99Limit <= 0 {
		opts.P99Limit = def.P99Limit
	}

	if opts.QueueWorkers <= 0 {
		opts.QueueWorkers = def.QueueWorkers
	}

	return opts
}
