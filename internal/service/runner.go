package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/hibiken/asynq"
)

// Default lifecycle timings used when the config leaves them at zero.
const (
	defaultRunLockTTL        = 30 * time.Second
	defaultOriginRecordTTL   = 30 * time.Second
	defaultHeartbeatInterval = 5 * time.Second
	heartbeatRenewalTimeout  = 2 * time.Second
)

// PackageRunner executes one packaging job through the full lifecycle that the
// task requirements mandate:
//
//  1. write the routing origin record keyed by the input ID and tagged with
//     this run's token (with TTL);
//  2. read the record back through the routing store and require a valid
//     address before touching the packaging command;
//  3. renew the dedup lock and origin TTL while the (possibly long-lived)
//     packaging command runs;
//  4. execute the real packaging command via PackageExecutor;
//  5. on every exit path (success or failure, including setup errors), delete
//     ONLY the origin record owned by this run token and release ONLY the lock
//     owned by this run token. A newer run's record/lock is never touched.
//
// The same Process method backs both the asynq worker adapter
// (HandleAsynq) and the dependency-free in-process queue used by the
// verification sample, so the proven chain is the production chain.
type PackageRunner struct {
	locks    RunLock
	origins  RecordOriginStore
	executor PackageExecutor
	metrics  *PackageMetrics
	cfg      *config.Config
	logf     func(format string, args ...any)
}

// NewPackageRunner wires a PackageRunner. A nil metrics registry is replaced
// with a fresh one so callers can always read counters.
func NewPackageRunner(
	locks RunLock,
	origins RecordOriginStore,
	executor PackageExecutor,
	cfg *config.Config,
	metrics *PackageMetrics,
) *PackageRunner {
	if metrics == nil {
		metrics = NewPackageMetrics()
	}

	return &PackageRunner{
		locks:    locks,
		origins:  origins,
		executor: executor,
		metrics:  metrics,
		cfg:      cfg,
		logf:     log.Printf,
	}
}

// WithLogger overrides the logger (used by the verification sample to keep
// its report clean). It returns the runner for convenient chaining.
func (r *PackageRunner) WithLogger(f func(format string, args ...any)) *PackageRunner {
	if f != nil {
		r.logf = f
	}

	return r
}

// Metrics exposes the live counters.
func (r *PackageRunner) Metrics() *PackageMetrics {
	return r.metrics
}

func (r *PackageRunner) runLockTTL() time.Duration {
	if r.cfg != nil && r.cfg.RunLockTTL > 0 {
		return r.cfg.RunLockTTL
	}

	return defaultRunLockTTL
}

func (r *PackageRunner) originTTL() time.Duration {
	if r.cfg != nil && r.cfg.OriginRecordTTL > 0 {
		return r.cfg.OriginRecordTTL
	}

	return defaultOriginRecordTTL
}

func (r *PackageRunner) heartbeatInterval() time.Duration {
	if r.cfg != nil && r.cfg.HeartbeatInterval > 0 {
		return r.cfg.HeartbeatInterval
	}

	return defaultHeartbeatInterval
}

// HandleAsynq is the asynq.HandlerFunc adapter. Command/setup failures are
// wrapped with asynq.SkipRetry and tasks are enqueued with MaxRetry(0), so a
// failed packaging command is never retried in a loop; the released lock lets
// the next operator trigger start a new run.
func (r *PackageRunner) HandleAsynq(ctx context.Context, task *asynq.Task) error {
	var payload StreamPayload
	if err := json.Unmarshal(task.Payload(), &payload); err != nil {
		return fmt.Errorf("failed to unmarshal package task: %w: %w", err, asynq.SkipRetry)
	}

	if err := r.Process(ctx, payload); err != nil {
		return fmt.Errorf("%w: %v", asynq.SkipRetry, err)
	}

	return nil
}

// Process runs the complete lifecycle for one payload. It returns the
// packaging execution error (if any) to the queue adapter; cleanup itself is
// best-effort and always attempted.
func (r *PackageRunner) Process(ctx context.Context, payload StreamPayload) error {
	if payload.RunID == "" {
		payload.RunID = payload.ID.String()
	}

	r.metrics.incProcessStarted()
	runID := payload.RunID
	inputID := payload.ID

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Stage 1: write THIS run's origin record with its ownership token.
	originAddress := payload.OriginAddress
	if originAddress == "" {
		// Backward-compatible payloads only carried the source address.
		originAddress = payload.Address
	}

	ttl := r.originTTL()

	if err := r.origins.PutRecord(runCtx, inputID, originAddress, runID, ttl); err != nil {
		r.logf("package run %s input %s: origin write failed: %v", runID, inputID, err)
		r.finishCleanup(context.Background(), payload)
		r.metrics.incProcessFailed()

		return fmt.Errorf("write origin record for input %s: %w", inputID, err)
	}

	r.metrics.incOriginWrite()
	r.logf("package run %s input %s: origin record written at %s (ttl=%s)", runID, inputID, originAddress, ttl)

	// Stage 2: the routing/read path must resolve a valid origin before the
	// packaging command is allowed to start.
	origin, err := r.origins.Get(runCtx, inputID)
	r.metrics.incOriginReadyCheck()

	if err != nil || origin.Address == "" {
		r.metrics.incOriginReadyFailure()
		r.logf("package run %s input %s: origin not readable at start: %v", runID, inputID, err)
		r.finishCleanup(context.Background(), payload)
		r.metrics.incProcessFailed()

		if err != nil {
			return fmt.Errorf("origin not available at task start for input %s: %w", inputID, err)
		}

		return fmt.Errorf("origin record for input %s has an empty address", inputID)
	}

	r.logf("package run %s input %s: origin verified at %s", runID, inputID, origin.Address)

	// Stage 3: keep the single-flight gate and origin record alive for the
	// whole (potentially long-lived) packaging command.
	stopHeartbeat := r.startHeartbeat(runCtx, payload)

	// Stage 4: execute the real packaging command.
	r.metrics.incExecutor()

	execErr := r.executor.Execute(runCtx, payload)
	stopHeartbeat()

	if execErr != nil {
		r.metrics.incExecutorFailure()
		r.logf("package run %s input %s: command failed: %v", runID, inputID, execErr)
	} else {
		r.logf("package run %s input %s: packaging command finished", runID, inputID)
	}

	// Stage 5: mandatory token-scoped cleanup on every exit path.
	r.finishCleanup(context.Background(), payload)

	if execErr != nil {
		r.metrics.incProcessFailed()

		return fmt.Errorf("packaging command for input %s (run %s) failed: %w", inputID, runID, execErr)
	}

	r.metrics.incProcessSucceeded()

	return nil
}

// finishCleanup deletes only the origin record owned by this run token and
// releases only the lock owned by this run token. It is safe to call once per
// Process invocation; the compare-and-swap semantics make duplicate calls
// harmless.
func (r *PackageRunner) finishCleanup(ctx context.Context, payload StreamPayload) {
	deleted, err := r.origins.DeleteRecordOwned(ctx, payload.ID, payload.RunID)
	switch {
	case err != nil:
		r.logf("package run %s input %s: token-scoped origin cleanup error: %v", payload.RunID, payload.ID, err)
	case deleted:
		r.metrics.incOriginCleanupOwned()
		r.logf("package run %s input %s: owned origin record removed", payload.RunID, payload.ID)
	default:
		r.metrics.incOriginCleanupForeign()
		r.logf("package run %s input %s: current origin record is owned by another run; left untouched", payload.RunID, payload.ID)
	}

	if err := r.locks.Release(ctx, payload.ID, payload.RunID); err != nil {
		r.logf("package run %s input %s: lock release error: %v", payload.RunID, payload.ID, err)

		return
	}

	r.metrics.incLockRelease()
}

// startHeartbeat spawns a ticker that renews both the lock and the origin
// record with the run token. The returned stop function cancels the ticker
// and waits for the goroutine to exit, so no renewal can race the final
// token-scoped cleanup.
func (r *PackageRunner) startHeartbeat(parent context.Context, payload StreamPayload) func() {
	interval := r.heartbeatInterval()
	if interval <= 0 {
		return func() {}
	}

	heartbeatCtx, cancel := context.WithCancel(parent)
	done := make(chan struct{})

	go func() {
		defer close(done)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				renewCtx, renewCancel := context.WithTimeout(heartbeatCtx, heartbeatRenewalTimeout)

				lockOK, lockErr := r.locks.Renew(renewCtx, payload.ID, payload.RunID, r.runLockTTL())
				originOK, originErr := r.origins.RenewRecord(renewCtx, payload.ID, payload.RunID, r.originTTL())
				renewCancel()

				if lockErr != nil {
					r.logf("package run %s: lock renewal error: %v", payload.RunID, lockErr)
				}

				if originErr != nil {
					r.logf("package run %s: origin renewal error: %v", payload.RunID, originErr)
				}

				if lockOK || originOK {
					r.metrics.incHeartbeat()
				}
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}
