package service_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/google/uuid"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingExecutor is a test PackageExecutor with optional failure and a
// callback invoked inside Execute (used to observe mid-run state).
type countingExecutor struct {
	calls  atomic.Int32
	fail   bool
	onExec func()
}

func (e *countingExecutor) Execute(_ context.Context, _ service.StreamPayload) error {
	e.calls.Add(1)
	if e.onExec != nil {
		e.onExec()
	}

	if e.fail {
		return assert.AnError
	}

	return nil
}

func newRunnerForTest(
	locks service.RunLock,
	origins service.RecordOriginStore,
	executor service.PackageExecutor,
) (*service.PackageRunner, *service.PackageMetrics, *config.Config) {
	metrics := service.NewPackageMetrics()
	cfg := &config.Config{
		PlayoutPath:       "/tmp",
		RunLockTTL:        time.Second,
		OriginRecordTTL:   time.Second,
		HeartbeatInterval: time.Hour, // keep the heartbeat ticker silent in fast tests
	}

	runner := service.NewPackageRunner(locks, origins, executor, cfg, metrics).
		WithLogger(func(string, ...any) {})

	return runner, metrics, cfg
}

func basePayload(id uuid.UUID, runID string) service.StreamPayload {
	return service.StreamPayload{
		ID:            id,
		RunID:         runID,
		Input:         service.Input{ID: id, Name: "t", Format: "rtmp"},
		Address:       "rtmp://source:1935",
		OriginAddress: "http://origin.example/playout",
		PlayoutPath:   "/tmp",
	}
}

func TestPackageRunnerSuccessLifecycleCleansOwnRecord(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()

	locks := service.NewMemoryRunLock()
	origins := service.NewMemoryOriginRecords()
	executor := &countingExecutor{}

	runner, metrics, _ := newRunnerForTest(locks, origins, executor)

	err := runner.Process(ctx, basePayload(id, "run-ok"))
	require.NoError(t, err)

	assert.Equal(t, int32(1), executor.calls.Load())

	_, err = origins.Get(ctx, id)
	assert.ErrorIs(t, err, service.ErrOriginNotFound, "origin record must be deleted on success")
	assert.False(t, locks.Held(id), "lock must be released on success")

	snap := metrics.Snapshot()
	assert.Equal(t, int64(1), snap.OriginWrites)
	assert.Equal(t, int64(1), snap.OriginReadyChecks)
	assert.Equal(t, int64(0), snap.OriginReadyFailures)
	assert.Equal(t, int64(1), snap.OriginCleanupsOwned)
	assert.Equal(t, int64(0), snap.OriginCleanupsForeign)
	assert.Equal(t, int64(1), snap.LockReleases)
	assert.Equal(t, int64(1), snap.ExecutorInvocations)
	assert.Equal(t, int64(1), snap.ProcessSucceededTotal)
	assert.Equal(t, int64(0), snap.ProcessFailedTotal)
}

func TestPackageRunnerFailureStillCleansAndReleases(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()

	locks := service.NewMemoryRunLock()
	origins := service.NewMemoryOriginRecords()
	executor := &countingExecutor{fail: true}

	runner, metrics, _ := newRunnerForTest(locks, origins, executor)

	err := runner.Process(ctx, basePayload(id, "run-fail"))
	require.Error(t, err)
	assert.ErrorIs(t, err, assert.AnError, "the command error must propagate to the queue adapter")

	assert.Equal(t, int32(1), executor.calls.Load(), "the failing command runs exactly once in Process")

	_, err = origins.Get(ctx, id)
	assert.ErrorIs(t, err, service.ErrOriginNotFound, "cleanup must run on the failure exit")
	assert.False(t, locks.Held(id), "the lock must be released after failure so the input re-arms")

	snap := metrics.Snapshot()
	assert.Equal(t, int64(1), snap.ExecutorFailures)
	assert.Equal(t, int64(1), snap.ProcessFailedTotal)
	assert.Equal(t, int64(0), snap.ProcessSucceededTotal)
	assert.Equal(t, int64(1), snap.OriginCleanupsOwned)
	assert.Equal(t, int64(1), snap.LockReleases)
}

func TestPackageRunnerStartRequiresReadableOrigin(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()

	locks := service.NewMemoryRunLock()
	// A record store whose Put succeeds but Get always fails simulates a
	// routing store that cannot resolve the freshly written origin.
	origins := &failingGetOriginStore{MemoryOriginRecords: service.NewMemoryOriginRecords()}
	executor := &countingExecutor{}

	runner, metrics, _ := newRunnerForTest(locks, origins, executor)

	err := runner.Process(ctx, basePayload(id, "run-no-origin"))
	require.Error(t, err)
	assert.Equal(t, int32(0), executor.calls.Load(), "packaging command must not start without a readable origin")
	assert.False(t, locks.Held(id), "gate released on the setup failure path")
	assert.Equal(t, int64(1), metrics.Snapshot().OriginReadyFailures)
}

// failingGetOriginStore embeds the memory store but forces Get to fail.
type failingGetOriginStore struct {
	*service.MemoryOriginRecords
}

func (s *failingGetOriginStore) Get(context.Context, uuid.UUID) (service.Origin, error) {
	return service.Origin{}, errors.New("routing store unavailable")
}

// gateExecutor blocks until released and reports start.
type gateExecutor struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newGateExecutor() *gateExecutor {
	return &gateExecutor{started: make(chan struct{}), release: make(chan struct{})}
}

func (g *gateExecutor) Execute(context.Context, service.StreamPayload) error {
	g.once.Do(func() { close(g.started) })
	<-g.release
	return nil
}

func TestPackageRunnerCleanupDoesNotDeleteNewerRecord(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()

	locks := service.NewMemoryRunLock()
	origins := service.NewMemoryOriginRecords()
	gate := newGateExecutor()

	runner, metrics, _ := newRunnerForTest(locks, origins, gate)

	done := make(chan error, 1)

	go func() {
		done <- runner.Process(ctx, basePayload(id, "run-A"))
	}()

	select {
	case <-gate.started:
	case <-time.After(5 * time.Second):
		t.Fatal("gate executor never started")
	}

	// Run B writes a fresh address for the same input while A is mid-command.
	require.NoError(t, origins.PutRecord(ctx, id, "http://worker-b/playout", "run-B", 30*time.Second))

	close(gate.release)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not finish")
	}

	addr, token, _, exists := origins.Inspect(id)
	assert.True(t, exists, "the newer run-B record must survive run-A cleanup")
	assert.Equal(t, "http://worker-b/playout", addr)
	assert.Equal(t, "run-B", token)

	snap := metrics.Snapshot()
	assert.Equal(t, int64(0), snap.OriginCleanupsOwned, "run-A must not own the current record")
	assert.Equal(t, int64(1), snap.OriginCleanupsForeign, "the skipped token CAS must be counted")
	assert.False(t, locks.Held(id), "run-A still releases its own lock token")

	// B can clean its own record.
	deleted, err := origins.DeleteRecordOwned(ctx, id, "run-B")
	require.NoError(t, err)
	assert.True(t, deleted)
}

func TestPackageRunnerAsynqHandlerMapsFailureToSkipRetry(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()

	t.Run("command failure is SkipRetry", func(t *testing.T) {
		runner, _, _ := newRunnerForTest(
			service.NewMemoryRunLock(),
			service.NewMemoryOriginRecords(),
			&countingExecutor{fail: true},
		)

		task, err := service.NewPackageTaskFromPayload(basePayload(id, "run-fail-asynq"))
		require.NoError(t, err)

		handlerErr := runner.HandleAsynq(ctx, task)
		require.Error(t, handlerErr)
		assert.True(t, errors.Is(handlerErr, asynq.SkipRetry),
			"handler must wrap command failures with asynq.SkipRetry so asynq never retries")
	})

	t.Run("success returns nil", func(t *testing.T) {
		runner, _, _ := newRunnerForTest(
			service.NewMemoryRunLock(),
			service.NewMemoryOriginRecords(),
			&countingExecutor{},
		)

		task, err := service.NewPackageTaskFromPayload(basePayload(id, "run-ok-asynq"))
		require.NoError(t, err)

		assert.NoError(t, runner.HandleAsynq(ctx, task))
	})

	t.Run("bad payload is SkipRetry", func(t *testing.T) {
		runner, _, _ := newRunnerForTest(
			service.NewMemoryRunLock(),
			service.NewMemoryOriginRecords(),
			&countingExecutor{},
		)

		task := asynq.NewTask(service.TypeStreamPackage, []byte("{not-json"))
		err := runner.HandleAsynq(ctx, task)
		require.Error(t, err)
		assert.True(t, errors.Is(err, asynq.SkipRetry))
	})
}
