package service_test

import (
	"context"
	"sync"
	"testing"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db"
	"github.com/dionysia-dev/dionysia/internal/db/model"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeEnqueuer records payloads and can be programmed to fail.
type fakeEnqueuer struct {
	mu       sync.Mutex
	payloads []service.StreamPayload
	err      error
}

func (f *fakeEnqueuer) EnqueuePackage(_ context.Context, p service.StreamPayload) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.payloads = append(f.payloads, p)
	if f.err != nil {
		return "", f.err
	}

	return "task-" + p.RunID[:8], nil
}

func (f *fakeEnqueuer) snapshot() []service.StreamPayload {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]service.StreamPayload(nil), f.payloads...)
}

func newTestTriggerHandler(t *testing.T, enqueuer service.TaskEnqueuer) (
	service.NotificationHandler, *db.MemoryInputStore, *service.MemoryRunLock, *service.PackageMetrics, uuid.UUID,
) {
	t.Helper()

	inputID := uuid.New()
	store := db.NewMemoryInputStore().Seed(model.Input{ID: inputID, Name: "test", Format: "rtmp"})
	locks := service.NewMemoryRunLock()
	metrics := service.NewPackageMetrics()
	cfg := &config.Config{PlayoutPath: "/tmp", RunLockTTL: 0, OriginRecordTTL: 0, HeartbeatInterval: 0}

	handler := service.NewNotificationHandler(enqueuer, store, locks, cfg, metrics)

	return handler, store, locks, metrics, inputID
}

func TestPackageStreamAcceptsFirstTrigger(t *testing.T) {
	enqueuer := &fakeEnqueuer{}
	handler, _, locks, metrics, inputID := newTestTriggerHandler(t, enqueuer)

	result, err := handler.PackageStream(context.Background(), inputID)
	require.NoError(t, err)

	assert.True(t, result.Accepted)
	assert.Equal(t, "accepted", result.Status)
	assert.Equal(t, inputID, result.InputID)
	assert.NotEmpty(t, result.RunID)
	assert.Contains(t, result.TaskID, "task-")

	payloads := enqueuer.snapshot()
	require.Len(t, payloads, 1)
	assert.Equal(t, result.RunID, payloads[0].RunID)
	assert.Equal(t, inputID, payloads[0].ID)
	assert.Equal(t, "/tmp", payloads[0].PlayoutPath)
	assert.Equal(t, service.DefaultSourceRTMPAddr, payloads[0].Address)
	assert.Equal(t, service.DefaultOriginBaseURL, payloads[0].OriginAddress)

	// The trigger-side gate stays held until the runner releases it.
	assert.True(t, locks.Held(inputID))

	snap := metrics.Snapshot()
	assert.Equal(t, int64(1), snap.TriggersTotal)
	assert.Equal(t, int64(1), snap.AcceptedTotal)
	assert.Equal(t, int64(0), snap.CoalescedTotal)
}

func TestPackageStreamCoalescesWhileRunInProgress(t *testing.T) {
	enqueuer := &fakeEnqueuer{}
	handler, _, locks, metrics, inputID := newTestTriggerHandler(t, enqueuer)

	// Simulate an in-flight run that already owns the gate.
	acquired, err := locks.Acquire(context.Background(), inputID, "in-flight-run", 5_000_000_000)
	require.NoError(t, err)
	require.True(t, acquired)

	result, err := handler.PackageStream(context.Background(), inputID)
	require.NoError(t, err, "duplicate triggers must succeed for the caller")

	assert.False(t, result.Accepted)
	assert.Equal(t, "coalesced", result.Status)
	assert.Empty(t, result.RunID)

	assert.Empty(t, enqueuer.snapshot(), "a coalesced trigger must not enqueue another task")

	snap := metrics.Snapshot()
	assert.Equal(t, int64(1), snap.TriggersTotal)
	assert.Equal(t, int64(0), snap.AcceptedTotal)
	assert.Equal(t, int64(1), snap.CoalescedTotal)
}

func TestPackageStreamEnqueueFailureReleasesGate(t *testing.T) {
	enqueuer := &fakeEnqueuer{err: assert.AnError}
	handler, _, locks, metrics, inputID := newTestTriggerHandler(t, enqueuer)

	_, err := handler.PackageStream(context.Background(), inputID)
	require.ErrorIs(t, err, assert.AnError)

	// The gate claimed for the failed enqueue must be released immediately so
	// the input is not stuck until the TTL.
	assert.False(t, locks.Held(inputID))
	assert.Equal(t, int64(1), metrics.Snapshot().EnqueueFailuresTotal)

	// Once the queue recovers, the next trigger starts a new run.
	enqueuer.err = nil

	result, err := handler.PackageStream(context.Background(), inputID)
	require.NoError(t, err)
	assert.True(t, result.Accepted)
	assert.True(t, locks.Held(inputID))
	assert.Len(t, enqueuer.snapshot(), 2)
}

func TestPackageStreamUnknownInput(t *testing.T) {
	enqueuer := &fakeEnqueuer{}
	handler, _, _, metrics, _ := newTestTriggerHandler(t, enqueuer)

	_, err := handler.PackageStream(context.Background(), uuid.New())
	require.ErrorIs(t, err, db.ErrNotFound)

	assert.Empty(t, enqueuer.snapshot())
	assert.Equal(t, int64(1), metrics.Snapshot().TriggersTotal)
	assert.Equal(t, int64(0), metrics.Snapshot().AcceptedTotal)
}
