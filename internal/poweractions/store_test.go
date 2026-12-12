package poweractions_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/openchami/magellan/internal/poweractions"
	"github.com/stretchr/testify/require"
)

// TestSQLiteStoreSurvivesReopen verifies records are durable across store
// reopens (the in-process analog of a process restart).
func TestSQLiteStoreSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "power-actions.db")
	now := time.Now().UTC()
	original := &poweractions.Record{
		ID: "pa_persist1", BMC: "https://bmc", System: "Node0", Operation: "on",
		Status:    poweractions.StatusConfirmed,
		Kind:      "",
		CreatedAt: now, UpdatedAt: now,
	}

	store, err := poweractions.NewSQLiteStore(path)
	require.NoError(t, err)
	require.NoError(t, store.Create(context.Background(), original))
	original.Status = poweractions.StatusIssued
	original.Kind = poweractions.KindClientTimeout
	original.UpdatedAt = now.Add(time.Second)
	require.NoError(t, store.Update(context.Background(), original))
	require.NoError(t, store.Close())

	reopened, err := poweractions.NewSQLiteStore(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })

	got, err := reopened.Get(context.Background(), "pa_persist1")
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusIssued, got.Status)
	require.Equal(t, poweractions.KindClientTimeout, got.Kind)
	require.Equal(t, "on", got.Operation)
}

// TestManagerReconcileAfterRestart verifies a manager reopening a store with
// non-terminal records settles them honestly: never-dispatched -> not-executed,
// dispatched -> issued, and never confirmed.
func TestManagerReconcileAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "power-actions.db")
	now := time.Now().UTC()
	dispatchedAt := now.Add(-time.Millisecond)

	store, err := poweractions.NewSQLiteStore(path)
	require.NoError(t, err)
	require.NoError(t, store.Create(context.Background(), &poweractions.Record{
		ID: "pa_queued", BMC: "b", System: "s", Operation: "on",
		Status: poweractions.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}))
	require.NoError(t, store.Create(context.Background(), &poweractions.Record{
		ID: "pa_running", BMC: "b", System: "s", Operation: "off",
		Status: poweractions.StatusRunning, CreatedAt: now, UpdatedAt: now,
		DispatchedAt: &dispatchedAt,
	}))
	require.NoError(t, store.Create(context.Background(), &poweractions.Record{
		ID: "pa_done", BMC: "b", System: "s", Operation: "on",
		Status: poweractions.StatusConfirmed, CreatedAt: now, UpdatedAt: now,
		TerminalAt: &dispatchedAt,
	}))
	require.NoError(t, store.Close())

	reopened, err := poweractions.NewSQLiteStore(path)
	require.NoError(t, err)
	exec := &fakeExecutor{confirm: true}
	mgr, err := poweractions.NewManager(poweractions.Config{
		Store: reopened, Executor: exec, ShutdownGrace: time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	queued, err := mgr.Get(context.Background(), "pa_queued")
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusNotExecuted, queued.Status)
	require.Equal(t, poweractions.KindShutdown, queued.Kind)

	running, err := mgr.Get(context.Background(), "pa_running")
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusIssued, running.Status)
	require.NotEqual(t, poweractions.StatusConfirmed, running.Status)

	done, err := mgr.Get(context.Background(), "pa_done")
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusConfirmed, done.Status,
		"an already-terminal conclusion must not be rewritten")
}

// TestPurgeRemovesOnlyAgedTerminalRecords verifies history bounding.
func TestPurgeRemovesOnlyAgedTerminalRecords(t *testing.T) {
	store := poweractions.NewMemoryStore()
	old := time.Now().Add(-2 * time.Hour)
	recent := time.Now()
	oldTerminalAt := old
	require.NoError(t, store.Create(context.Background(), &poweractions.Record{
		ID: "old", Status: poweractions.StatusConfirmed, CreatedAt: old, UpdatedAt: old, TerminalAt: &oldTerminalAt,
	}))
	require.NoError(t, store.Create(context.Background(), &poweractions.Record{
		ID: "new", Status: poweractions.StatusConfirmed, CreatedAt: recent, UpdatedAt: recent, TerminalAt: &recent,
	}))
	require.NoError(t, store.Create(context.Background(), &poweractions.Record{
		ID: "open", Status: poweractions.StatusRunning, CreatedAt: old, UpdatedAt: old,
	}))

	removed, err := store.Purge(context.Background(), time.Now().Add(-time.Hour))
	require.NoError(t, err)
	require.Equal(t, int64(1), removed)

	_, err = store.Get(context.Background(), "old")
	require.ErrorIs(t, err, poweractions.ErrRecordNotFound)
	_, err = store.Get(context.Background(), "new")
	require.NoError(t, err)
	_, err = store.Get(context.Background(), "open")
	require.NoError(t, err)
}
