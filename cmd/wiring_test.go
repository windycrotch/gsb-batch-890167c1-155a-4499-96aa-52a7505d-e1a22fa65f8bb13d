package cmd

import (
	"testing"

	"github.com/dionysia-dev/dionysia/internal/db"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
)

// setWiringEnv supplies the env vars required by config.New. The API graph's
// Postgres handle is opened lazily and migrations ignore connection errors,
// and the Redis clients are constructed without pinging, so fx graph
// construction (fx.New executes the Invoke graph) needs no live services.
func setWiringEnv(t *testing.T) {
	t.Helper()

	t.Setenv("DATABASE_URL", "postgres://dionysia:dionysia@127.0.0.1:5432/dionysia?sslmode=disable")
	t.Setenv("REDIS_ADDR", "127.0.0.1:6399")
	t.Setenv("API_PORT", "18099")
}

// TestAPIFxGraphWires validates the full Management API graph, including the
// new TaskEnqueuer adapter, the Redis RunLock and the dual-bound
// RecordOriginStore/OriginStore annotations, and the reworked notification
// handler with its dedup gate.
func TestAPIFxGraphWires(t *testing.T) {
	setWiringEnv(t)

	// Inject the in-memory InputStore so graph validation needs no Postgres;
	// every other provider (queue enqueuer, Redis lock/origin annotations,
	// notification gate and controllers) is the production wiring.
	app := fx.New(apiFxOptions(db.NewMemoryInputStore())...)
	require.NoError(t, app.Err(), "API fx graph must resolve all dependencies")
}

// TestWorkerFxGraphWires validates the worker graph: asynq server, Redis
// lock/origin stores, metrics, gpac executor and the PackageRunner registered
// on the task mux via task.Run.
func TestWorkerFxGraphWires(t *testing.T) {
	setWiringEnv(t)

	app := fx.New(workerFxOptions()...)
	require.NoError(t, app.Err(), "worker fx graph must resolve all dependencies")
}
