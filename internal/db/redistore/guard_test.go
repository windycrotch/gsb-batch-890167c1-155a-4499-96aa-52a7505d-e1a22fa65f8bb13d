package redistore_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db/redistore"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGuardOriginTokenBoundaryAgainstRedis runs the cleanup-boundary sequence
// against a real Redis-protocol server (miniredis) through the production
// go-redis client and Lua scripts in internal/db/redistore.
func TestGuardOriginTokenBoundaryAgainstRedis(t *testing.T) {
	ctx := context.Background()

	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()

	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer client.Close()

	require.NoError(t, client.Ping(ctx).Err())

	store := redistore.NewOriginStore(client, &config.Config{OriginTTL: 5})

	id := uuid.New()

	require.NoError(t, store.PutRecord(ctx, id, "http://origin-a", "run-A", 5*time.Second))

	origin, err := store.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, "http://origin-a", origin.Address)

	// A later run overwrites the canonical key with its own address+token.
	require.NoError(t, store.PutRecord(ctx, id, "http://origin-b", "run-B", 5*time.Second))

	origin, err = store.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, "http://origin-b", origin.Address)

	// Old run A's token-scoped cleanup must refuse and leave B's record.
	deleted, err := store.DeleteRecordOwned(ctx, id, "run-A")
	require.NoError(t, err)
	assert.False(t, deleted)

	origin, err = store.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, "http://origin-b", origin.Address)

	assert.Equal(t, int64(1), client.Exists(ctx, id.String()).Val())
	assert.Equal(t, int64(1), client.Exists(ctx, id.String()+":owner").Val())

	// B cleans its own record atomically.
	deleted, err = store.DeleteRecordOwned(ctx, id, "run-B")
	require.NoError(t, err)
	assert.True(t, deleted)

	assert.Equal(t, int64(0), client.Exists(ctx, id.String()).Val())
	assert.Equal(t, int64(0), client.Exists(ctx, id.String()+":owner").Val())
}

// TestRunLockRedisCAS verifies SET NX PX acquisition, duplicate rejection and
// token compare-and-delete release/renew semantics.
func TestRunLockRedisCAS(t *testing.T) {
	ctx := context.Background()

	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()

	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer client.Close()

	locks := redistore.NewRunLock(client)
	id := uuid.New()
	key := "packaging:run-lock:" + id.String()

	acquired, err := locks.Acquire(ctx, id, "token-A", 2*time.Second)
	require.NoError(t, err)
	assert.True(t, acquired)

	acquired, err = locks.Acquire(ctx, id, "token-B", 2*time.Second)
	require.NoError(t, err)
	assert.False(t, acquired, "a live lock must block a second owner")

	renewed, err := locks.Renew(ctx, id, "token-A", 5*time.Second)
	require.NoError(t, err)
	assert.True(t, renewed)
	assert.Greater(t, client.PTTL(ctx, key).Val(), int64(4_000_000))

	// A stale release with the wrong token is a no-op.
	require.NoError(t, locks.Release(ctx, id, "token-stale"))
	assert.Equal(t, "token-A", client.Get(ctx, key).Val())

	require.NoError(t, locks.Release(ctx, id, "token-A"))
	assert.ErrorIs(t, client.Get(ctx, key).Err(), redis.Nil)

	// Interface satisfaction keeps the fx wiring honest. The OriginStore
	// assertion is enforced at compile time in guard.go.
	var _ service.RunLock = locks
}
