package redistore

import (
	"context"
	"time"

	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	// ownerKeySuffix tags the origin address key with the run token that
	// owns the current record.
	ownerKeySuffix = ":owner"
	// lockKeyPrefix namespaces per-input single-flight locks.
	lockKeyPrefix = "packaging:run-lock:"
)

func originKey(inputID uuid.UUID) string { return inputID.String() }

func ownerKey(inputID uuid.UUID) string { return inputID.String() + ownerKeySuffix }

func runLockKey(inputID uuid.UUID) string { return lockKeyPrefix + inputID.String() }

// releaseLockScript deletes the lock only when the caller still owns it.
var releaseLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0`)

// renewLockScript extends the lock TTL only for its current owner.
var renewLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0`)

// RunLock is the Redis implementation of service.RunLock. Acquire is a single
// atomic SET NX PX; release/renew are token compare-and-swap Lua scripts.
type RunLock struct {
	client *redis.Client
}

// NewRunLock creates a Redis run lock store.
func NewRunLock(client *redis.Client) *RunLock {
	return &RunLock{client: client}
}

// Acquire implements service.RunLock.
func (l *RunLock) Acquire(ctx context.Context, inputID uuid.UUID, token string, ttl time.Duration) (bool, error) {
	if token == "" {
		token = uuid.NewString()
	}

	return l.client.SetNX(ctx, runLockKey(inputID), token, ttl).Result()
}

// Release implements service.RunLock.
func (l *RunLock) Release(ctx context.Context, inputID uuid.UUID, token string) error {
	return releaseLockScript.Run(ctx, l.client, []string{runLockKey(inputID)}, token).Err()
}

// Renew implements service.RunLock.
func (l *RunLock) Renew(ctx context.Context, inputID uuid.UUID, token string, ttl time.Duration) (bool, error) {
	result, err := renewLockScript.Run(
		ctx, l.client, []string{runLockKey(inputID)}, token, ttl.Milliseconds()).Int64()
	if err != nil {
		return false, err
	}

	return result == 1, nil
}

// putRecordScript writes the address and its owner token atomically with the
// same millisecond TTL. A new run intentionally overwrites the previous
// record; the previous token can then no longer delete it.
var putRecordScript = redis.NewScript(`
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[3])
redis.call("SET", KEYS[2], ARGV[2], "PX", ARGV[3])
return 1`)

// deleteOwnedScript removes the address and owner keys only when the owner
// tag matches the calling run's token. This is the cleanup boundary that
// prevents an old task from deleting a newer task's fresh origin address.
var deleteOwnedScript = redis.NewScript(`
if redis.call("GET", KEYS[2]) == ARGV[1] then
	redis.call("DEL", KEYS[1], KEYS[2])
	return 1
end
return 0`)

// renewRecordScript extends TTL on both record keys for the current owner.
var renewRecordScript = redis.NewScript(`
if redis.call("GET", KEYS[2]) == ARGV[1] then
	redis.call("PEXPIRE", KEYS[1], ARGV[2])
	redis.call("PEXPIRE", KEYS[2], ARGV[2])
	return 1
end
return 0`)

// PutRecord implements service.RecordOriginStore.
func (s *OriginStore) PutRecord(ctx context.Context, inputID uuid.UUID, address, token string, ttl time.Duration) error {
	if ttl <= 0 {
		ttl = time.Duration(s.ttl) * time.Second
	}

	return putRecordScript.Run(
		ctx,
		s.client,
		[]string{originKey(inputID), ownerKey(inputID)},
		address, token, ttl.Milliseconds(),
	).Err()
}

// DeleteRecordOwned implements service.RecordOriginStore.
func (s *OriginStore) DeleteRecordOwned(ctx context.Context, inputID uuid.UUID, token string) (bool, error) {
	result, err := deleteOwnedScript.Run(
		ctx,
		s.client,
		[]string{originKey(inputID), ownerKey(inputID)},
		token,
	).Int64()
	if err != nil {
		return false, err
	}

	return result == 1, nil
}

// RenewRecord implements service.RecordOriginStore.
func (s *OriginStore) RenewRecord(ctx context.Context, inputID uuid.UUID, token string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		ttl = time.Duration(s.ttl) * time.Second
	}

	result, err := renewRecordScript.Run(
		ctx,
		s.client,
		[]string{originKey(inputID), ownerKey(inputID)},
		token, ttl.Milliseconds(),
	).Int64()
	if err != nil {
		return false, err
	}

	return result == 1, nil
}

// Compile-time interface satisfaction checks.
var (
	_ service.RunLock           = (*RunLock)(nil)
	_ service.RecordOriginStore = (*OriginStore)(nil)
)
