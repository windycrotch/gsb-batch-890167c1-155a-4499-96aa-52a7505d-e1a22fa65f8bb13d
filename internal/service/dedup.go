package service

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
)

// RunLock is the per-input single-flight gate used by the packaging trigger.
//
// A trigger acquires the lock for an input with a unique owner token (the run
// ID). While the lock is held, every further trigger for the same input is
// coalesced into the in-flight run and returns success without enqueuing a new
// task. The lock is released by the task that owns the token when the run
// finishes (success or failure). The TTL is only a crash safety net: if the
// process dies without releasing, the lock expires and the input becomes
// triggerable again. Long-running runs renew the lock via Renew so the safety
// TTL never cuts a healthy run short.
//
// Every mutating operation is compare-and-swap on the owner token, so a stale
// release from a dead/old run can never remove a lock owned by a newer run.
type RunLock interface {
	// Acquire tries to claim the input for a run identified by token.
	// It returns acquired=false (and nil error) when another run already owns
	// the lock and its TTL is still valid.
	Acquire(ctx context.Context, inputID uuid.UUID, token string, ttl time.Duration) (acquired bool, err error)

	// Release removes the lock only when it is still owned by token.
	// It is idempotent: releasing an already gone or foreign-owned lock is
	// not an error.
	Release(ctx context.Context, inputID uuid.UUID, token string) error

	// Renew extends the TTL of the lock only when it is still owned by token.
	// It returns renewed=false when the lock is gone or owned by another run.
	Renew(ctx context.Context, inputID uuid.UUID, token string, ttl time.Duration) (renewed bool, err error)
}

// MemoryRunLock is a concurrency-safe in-process implementation of RunLock.
// It is the default store for local, dependency-free runs and the verification
// harness. The Redis-backed implementation lives in internal/db/redistore.
type MemoryRunLock struct {
	mu    sync.Mutex
	locks map[uuid.UUID]memoryLock
}

type memoryLock struct {
	token     string
	expiresAt time.Time
}

// NewMemoryRunLock creates an empty in-memory run lock store.
func NewMemoryRunLock() *MemoryRunLock {
	return &MemoryRunLock{locks: make(map[uuid.UUID]memoryLock)}
}

// Acquire implements RunLock.
func (l *MemoryRunLock) Acquire(_ context.Context, inputID uuid.UUID, token string, ttl time.Duration) (bool, error) {
	if token == "" {
		token = uuid.NewString()
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	if current, ok := l.locks[inputID]; ok && current.expiresAt.After(now) {
		return false, nil
	}

	l.locks[inputID] = memoryLock{token: token, expiresAt: now.Add(ttl)}

	return true, nil
}

// Release implements RunLock with token compare-and-delete.
func (l *MemoryRunLock) Release(_ context.Context, inputID uuid.UUID, token string) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if current, ok := l.locks[inputID]; ok && current.token == token {
		delete(l.locks, inputID)
	}

	return nil
}

// Renew implements RunLock.
func (l *MemoryRunLock) Renew(_ context.Context, inputID uuid.UUID, token string, ttl time.Duration) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	current, ok := l.locks[inputID]
	if !ok || current.token != token || !current.expiresAt.After(time.Now()) {
		return false, nil
	}

	current.expiresAt = time.Now().Add(ttl)
	l.locks[inputID] = current

	return true, nil
}

// Held reports whether a live lock exists for the input. It is intended for
// tests and the verification sample, not for the request path.
func (l *MemoryRunLock) Held(inputID uuid.UUID) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	current, ok := l.locks[inputID]
	return ok && current.expiresAt.After(time.Now())
}
