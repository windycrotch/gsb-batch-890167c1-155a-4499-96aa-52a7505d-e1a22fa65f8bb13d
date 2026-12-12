package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
)

// ErrOriginNotFound is returned when no valid (non-expired) origin record
// exists for an input.
var ErrOriginNotFound = errors.New("origin record not found")

// RecordOriginStore is the routing origin storage with per-run ownership.
//
// The canonical routing key is the input ID and its value is the plain origin
// address (so the routing read path and the GET /origins/:id API keep working
// unchanged). Every record written by a packaging run additionally carries a
// unique owner token (the run ID). Cleanup uses DeleteRecordOwned, which is a
// compare-and-delete on that token: a run only ever removes the exact record
// it wrote, never a newer address written by a subsequent run for the same
// input. The TTL is the stale-record safety net; normal exits delete eagerly.
type RecordOriginStore interface {
	OriginStore

	// PutRecord writes the origin address for inputID tagged with token and
	// bounded by ttl. A new run replaces whatever record was there; the
	// previous owner can no longer delete the new record.
	PutRecord(ctx context.Context, inputID uuid.UUID, address, token string, ttl time.Duration) error

	// DeleteRecordOwned deletes the address record (and its owner tag) only
	// when the current owner token equals token. It returns deleted=false when
	// the record is absent, expired, or owned by a different (later) run.
	DeleteRecordOwned(ctx context.Context, inputID uuid.UUID, token string) (deleted bool, err error)

	// RenewRecord extends the TTL of both the address and its owner tag while
	// the record is still owned by token.
	RenewRecord(ctx context.Context, inputID uuid.UUID, token string, ttl time.Duration) (renewed bool, err error)
}

// memoryOriginRecord is one in-memory origin entry.
type memoryOriginRecord struct {
	address   string
	token     string
	expiresAt time.Time
}

// MemoryOriginRecords is a concurrency-safe in-process RecordOriginStore.
// It is used by the local verification service and unit tests.
type MemoryOriginRecords struct {
	mu      sync.RWMutex
	records map[uuid.UUID]memoryOriginRecord
}

// NewMemoryOriginRecords creates an empty in-memory origin store.
func NewMemoryOriginRecords() *MemoryOriginRecords {
	return &MemoryOriginRecords{records: make(map[uuid.UUID]memoryOriginRecord)}
}

// Update implements OriginStore for the routing HTTP API. It writes a plain
// address record without an owner token (external routing-module writes).
func (s *MemoryOriginRecords) Update(_ context.Context, origin Origin) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.records[origin.ID] = memoryOriginRecord{
		address:   origin.Address,
		token:     "",
		expiresAt: time.Now().Add(OriginDefaultTTL),
	}

	return nil
}

// Get implements OriginStore, returning ErrOriginNotFound for missing or
// expired records. Expired entries are lazily removed.
func (s *MemoryOriginRecords) Get(_ context.Context, id uuid.UUID) (Origin, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.records[id]
	if !ok || !record.expiresAt.After(time.Now()) {
		delete(s.records, id)
		return Origin{}, ErrOriginNotFound
	}

	return Origin{ID: id, Address: record.address}, nil
}

// PutRecord implements RecordOriginStore.
func (s *MemoryOriginRecords) PutRecord(_ context.Context, id uuid.UUID, address, token string, ttl time.Duration) error {
	if ttl <= 0 {
		ttl = OriginDefaultTTL
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.records[id] = memoryOriginRecord{
		address:   address,
		token:     token,
		expiresAt: time.Now().Add(ttl),
	}

	return nil
}

// DeleteRecordOwned implements RecordOriginStore token compare-and-delete.
func (s *MemoryOriginRecords) DeleteRecordOwned(_ context.Context, id uuid.UUID, token string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.records[id]
	if !ok {
		return false, nil
	}

	// Expired records are garbage; treat the deletion as a no-op success.
	if !record.expiresAt.After(time.Now()) {
		delete(s.records, id)
		return false, nil
	}

	if record.token != token {
		return false, nil
	}

	delete(s.records, id)

	return true, nil
}

// RenewRecord implements RecordOriginStore.
func (s *MemoryOriginRecords) RenewRecord(_ context.Context, id uuid.UUID, token string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		ttl = OriginDefaultTTL
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.records[id]
	if !ok || record.token != token || !record.expiresAt.After(time.Now()) {
		return false, nil
	}

	record.expiresAt = time.Now().Add(ttl)
	s.records[id] = record

	return true, nil
}

// Inspect returns the raw record state for tests and the verification sample.
// The boolean reports whether a live record exists.
func (s *MemoryOriginRecords) Inspect(id uuid.UUID) (address, token string, remaining time.Duration, exists bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	record, ok := s.records[id]
	if !ok {
		return "", "", 0, false
	}

	remaining = time.Until(record.expiresAt)
	if remaining <= 0 {
		return record.address, record.token, 0, false
	}

	return record.address, record.token, remaining, true
}

// OriginDefaultTTL is used when no explicit TTL is supplied to the memory
// store (mirrors the config default of the Redis store).
const OriginDefaultTTL = 30 * time.Second
