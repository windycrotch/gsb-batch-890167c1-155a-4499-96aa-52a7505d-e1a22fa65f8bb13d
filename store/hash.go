package store

import (
	"sync"
)

// Hash represents a Redis-like hash data structure where each key maps to a
// set of field-value pairs. It is safe for concurrent use.
type Hash struct {
	Fields map[string]string
	mu     sync.RWMutex `json:"-"`
}

// NewHash creates and returns a new, empty Hash.
func NewHash() *Hash {
	return &Hash{
		Fields: make(map[string]string),
	}
}

// HSet sets a field in the hash stored at key to value. If the key does not
// exist, or it holds an entry that has expired, a new hash is created. It
// returns true if the field was newly created. It is safe for concurrent use
// by multiple goroutines.
func (s *Store) HSet(key, field, value string) (bool, error) {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.data[key]
	if !ok || !entryIsLive(entry) {
		hash := NewHash()
		hash.Fields[field] = value
		shard.put(key, &Entry{
			Value: hash,
		})

		s.logAOF([]string{"HSET", key, field, value})

		return true, nil
	}

	hash, ok := entry.Value.(*Hash)
	if !ok {
		return false, ErrWrongType
	}

	hash.mu.Lock()
	defer hash.mu.Unlock()

	_, exists := hash.Fields[field]
	hash.Fields[field] = value

	s.logAOF([]string{"HSET", key, field, value})

	return !exists, nil
}

// HGet returns the value associated with field in the hash stored at key.
// It returns ErrKeyNotFound if the key does not exist (including an expired
// key, which is lazily removed) or the field does not exist.
// It is safe for concurrent use by multiple goroutines.
func (s *Store) HGet(key, field string) (string, error) {
	shard := s.getShard(key)
	shard.mu.RLock()

	entry, ok := shard.data[key]
	if !ok {
		shard.mu.RUnlock()
		return "", ErrKeyNotFound
	}

	if !entryIsLive(entry) {
		shard.purgeExpiredRLocked(key)
		return "", ErrKeyNotFound
	}

	hash, ok := entry.Value.(*Hash)
	if !ok {
		shard.mu.RUnlock()
		return "", ErrWrongType
	}

	hash.mu.RLock()
	defer hash.mu.RUnlock()
	shard.mu.RUnlock()

	value, ok := hash.Fields[field]
	if !ok {
		return "", ErrKeyNotFound
	}

	return value, nil
}

// HDel removes one or more fields from the hash stored at key and returns
// the number of fields removed. An expired key behaves as if it does not
// exist. It is safe for concurrent use by multiple goroutines.
func (s *Store) HDel(key string, fields ...string) (int, error) {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.data[key]
	if !ok || !entryIsLive(entry) {
		return 0, nil
	}

	hash, ok := entry.Value.(*Hash)
	if !ok {
		return 0, ErrWrongType
	}

	hash.mu.Lock()
	defer hash.mu.Unlock()

	count := 0
	for _, field := range fields {
		if _, ok := hash.Fields[field]; ok {
			delete(hash.Fields, field)
			s.logAOF([]string{"HDEL", key, field})
			count++
		}
	}

	return count, nil
}

// HGetAll returns a copy of all fields and values in the hash stored at key.
// An expired key is lazily removed and reported as not found.
// It is safe for concurrent use by multiple goroutines.
func (s *Store) HGetAll(key string) (map[string]string, error) {
	shard := s.getShard(key)
	shard.mu.RLock()

	entry, ok := shard.data[key]
	if !ok {
		shard.mu.RUnlock()
		return nil, ErrKeyNotFound
	}

	if !entryIsLive(entry) {
		shard.purgeExpiredRLocked(key)
		return nil, ErrKeyNotFound
	}

	hash, ok := entry.Value.(*Hash)
	if !ok {
		shard.mu.RUnlock()
		return nil, ErrWrongType
	}

	hash.mu.RLock()
	defer hash.mu.RUnlock()

	result := make(map[string]string, len(hash.Fields))
	for k, v := range hash.Fields {
		result[k] = v
	}
	shard.mu.RUnlock()

	return result, nil
}

// HLen returns the number of fields in the hash stored at key.
// An expired key is lazily removed and reported as length zero.
// It is safe for concurrent use by multiple goroutines.
func (s *Store) HLen(key string) (int, error) {
	shard := s.getShard(key)
	shard.mu.RLock()

	entry, ok := shard.data[key]
	if !ok {
		shard.mu.RUnlock()
		return 0, ErrKeyNotFound
	}

	if !entryIsLive(entry) {
		shard.purgeExpiredRLocked(key)
		return 0, ErrKeyNotFound
	}

	hash, ok := entry.Value.(*Hash)
	if !ok {
		shard.mu.RUnlock()
		return 0, ErrWrongType
	}

	hash.mu.RLock()
	defer hash.mu.RUnlock()
	n := len(hash.Fields)
	shard.mu.RUnlock()

	return n, nil
}

// GetFields returns a shallow copy of the hash fields under a read lock.
// It is safe for concurrent use by multiple goroutines.
func (h *Hash) GetFields() map[string]string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	fields := make(map[string]string, len(h.Fields))
	for k, v := range h.Fields {
		fields[k] = v
	}
	return fields
}
