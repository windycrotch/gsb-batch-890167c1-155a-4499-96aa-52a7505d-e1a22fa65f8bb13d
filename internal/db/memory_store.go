package db

import (
	"context"
	"sync"

	"github.com/dionysia-dev/dionysia/internal/db/model"
	"github.com/google/uuid"
)

// MemoryInputStore is a concurrency-safe in-process InputStore used by the
// local verification service and unit tests. It preserves the same
// GetInput/CreateInput/DeleteInput contract as the Postgres implementation,
// including preloaded profile slices.
type MemoryInputStore struct {
	mu     sync.RWMutex
	inputs map[uuid.UUID]model.Input
}

// NewMemoryInputStore creates an empty in-memory input store.
func NewMemoryInputStore() *MemoryInputStore {
	return &MemoryInputStore{inputs: make(map[uuid.UUID]model.Input)}
}

// Seed inserts copies of the given inputs (with their profiles) and returns
// the store for chaining.
func (s *MemoryInputStore) Seed(inputs ...model.Input) *MemoryInputStore {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, in := range inputs {
		s.inputs[in.ID] = cloneInput(in)
	}

	return s
}

// CreateInput implements InputStore.
func (s *MemoryInputStore) CreateInput(_ context.Context, input *model.Input) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.inputs[input.ID] = cloneInput(*input)

	return nil
}

// GetInput implements InputStore.
func (s *MemoryInputStore) GetInput(_ context.Context, id uuid.UUID) (model.Input, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	input, ok := s.inputs[id]
	if !ok {
		return model.Input{}, ErrNotFound
	}

	return cloneInput(input), nil
}

// DeleteInput implements InputStore.
func (s *MemoryInputStore) DeleteInput(_ context.Context, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.inputs, id)

	return nil
}

func cloneInput(in model.Input) model.Input {
	clone := in

	if in.AudioProfiles != nil {
		clone.AudioProfiles = append([]model.AudioProfile(nil), in.AudioProfiles...)
	}

	if in.VideoProfiles != nil {
		clone.VideoProfiles = append([]model.VideoProfile(nil), in.VideoProfiles...)
	}

	return clone
}

var _ InputStore = (*MemoryInputStore)(nil)
