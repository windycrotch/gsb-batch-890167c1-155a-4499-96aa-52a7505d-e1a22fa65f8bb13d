// Package execstore keeps a capacity-bounded list of asynchronous action
// execution records, queryable via the /api/executions endpoint.
package execstore

import (
	"sync"
	"time"
)

// Record statuses.
const (
	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
)

// DefaultCapacity is the fixed number of records kept in memory.
const DefaultCapacity = 100

// Record describes one asynchronous execution.
type Record struct {
	RequestID  string    `json:"request_id"`
	Config     string    `json:"config"`
	Rule       string    `json:"rule"`
	Status     string    `json:"status"` // running | succeeded | failed
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at,omitempty"` // zero while running
	Duration   string    `json:"duration,omitempty"`
	// ExitCode of the command/script; -1 for failures without an exit code
	// (webhook errors, timeouts, panics).
	ExitCode int    `json:"exit_code"`
	Error    string `json:"error,omitempty"`
}

// isTerminal reports whether the record has reached its final state.
// Terminal records are immutable: a late completion (e.g. a task finishing
// after the shutdown drain already marked it failed) must not flip them.
func isTerminal(status string) bool {
	return status == StatusSucceeded || status == StatusFailed
}

// Store is a mutex-guarded, capacity-bounded list of execution records.
// The zero value is not usable; create one with NewStore.
type Store struct {
	mu       sync.Mutex
	records  []Record // ordered oldest -> newest
	capacity int
}

// NewStore creates a Store holding at most capacity records.
// Non-positive capacities fall back to DefaultCapacity.
func NewStore(capacity int) *Store {
	if capacity <= 0 {
		capacity = DefaultCapacity
	}
	return &Store{
		records:  make([]Record, 0, capacity),
		capacity: capacity,
	}
}

// Add appends a new record (status running). When the store is full the
// oldest terminal record is evicted (oldest-first). Records still running
// are never evicted: if every record is running the store grows past its
// capacity rather than dropping an in-flight execution, and shrinks back
// as those records terminate and newer records arrive.
func (s *Store) Add(r Record) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.records) >= s.capacity {
		for i := range s.records {
			if isTerminal(s.records[i].Status) {
				s.records = append(s.records[:i], s.records[i+1:]...)
				break
			}
		}
	}
	s.records = append(s.records, r)
}

// Complete finalizes the newest still-running record with the given request
// ID. Records already in a terminal state are left untouched, and a record
// whose ID is unknown (evicted or never added) makes the call a silent
// no-op — a completion can never resurrect or corrupt another record.
//
// Matching the newest running record also keeps concurrent executions sane
// when two requests share an ID (e.g. relayed retries): each completion
// settles one still-open record instead of both landing on the same slot.
func (s *Store) Complete(requestID string, status string, exitCode int, errMsg string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := len(s.records) - 1; i >= 0; i-- {
		r := &s.records[i]
		if r.RequestID != requestID || r.Status != StatusRunning {
			continue
		}
		r.Status = status
		r.FinishedAt = time.Now()
		r.Duration = r.FinishedAt.Sub(r.StartedAt).Round(time.Millisecond).String()
		r.ExitCode = exitCode
		r.Error = errMsg
		return
	}
}

// FailRunning marks every still-running record as failed and returns how
// many were finalized. Called when the process shuts down with tasks still
// in flight: those tasks never report an outcome, so their records must be
// driven to a terminal state here instead of staying "running" forever.
func (s *Store) FailRunning(errMsg string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0
	now := time.Now()
	for i := range s.records {
		r := &s.records[i]
		if r.Status != StatusRunning {
			continue
		}
		r.Status = StatusFailed
		r.ExitCode = -1
		r.Error = errMsg
		r.FinishedAt = now
		r.Duration = now.Sub(r.StartedAt).Round(time.Millisecond).String()
		n++
	}
	return n
}

// Get returns the newest record with the given request ID.
func (s *Store) Get(requestID string) (Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := len(s.records) - 1; i >= 0; i-- {
		if s.records[i].RequestID == requestID {
			return s.records[i], true
		}
	}
	return Record{}, false
}

// RunningCount returns the number of records still in running state.
func (s *Store) RunningCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0
	for i := range s.records {
		if s.records[i].Status == StatusRunning {
			n++
		}
	}
	return n
}

// List returns up to limit records, newest first.
func (s *Store) List(limit int) []Record {
	s.mu.Lock()
	defer s.mu.Unlock()

	if limit <= 0 || limit > len(s.records) {
		limit = len(s.records)
	}

	out := make([]Record, 0, limit)
	for i := 0; i < limit; i++ {
		out = append(out, s.records[len(s.records)-1-i])
	}
	return out
}
