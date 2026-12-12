package execstore

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestNewStore_DefaultCapacity(t *testing.T) {
	s := NewStore(0)
	if s.capacity != DefaultCapacity {
		t.Errorf("expected default capacity %d, got %d", DefaultCapacity, s.capacity)
	}
}

func TestAddAndList(t *testing.T) {
	s := NewStore(10)
	for i := 0; i < 3; i++ {
		s.Add(Record{RequestID: fmt.Sprintf("req-%d", i), Config: "cfg", Rule: "rule", Status: StatusRunning, StartedAt: time.Now()})
	}
	list := s.List(10)
	if len(list) != 3 {
		t.Fatalf("expected 3 records, got %d", len(list))
	}
	// Newest first
	if list[0].RequestID != "req-2" || list[2].RequestID != "req-0" {
		t.Errorf("unexpected order: %v / %v", list[0].RequestID, list[2].RequestID)
	}
}

func TestList_LimitClamping(t *testing.T) {
	s := NewStore(10)
	for i := 0; i < 5; i++ {
		s.Add(Record{RequestID: fmt.Sprintf("req-%d", i), Status: StatusRunning, StartedAt: time.Now()})
	}
	if got := len(s.List(2)); got != 2 {
		t.Errorf("limit=2: expected 2, got %d", got)
	}
	if got := len(s.List(0)); got != 5 {
		t.Errorf("limit=0: expected all 5, got %d", got)
	}
	if got := len(s.List(100)); got != 5 {
		t.Errorf("limit=100: expected all 5, got %d", got)
	}
}

func TestRingEviction(t *testing.T) {
	s := NewStore(3)
	for i := 0; i < 5; i++ {
		s.Add(Record{RequestID: fmt.Sprintf("req-%d", i), Status: StatusSucceeded, StartedAt: time.Now()})
	}
	list := s.List(10)
	if len(list) != 3 {
		t.Fatalf("expected 3 records after eviction, got %d", len(list))
	}
	// Only the 3 newest survive, newest first
	want := []string{"req-4", "req-3", "req-2"}
	for i, w := range want {
		if list[i].RequestID != w {
			t.Errorf("slot %d: expected %s, got %s", i, w, list[i].RequestID)
		}
	}
}

// Eviction is oldest-first but must never drop a record that is still
// running: a finished record is evicted even when it is newer than a
// running one.
func TestEvictionSkipsRunning(t *testing.T) {
	s := NewStore(3)
	s.Add(Record{RequestID: "running-old", Status: StatusRunning, StartedAt: time.Now()})
	s.Add(Record{RequestID: "done-1", Status: StatusSucceeded, StartedAt: time.Now()})
	s.Add(Record{RequestID: "done-2", Status: StatusFailed, StartedAt: time.Now()})

	s.Add(Record{RequestID: "new", Status: StatusRunning, StartedAt: time.Now()})

	list := s.List(10)
	if len(list) != 3 {
		t.Fatalf("expected 3 records, got %d", len(list))
	}
	ids := map[string]bool{}
	for _, r := range list {
		ids[r.RequestID] = true
	}
	if !ids["running-old"] {
		t.Error("running record must never be evicted")
	}
	if ids["done-1"] {
		t.Error("oldest terminal record should have been evicted first")
	}
	if !ids["done-2"] || !ids["new"] {
		t.Error("newer records must survive eviction")
	}
}

// When every record is still running there is nothing evictable: the store
// grows past capacity instead of losing an in-flight execution.
func TestEvictionAllRunningGrows(t *testing.T) {
	s := NewStore(2)
	for i := 0; i < 4; i++ {
		s.Add(Record{RequestID: fmt.Sprintf("req-%d", i), Status: StatusRunning, StartedAt: time.Now()})
	}
	if got := len(s.List(10)); got != 4 {
		t.Fatalf("all 4 running records must be kept, got %d", got)
	}
	// Every one of them must still be completable.
	for i := 0; i < 4; i++ {
		id := fmt.Sprintf("req-%d", i)
		s.Complete(id, StatusSucceeded, 0, "")
	}
	if got := s.RunningCount(); got != 0 {
		t.Errorf("expected 0 running, got %d", got)
	}
	// Once terminal, normal eviction shrinks the store back to capacity.
	s.Add(Record{RequestID: "req-new", Status: StatusRunning, StartedAt: time.Now()})
	if got := len(s.List(10)); got != 4 {
		t.Errorf("expected store to shrink back towards capacity, got %d records", got)
	}
}

func TestComplete(t *testing.T) {
	s := NewStore(10)
	s.Add(Record{RequestID: "req-x", Config: "cfg", Rule: "r", Status: StatusRunning, StartedAt: time.Now()})
	s.Complete("req-x", StatusFailed, 42, "boom")

	list := s.List(10)
	if len(list) != 1 {
		t.Fatalf("expected 1 record, got %d", len(list))
	}
	r := list[0]
	if r.Status != StatusFailed {
		t.Errorf("expected status failed, got %s", r.Status)
	}
	if r.ExitCode != 42 {
		t.Errorf("expected exit code 42, got %d", r.ExitCode)
	}
	if r.Error != "boom" {
		t.Errorf("expected error 'boom', got %q", r.Error)
	}
	if r.FinishedAt.IsZero() {
		t.Error("finished_at should be set")
	}
	if r.Duration == "" {
		t.Error("duration should be set")
	}
}

func TestComplete_EvictedIsNoop(t *testing.T) {
	s := NewStore(2)
	s.Add(Record{RequestID: "req-0", Status: StatusSucceeded, StartedAt: time.Now()})
	s.Add(Record{RequestID: "req-1", Status: StatusSucceeded, StartedAt: time.Now()})
	s.Add(Record{RequestID: "req-2", Status: StatusRunning, StartedAt: time.Now()}) // evicts req-0

	// Must not panic and must not touch the wrong record
	s.Complete("req-0", StatusFailed, 1, "should not apply")

	list := s.List(10)
	for _, r := range list {
		if r.RequestID == "req-0" {
			t.Error("evicted record should not be present")
		}
		if r.Status == StatusFailed && r.RequestID != "req-1" {
			t.Errorf("completion leaked onto wrong record %s", r.RequestID)
		}
	}
}

// A terminal record is final: a late completion (e.g. a task reporting after
// the shutdown drain already marked it failed) must not flip the state.
func TestComplete_TerminalIsImmutable(t *testing.T) {
	s := NewStore(10)
	s.Add(Record{RequestID: "req-x", Status: StatusRunning, StartedAt: time.Now()})
	s.Complete("req-x", StatusFailed, -1, "shutdown")
	s.Complete("req-x", StatusSucceeded, 0, "")

	r, ok := s.Get("req-x")
	if !ok {
		t.Fatal("record should exist")
	}
	if r.Status != StatusFailed || r.Error != "shutdown" {
		t.Errorf("terminal record must not be overwritten, got %+v", r)
	}
}

// Two concurrent executions sharing a request ID (relayed retries) get
// independent records; each completion settles one still-running record.
func TestComplete_DuplicateRequestIDs(t *testing.T) {
	s := NewStore(10)
	s.Add(Record{RequestID: "dup", Config: "c", Rule: "r", Status: StatusRunning, StartedAt: time.Now()})
	s.Add(Record{RequestID: "dup", Config: "c", Rule: "r", Status: StatusRunning, StartedAt: time.Now()})

	s.Complete("dup", StatusSucceeded, 0, "")
	if got := s.RunningCount(); got != 1 {
		t.Fatalf("first completion should settle exactly one record, %d still running", got)
	}
	s.Complete("dup", StatusFailed, 3, "boom")
	if got := s.RunningCount(); got != 0 {
		t.Fatalf("second completion should settle the other record, %d still running", got)
	}
	list := s.List(10)
	if len(list) != 2 {
		t.Fatalf("both records must be kept, got %d", len(list))
	}
	statuses := map[string]bool{}
	for _, r := range list {
		statuses[r.Status] = true
	}
	if !statuses[StatusSucceeded] || !statuses[StatusFailed] {
		t.Errorf("expected one succeeded and one failed record, got %+v", list)
	}
}

func TestFailRunning(t *testing.T) {
	s := NewStore(10)
	s.Add(Record{RequestID: "done", Status: StatusSucceeded, StartedAt: time.Now()})
	s.Add(Record{RequestID: "stuck-1", Status: StatusRunning, StartedAt: time.Now()})
	s.Add(Record{RequestID: "stuck-2", Status: StatusRunning, StartedAt: time.Now()})

	n := s.FailRunning("shutdown")
	if n != 2 {
		t.Errorf("expected 2 records finalized, got %d", n)
	}
	if got := s.RunningCount(); got != 0 {
		t.Errorf("no record may stay running, got %d", got)
	}
	for _, r := range s.List(10) {
		if r.RequestID == "done" && r.Status != StatusSucceeded {
			t.Error("terminal records must not be touched")
		}
		if r.RequestID == "stuck-1" || r.RequestID == "stuck-2" {
			if r.Status != StatusFailed || r.Error != "shutdown" || r.ExitCode != -1 {
				t.Errorf("stuck record should be failed with the reason, got %+v", r)
			}
			if r.FinishedAt.IsZero() || r.Duration == "" {
				t.Error("finalized record needs finished_at and duration")
			}
		}
	}
}

func TestGet(t *testing.T) {
	s := NewStore(10)
	if _, ok := s.Get("nope"); ok {
		t.Error("unknown ID must not be found")
	}
	s.Add(Record{RequestID: "req-a", Status: StatusRunning, StartedAt: time.Now()})
	r, ok := s.Get("req-a")
	if !ok || r.Status != StatusRunning {
		t.Errorf("expected running record, got %+v ok=%v", r, ok)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := NewStore(50)
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				id := fmt.Sprintf("req-%d-%d", base, j)
				s.Add(Record{RequestID: id, Status: StatusRunning, StartedAt: time.Now()})
				s.Complete(id, StatusSucceeded, 0, "")
				_ = s.List(10)
			}
		}(i)
	}
	wg.Wait()

	list := s.List(100)
	if len(list) != 50 {
		t.Errorf("expected 50 records in store, got %d", len(list))
	}
	if got := s.RunningCount(); got != 0 {
		t.Errorf("all records should be terminal, %d still running", got)
	}
}
