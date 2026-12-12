package engine

import (
	"fmt"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/bluvenr/hookrun/internal/config"
	"github.com/bluvenr/hookrun/internal/execstore"
)

// Lifecycle tests for the async execution path: acceptance, rejection,
// record finalization, and the shutdown drain.

func asyncLifecycleConfig(name, cmd string, exec *config.ExecutionConfig) *config.RuleConfig {
	return &config.RuleConfig{
		Name:      name,
		Async:     true,
		Execution: exec,
		Rules: []config.Rule{{
			Name:    "r1",
			Actions: []config.Action{{Type: "command", Cmd: cmd}},
		}},
	}
}

func asyncRequest(id string) *RequestData {
	return &RequestData{Headers: map[string]string{}, Query: map[string]string{}, RequestID: id}
}

// A rejection from async backpressure (429) must leave no trace on the
// rule: the running flag is cleared and the cooldown window is NOT consumed,
// so the rule accepts again the moment capacity frees up.
func TestDispatchAsync_LimitRejectionRollsBackRuleState(t *testing.T) {
	e := newTestEngine(t)
	e.asyncSem = make(chan struct{}, 1)
	e.asyncSem <- struct{}{} // occupy the only slot

	cfg := asyncLifecycleConfig("rl", "echo hi", &config.ExecutionConfig{Policy: "cooldown", CooldownSeconds: 300})
	resp := e.processConfig(cfg, asyncRequest("rej-1"))
	if resp[0].Code != 429 {
		t.Fatalf("expected 429 backpressure, got %+v", resp[0])
	}
	if e.running["rl/r1"] {
		t.Error("rejected request must not leave the task marked running")
	}
	if _, ok := e.lastRun["rl/r1"]; ok {
		t.Error("rejected request must not consume the rule's cooldown window")
	}

	// Capacity frees up: the very next request must be accepted immediately,
	// not blocked by a cooldown the rejected request would have started.
	<-e.asyncSem
	resp = e.processConfig(cfg, asyncRequest("ok-1"))
	if resp[0].Code != 202 {
		t.Fatalf("rule must accept again once capacity frees, got %+v", resp[0])
	}
	e.WaitForAsync(5 * time.Second)
}

// Under the block policy a concurrent trigger gets an explicit 409, and the
// rejection does not disturb the running task or the rule's later availability.
func TestDispatchAsync_BlockPolicyRejectsConcurrent(t *testing.T) {
	e := newTestEngine(t)
	cmd := "sleep 2"
	if runtime.GOOS == "windows" {
		cmd = "ping -n 3 127.0.0.1 >NUL"
	}
	cfg := asyncLifecycleConfig("blk", cmd, &config.ExecutionConfig{Policy: "block"})

	resp := e.processConfig(cfg, asyncRequest("first"))
	if resp[0].Code != 202 {
		t.Fatalf("first request should be accepted, got %+v", resp[0])
	}
	resp = e.processConfig(cfg, asyncRequest("second"))
	if resp[0].Code != 409 {
		t.Fatalf("concurrent request must be rejected with 409, got %+v", resp[0])
	}
	if resp[0].Config != "blk" || resp[0].Rule != "r1" {
		t.Errorf("rejection should identify config/rule, got %+v", resp[0])
	}

	e.WaitForAsync(10 * time.Second)

	// The running task finished untouched by the rejection; the rule is free.
	if e.running["blk/r1"] {
		t.Error("task should be released after completion")
	}
	resp = e.processConfig(cfg, asyncRequest("third"))
	if resp[0].Code != 202 {
		t.Fatalf("rule must accept after the previous task finished, got %+v", resp[0])
	}
	e.WaitForAsync(10 * time.Second)

	// Only accepted requests produce records: 2 accepted, 1 rejected.
	if got := len(e.execStore.List(10)); got != 2 {
		t.Errorf("expected records for the 2 accepted requests only, got %d", got)
	}
}

// Shutdown drain: tasks still in flight when the grace window closes have
// their records finalized as failed instead of staying "running" forever,
// and a late completion from the cut-off task cannot flip that final state.
func TestWaitForAsync_DrainFinalizesStuckRecords(t *testing.T) {
	e := newTestEngine(t)
	cmd := "sleep 5"
	if runtime.GOOS == "windows" {
		cmd = "ping -n 6 127.0.0.1 >NUL"
	}
	cfg := asyncLifecycleConfig("drain", cmd, nil)

	resp := e.processConfig(cfg, asyncRequest("stuck-1"))
	if resp[0].Code != 202 {
		t.Fatalf("expected 202, got %+v", resp[0])
	}
	if got := e.execStore.RunningCount(); got != 1 {
		t.Fatalf("expected 1 running record, got %d", got)
	}

	e.WaitForAsync(200 * time.Millisecond) // window closes long before the task ends

	rec, ok := e.execStore.Get("stuck-1")
	if !ok {
		t.Fatal("record must exist")
	}
	if rec.Status != execstore.StatusFailed {
		t.Errorf("stuck record must be failed by the drain, got %s", rec.Status)
	}
	if rec.ExitCode != -1 || rec.Error == "" {
		t.Errorf("drain-finalized record should carry exit -1 and a reason, got %+v", rec)
	}
	if got := e.execStore.RunningCount(); got != 0 {
		t.Errorf("no record may stay running after the drain, got %d", got)
	}

	// Let the cut-off task really finish; its late completion must not flip
	// the terminal state the drain recorded.
	e.WaitForAsync(10 * time.Second)
	rec, _ = e.execStore.Get("stuck-1")
	if rec.Status != execstore.StatusFailed {
		t.Errorf("late completion must not flip the drain's final state, got %s", rec.Status)
	}
}

// Tasks finishing inside the drain window land their real terminal state.
func TestWaitForAsync_TasksInsideWindowSettle(t *testing.T) {
	e := newTestEngine(t)
	cfg := asyncLifecycleConfig("quick", "echo done", nil)

	resp := e.processConfig(cfg, asyncRequest("q-1"))
	if resp[0].Code != 202 {
		t.Fatalf("expected 202, got %+v", resp[0])
	}
	e.WaitForAsync(15 * time.Second)

	rec, ok := e.execStore.Get("q-1")
	if !ok {
		t.Fatal("record must exist")
	}
	if rec.Status != execstore.StatusSucceeded {
		t.Errorf("task inside the window must settle succeeded, got %s (%s)", rec.Status, rec.Error)
	}
	if got := e.execStore.RunningCount(); got != 0 {
		t.Errorf("no record may stay running, got %d", got)
	}
}

// Concurrent async triggers each get an independent, queryable record; all
// records reach a terminal state shortly after the tasks end.
func TestDispatchAsync_ConcurrentRecordsIndependent(t *testing.T) {
	e := newTestEngine(t)
	cfg := asyncLifecycleConfig("conc", "echo hi", &config.ExecutionConfig{Policy: "always"})

	const n = 32
	var wg sync.WaitGroup
	ids := make([]string, n)
	lat := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start := time.Now()
			resp := e.processConfig(cfg, asyncRequest(""))
			lat[i] = time.Since(start)
			if resp[0].Code != 202 {
				t.Errorf("request %d should be accepted, got %+v", i, resp[0])
				return
			}
			ids[i] = resp[0].RequestID
		}(i)
	}
	wg.Wait()

	// Acceptance latency budget: P95 <= 50ms, P99 <= 120ms.
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p95 := lat[n*95/100-1]
	p99 := lat[n-1]
	if p95 > 50*time.Millisecond {
		t.Errorf("accept P95 = %v, want <= 50ms", p95)
	}
	if p99 > 120*time.Millisecond {
		t.Errorf("accept P99 = %v, want <= 120ms", p99)
	}

	// Every accepted request produced its own record with a unique ID.
	seen := map[string]bool{}
	for i, id := range ids {
		if id == "" {
			t.Fatalf("request %d got no request_id", i)
		}
		if seen[id] {
			t.Fatalf("duplicate request_id %s", id)
		}
		seen[id] = true
	}

	e.WaitForAsync(30 * time.Second)

	// Within 2s of all tasks ending, every record must be terminal.
	time.Sleep(2 * time.Second)
	if got := e.execStore.RunningCount(); got != 0 {
		t.Errorf("running records after tasks ended: %d", got)
	}
	list := e.execStore.List(100)
	if len(list) != n {
		t.Fatalf("expected %d records, got %d", n, len(list))
	}
	for _, r := range list {
		if r.Status != execstore.StatusSucceeded && r.Status != execstore.StatusFailed {
			t.Errorf("record %s not terminal: %s", r.RequestID, r.Status)
		}
	}
}

// A failed async action lands a failed record with the real exit code and
// error, not a generic success.
func TestDispatchAsync_FailureRecordCarriesExitCode(t *testing.T) {
	e := newTestEngine(t)
	cfg := asyncLifecycleConfig("fail", "exit 3", nil)

	resp := e.processConfig(cfg, asyncRequest("fail-1"))
	if resp[0].Code != 202 {
		t.Fatalf("expected 202, got %+v", resp[0])
	}
	e.WaitForAsync(10 * time.Second)

	rec, ok := e.execStore.Get("fail-1")
	if !ok {
		t.Fatal("record must exist")
	}
	if rec.Status != execstore.StatusFailed {
		t.Errorf("expected failed, got %s", rec.Status)
	}
	if rec.ExitCode != 3 {
		t.Errorf("expected real exit code 3, got %d", rec.ExitCode)
	}
	if rec.Error == "" {
		t.Error("failure record must carry an error message")
	}
}

// Sanity: the accept path stays non-blocking even when the async queue is
// full — 32 concurrent requests against a saturated queue all get a fast,
// explicit 429.
func TestDispatchAsync_SaturatedQueueFastRejection(t *testing.T) {
	e := newTestEngine(t)
	e.asyncSem = make(chan struct{}, 1)
	e.asyncSem <- struct{}{}

	cfg := asyncLifecycleConfig("sat", "echo never", &config.ExecutionConfig{Policy: "always"})
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp := e.processConfig(cfg, asyncRequest(fmt.Sprintf("sat-%d", i)))
			if resp[0].Code != 429 {
				t.Errorf("expected 429, got %+v", resp[0])
			}
		}(i)
	}
	wg.Wait()
	if el := time.Since(start); el > 2*time.Second {
		t.Errorf("32 concurrent rejections took %v, accept path must stay fast", el)
	}
	if got := len(e.execStore.List(100)); got != 0 {
		t.Errorf("rejected requests must not create records, got %d", got)
	}
}
