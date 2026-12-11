package services

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/emoss08/gtc/internal/infrastructure/server"
)

// This file is the acceptance suite for the stall-convergence / shutdown
// budget change. Every test is self-contained: it uses in-memory sinks only,
// so the whole package runs repeatedly with no PostgreSQL, Redis or network.

// acceptSink is a controllable downstream: it can be down (every call fails
// as an availability error), delay or block inside Process (to exercise
// cancellation), reject chosen event IDs with a Permanent data error, and it
// records exactly what it applied and how often it was called.
type acceptSink struct {
	name string

	mu         sync.Mutex
	down       bool
	downMsg    string
	delay      time.Duration
	block      chan struct{}
	reject     map[string]string
	applied    []string
	applyCount map[string]int
	calls      int
	limit      int // 0 => the sink has no smaller delivery unit
	entered    chan struct{}
}

func newAcceptSink(name string) *acceptSink {
	return &acceptSink{
		name:       name,
		reject:     make(map[string]string),
		applyCount: make(map[string]int),
		entered:    make(chan struct{}, 64),
	}
}

func (s *acceptSink) Name() string                     { return s.name }
func (s *acceptSink) Initialize(context.Context) error { return nil }
func (s *acceptSink) Shutdown(context.Context) error   { return nil }

// MaxBatchEvents makes the service split batches into pieces of s.limit
// before calling Process, matching a sink whose delivery unit is smaller
// than a batch (e.g. the one-event webhook).
func (s *acceptSink) MaxBatchEvents() int { return s.limit }

func (s *acceptSink) HealthCheck(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		msg := s.downMsg
		if msg == "" {
			msg = "connection refused"
		}
		return domain.Unavailable(errors.New(s.name + ": " + msg))
	}
	return nil
}

func (s *acceptSink) Process(ctx context.Context, events []domain.CDCEvent) error {
	s.mu.Lock()
	s.calls++
	select {
	case s.entered <- struct{}{}:
	default:
	}
	down := s.down
	msg := s.downMsg
	delay := s.delay
	block := s.block
	reject := make(map[string]string, len(s.reject))
	for id, m := range s.reject {
		reject[id] = m
	}
	s.mu.Unlock()

	// An unavailable destination refuses immediately: it must not pay the
	// healthy-write delay below, otherwise a recovery flip racing an in-flight
	// failed attempt would inflate the measured recovery latency.
	if down {
		if msg == "" {
			msg = "connection refused"
		}
		return domain.Unavailable(fmt.Errorf("%s: %s", s.name, msg))
	}

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range events {
		if cause, ok := reject[e.ID]; ok {
			return domain.Permanent(errors.New(cause))
		}
	}
	for _, e := range events {
		s.applied = append(s.applied, e.ID)
		s.applyCount[e.ID]++
	}
	return nil
}

func (s *acceptSink) setDown(down bool) {
	s.mu.Lock()
	s.down = down
	s.mu.Unlock()
}

func (s *acceptSink) setDownMessage(msg string) {
	s.mu.Lock()
	s.down = true
	s.downMsg = msg
	s.mu.Unlock()
}

func (s *acceptSink) setDelay(d time.Duration) {
	s.mu.Lock()
	s.delay = d
	s.mu.Unlock()
}

func (s *acceptSink) setBlock(ch chan struct{}) {
	s.mu.Lock()
	s.block = ch
	s.mu.Unlock()
}

func (s *acceptSink) setReject(eventID, cause string) {
	s.mu.Lock()
	s.reject[eventID] = cause
	s.mu.Unlock()
}

func (s *acceptSink) setLimit(limit int) {
	s.mu.Lock()
	s.limit = limit
	s.mu.Unlock()
}

func (s *acceptSink) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *acceptSink) appliedIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.applied)
}

func (s *acceptSink) applyCountOf(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyCount[id]
}

// waitEntered waits until Process has been entered at least once.
func (s *acceptSink) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-s.entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("sink %s Process was never entered", s.name)
	}
}

// acceptSegmentSink fails the segment containing failTarget exactly
// failTimes times, then applies every segment. It records the exact sequence
// of segments handed to Process so retry accounting can be checked.
type acceptSegmentSink struct {
	name       string
	limit      int
	failTarget string
	failLeft   int

	mu         sync.Mutex
	segments   [][]string
	applyCount map[string]int
	failures   int
	failSignal chan struct{}
}

func newAcceptSegmentSink(name string, limit int, failTarget string, failTimes int) *acceptSegmentSink {
	return &acceptSegmentSink{
		name:       name,
		limit:      limit,
		failTarget: failTarget,
		failLeft:   failTimes,
		applyCount: make(map[string]int),
		failSignal: make(chan struct{}, 64),
	}
}

func (s *acceptSegmentSink) Name() string                      { return s.name }
func (s *acceptSegmentSink) Initialize(context.Context) error  { return nil }
func (s *acceptSegmentSink) Shutdown(context.Context) error    { return nil }
func (s *acceptSegmentSink) HealthCheck(context.Context) error { return nil }
func (s *acceptSegmentSink) MaxBatchEvents() int               { return s.limit }

func (s *acceptSegmentSink) Process(_ context.Context, events []domain.CDCEvent) error {
	ids := make([]string, len(events))
	for i, e := range events {
		ids[i] = e.ID
	}

	s.mu.Lock()
	s.segments = append(s.segments, slices.Clone(ids))
	failing := false
	for _, id := range ids {
		if id == s.failTarget && s.failLeft > 0 {
			s.failLeft--
			s.failures++
			failing = true
			break
		}
	}
	s.mu.Unlock()

	if failing {
		select {
		case s.failSignal <- struct{}{}:
		default:
		}
		return domain.Unavailable(errors.New("segment 503 unavailable"))
	}

	s.mu.Lock()
	for _, id := range ids {
		s.applyCount[id]++
	}
	s.mu.Unlock()
	return nil
}

func (s *acceptSegmentSink) applyCountOf(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyCount[id]
}

func (s *acceptSegmentSink) snapshot() (segments [][]string, apply map[string]int, failures int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	segments = make([][]string, len(s.segments))
	for i := range s.segments {
		segments[i] = slices.Clone(s.segments[i])
	}
	apply = make(map[string]int, len(s.applyCount))
	for id, n := range s.applyCount {
		apply[id] = n
	}
	return segments, apply, s.failures
}

// acceptPerfSink is a zero-contention sink for latency measurements.
type acceptPerfSink struct {
	name      string
	delivered atomic.Int64
}

func (s *acceptPerfSink) Name() string                      { return s.name }
func (s *acceptPerfSink) Initialize(context.Context) error  { return nil }
func (s *acceptPerfSink) Shutdown(context.Context) error    { return nil }
func (s *acceptPerfSink) HealthCheck(context.Context) error { return nil }
func (s *acceptPerfSink) Process(_ context.Context, events []domain.CDCEvent) error {
	s.delivered.Add(int64(len(events)))
	return nil
}

// newAcceptService builds a CDC service with discarded logs and registers a
// cleanup that always stops it within a second.
func newAcceptService(t *testing.T, cfg CDCServiceConfig, sinks ...domain.Sink) *cdcService {
	t.Helper()
	if cfg.ShutdownBudget <= 0 {
		cfg.ShutdownBudget = 2 * time.Second
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := NewCDCService(CDCServiceParams{
		WALReader: fakeWALReader{},
		Registry:  NewSinkRegistryWithSinks(RegistryParams{Sinks: sinks}),
		Logger:    logger,
		Config:    cfg,
	}).(*cdcService)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	return svc
}

func acceptEvents(prefix string, n int) []domain.CDCEvent {
	out := make([]domain.CDCEvent, n)
	for i := 0; i < n; i++ {
		out[i] = domain.CDCEvent{
			ID:        fmt.Sprintf("%s-%03d", prefix, i),
			Operation: domain.OperationInsert,
			Schema:    "public",
			Table:     "shipments",
			NewData:   map[string]any{"id": i, "sku": fmt.Sprintf("SKU-%d", i)},
			Metadata:  domain.EventMetadata{LSN: fmt.Sprintf("0/%X", 1000+i)},
		}
	}
	return out
}

func acceptTableEvent(schema, table, id string) domain.CDCEvent {
	return domain.CDCEvent{
		ID:        id,
		Operation: domain.OperationInsert,
		Schema:    schema,
		Table:     table,
		NewData:   map[string]any{"id": id},
		Metadata:  domain.EventMetadata{LSN: id},
	}
}

// acceptRunAsync runs handleBatch in a goroutine and returns the result channel.
func acceptRunAsync(svc *cdcService, events []domain.CDCEvent) <-chan error {
	res := make(chan error, 1)
	go func() { res <- svc.handleBatch(context.Background(), events) }()
	return res
}

func acceptWaitResult(t *testing.T, res <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-res:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

func acceptWaitStalls(t *testing.T, svc *cdcService, want int) []domain.SinkStall {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := svc.Stalls()
		if len(st) == want {
			return st
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d stalls, got %+v", want, svc.Stalls())
	return nil
}

func percentile(durations []time.Duration, p float64) time.Duration {
	sorted := slices.Clone(durations)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// A1: after a downstream takes data again, its stall record, attempt count
// and the readiness verdict converge within the single successful delivery;
// a later outage starts from a clean record with no old error residue.
func TestStallRecoveryConverges(t *testing.T) {
	var changeMu sync.Mutex
	var changes []string
	var enterAttempts []int

	sink := newAcceptSink("search-index")
	sink.setDown(true)
	var svc *cdcService
	svc = newAcceptService(t, CDCServiceConfig{
		ParallelSinks:       true,
		StallBackoffInitial: time.Millisecond,
		StallBackoffMax:     2 * time.Millisecond,
		OnStallChange: func(name string, stalled bool) {
			changeMu.Lock()
			defer changeMu.Unlock()
			changes = append(changes, fmt.Sprintf("%s:%v", name, stalled))
			if stalled {
				for _, st := range svc.Stalls() {
					if st.Sink == name {
						enterAttempts = append(enterAttempts, st.Attempts)
					}
				}
			}
		},
	}, sink)

	res := acceptRunAsync(svc, []domain.CDCEvent{batch("rec-1")[0]})
	stalls := acceptWaitStalls(t, svc, 1)
	if stalls[0].Sink != "search-index" || stalls[0].Attempts < 1 || stalls[0].Error == "" {
		t.Fatalf("unexpected initial stall: %+v", stalls[0])
	}
	firstSince := stalls[0].Since

	sink.setDown(false)
	if err := acceptWaitResult(t, res, "recovered batch"); err != nil {
		t.Fatalf("the held batch must succeed after recovery: %v", err)
	}
	if got := svc.Stalls(); len(got) != 0 {
		t.Fatalf("stall record must be gone after one successful delivery, got %+v", got)
	}
	if got := sink.appliedIDs(); !slices.Equal(got, []string{"rec-1"}) {
		t.Fatalf("recovered sink applied %v, want [rec-1]", got)
	}

	changeMu.Lock()
	wantChanges := []string{"search-index:true", "search-index:false"}
	if !slices.Equal(changes, wantChanges) {
		t.Fatalf("stall change callbacks = %v, want %v", changes, wantChanges)
	}
	changeMu.Unlock()

	// A second, distinct outage must start a fresh episode: the attempt
	// counter resets to one and the new error replaces the old one.
	sink.setDownMessage("disk full on index writer")
	res2 := acceptRunAsync(svc, []domain.CDCEvent{batch("rec-2")[0]})
	stalls2 := acceptWaitStalls(t, svc, 1)
	if stalls2[0].Sink != "search-index" {
		t.Fatalf("second outage must name the sink, got %+v", stalls2)
	}
	if !strings.Contains(stalls2[0].Error, "disk full on index writer") {
		t.Fatalf("stall error must be the new failure, got %q", stalls2[0].Error)
	}
	if !stalls2[0].Since.After(firstSince) {
		t.Fatal("a new outage must record a fresh Since timestamp")
	}

	sink.setDown(false)
	if err := acceptWaitResult(t, res2, "second recovered batch"); err != nil {
		t.Fatalf("second held batch must succeed: %v", err)
	}
	if got := svc.Stalls(); len(got) != 0 {
		t.Fatalf("second stall must clear after recovery, got %+v", got)
	}
	if got := sink.appliedIDs(); !slices.Equal(got, []string{"rec-1", "rec-2"}) {
		t.Fatalf("applied %v, want [rec-1 rec-2]", got)
	}

	changeMu.Lock()
	defer changeMu.Unlock()
	if !slices.Equal(enterAttempts, []int{1, 1}) {
		t.Fatalf("each outage episode must start its attempt count at 1 (no residue), got %v", enterAttempts)
	}
	if len(changes) != 4 || changes[2] != "search-index:true" || changes[3] != "search-index:false" {
		t.Fatalf("expected two enter/leave transition pairs, got %v", changes)
	}
}

// A2: a batch split by the sink's delivery unit retries only the segment that
// failed; segments already delivered are never posted again and the stall
// attempt count reflects the failed segment rounds.
func TestStallPartialDeliveryCount(t *testing.T) {
	const segmentSize = 2
	seg := newAcceptSegmentSink("webhook", segmentSize, "seg-02", 2)
	svc := newAcceptService(t, CDCServiceConfig{
		ParallelSinks:       false,
		StallBackoffInitial: 120 * time.Millisecond,
		StallBackoffMax:     120 * time.Millisecond,
	}, seg)

	events := acceptEvents("seg", 6) // ids seg-00..seg-05; segments of two
	for i := range events {
		events[i].ID = fmt.Sprintf("seg-%02d", i)
	}

	res := acceptRunAsync(svc, events)

	// First record: the middle segment [seg-02 seg-03] failed once; the
	// leading segment [seg-00 seg-01] was already delivered.
	st := acceptWaitStalls(t, svc, 1)[0]
	if st.Attempts != 1 {
		t.Fatalf("first stall record must count the single failed segment round, got attempts=%d", st.Attempts)
	}
	if n := seg.applyCountOf("seg-00"); n != 1 {
		t.Fatalf("successful leading segment must be delivered once, seg-00 count=%d", n)
	}
	if n := seg.applyCountOf("seg-02"); n != 0 {
		t.Fatalf("the failed segment must not be marked applied, seg-02 count=%d", n)
	}

	// The same failed segment fails one more round; the published count must
	// be exactly two — one per failed attempt of that segment, not per event
	// or per already-successful segment.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got := svc.Stalls(); len(got) == 1 && got[0].Attempts == 2 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	got := svc.Stalls()
	if len(got) != 1 || got[0].Attempts != 2 {
		t.Fatalf("stall attempts must reach exactly 2 for the two failed segment rounds, got %+v", got)
	}

	if err := acceptWaitResult(t, res, "segmented batch"); err != nil {
		t.Fatalf("the segmented batch must eventually succeed: %v", err)
	}
	if stalls := svc.Stalls(); len(stalls) != 0 {
		t.Fatalf("stall must clear after the failed segment succeeds, got %+v", stalls)
	}

	wantSegments := [][]string{
		{"seg-00", "seg-01"}, // leading segment, delivered once
		{"seg-02", "seg-03"}, // failed segment: failure #1 (initial delivery)
		{"seg-02", "seg-03"}, // failed segment: failure #2 (first hold retry)
		{"seg-02", "seg-03"}, // failed segment succeeds on retry
		{"seg-04", "seg-05"}, // trailing segment, delivered once
	}
	segments, apply, failures := seg.snapshot()
	if !slices.EqualFunc(segments, wantSegments, func(a, b []string) bool { return slices.Equal(a, b) }) {
		t.Fatalf("segment call sequence:\n got %v\nwant %v", segments, wantSegments)
	}
	if failures != 2 {
		t.Fatalf("only the failed segment may count failures, got %d", failures)
	}
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("seg-%02d", i)
		if apply[id] != 1 {
			t.Errorf("event %s must be applied exactly once (successful segments not repeated), got %d", id, apply[id])
		}
	}
}

// A3: with several downstreams failing and recovering in interleaved order,
// every poll exposes exactly the currently unavailable set in the same
// lexicographic order; repeated runs (-count=5) stay stable.
func TestStallConcurrentOrdering(t *testing.T) {
	// Registered in a deliberately non-sorted order; the registry itself
	// stores sinks in a map, so registration order must not leak into output.
	names := []string{"zeta-sink", "alpha-sink", "mid-sink", "beta-sink", "gamma-sink"}
	wantOrder := []string{"alpha-sink", "beta-sink", "gamma-sink", "mid-sink", "zeta-sink"}

	sinks := make(map[string]*acceptSink, len(names))
	ifaces := make([]domain.Sink, 0, len(names))
	for _, name := range names {
		s := newAcceptSink(name)
		s.setDown(true)
		sinks[name] = s
		ifaces = append(ifaces, s)
	}

	svc := newAcceptService(t, CDCServiceConfig{
		ParallelSinks:       true,
		StallBackoffInitial: 2 * time.Millisecond,
		StallBackoffMax:     5 * time.Millisecond,
	}, ifaces...)

	res := acceptRunAsync(svc, acceptEvents("conc", 500))
	acceptWaitStalls(t, svc, len(names))

	// Tight repeated polls: the exposed list must be the full down set and
	// its order must be byte-for-byte stable across every observation.
	var firstOrder []string
	for poll := 0; poll < 100; poll++ {
		st := svc.Stalls()
		var order []string
		set := map[string]bool{}
		for _, s := range st {
			order = append(order, s.Sink)
			set[s.Sink] = true
		}
		if !slices.Equal(order, wantOrder) {
			t.Fatalf("poll %d: stall order %v, want stable sorted %v", poll, order, wantOrder)
		}
		if len(set) != len(names) {
			t.Fatalf("poll %d: exposed set %v != all down sinks", poll, set)
		}
		if firstOrder == nil {
			firstOrder = order
		} else if !slices.Equal(order, firstOrder) {
			t.Fatalf("order drifted between polls: %v vs %v", firstOrder, order)
		}
		time.Sleep(time.Millisecond)
	}

	// Recover one at a time in a shuffled order; after each recovery the
	// exposed list must equal the remaining down set, sorted.
	recoverOrder := []string{"gamma-sink", "alpha-sink", "zeta-sink", "beta-sink", "mid-sink"}
	down := map[string]bool{}
	for _, n := range names {
		down[n] = true
	}
	for _, name := range recoverOrder {
		sinks[name].setDown(false)
		delete(down, name)

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			st := svc.Stalls()
			var order []string
			ok := len(st) == len(down)
			for _, s := range st {
				order = append(order, s.Sink)
				if !down[s.Sink] {
					ok = false
				}
			}
			want := make([]string, 0, len(down))
			for n := range down {
				want = append(want, n)
			}
			sort.Strings(want)
			if ok && slices.Equal(order, want) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("after %s recovered, stalls %v do not match remaining down set %v", name, order, want)
			}
			time.Sleep(time.Millisecond)
		}
	}

	if err := acceptWaitResult(t, res, "concurrent batch"); err != nil {
		t.Fatalf("all sinks recovered; batch must succeed: %v", err)
	}
	if st := svc.Stalls(); len(st) != 0 {
		t.Fatalf("stall list must be empty after all recover, got %+v", st)
	}
	for _, name := range names {
		if got := sinks[name].appliedIDs(); len(got) != 500 {
			t.Errorf("sink %s applied %d events, want 500", name, len(got))
		}
	}
}

// A4: on a stop signal a waiting downstream ends its wait within the 2s
// budget, the held batch fails (position not confirmed), and no delivery
// happens after Stop returns — both for a backoff wait and for a delivery
// blocked in a context-aware sink.
func TestStopBudget(t *testing.T) {
	t.Run("interrupts long backoff wait", func(t *testing.T) {
		sink := newAcceptSink("waiting-sink")
		sink.setDown(true)
		svc := newAcceptService(t, CDCServiceConfig{
			ParallelSinks:       true,
			StallBackoffInitial: 30 * time.Second, // far beyond the shutdown budget
			StallBackoffMax:     30 * time.Second,
		}, sink)

		res := acceptRunAsync(svc, []domain.CDCEvent{batch("stop-1")[0]})
		acceptWaitStalls(t, svc, 1)

		beforeCalls := sink.callCount()
		start := time.Now()
		stopErr := svc.Stop(context.Background())
		elapsed := time.Since(start)
		if stopErr != nil {
			t.Fatalf("Stop returned %v", stopErr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("Stop took %s; the 2s shutdown budget was exceeded", elapsed)
		}
		t.Logf("Stop returned after %s", elapsed)

		err := acceptWaitResult(t, res, "held batch after stop")
		if !errors.Is(err, domain.ErrSinkProcessFailed) {
			t.Fatalf("a stopped held batch must fail so the position is not confirmed, got %v", err)
		}

		// No further delivery may occur once exit completed.
		time.Sleep(150 * time.Millisecond)
		if after := sink.callCount(); after != beforeCalls {
			t.Fatalf("sink received %d calls after Stop (before=%d); no delivery is allowed after exit", after, beforeCalls)
		}
	})

	t.Run("cancels in-flight blocked delivery", func(t *testing.T) {
		block := make(chan struct{})
		t.Cleanup(func() { close(block) })
		sink := newAcceptSink("blocked-sink")
		sink.setBlock(block) // Process blocks until ctx is canceled or block closes
		svc := newAcceptService(t, CDCServiceConfig{
			StallBackoffInitial: time.Millisecond,
			StallBackoffMax:     time.Millisecond,
		}, sink)

		res := acceptRunAsync(svc, []domain.CDCEvent{batch("stop-2")[0]})
		sink.waitEntered(t)

		start := time.Now()
		if err := svc.Stop(context.Background()); err != nil {
			t.Fatalf("Stop returned %v", err)
		}
		elapsed := time.Since(start)
		if elapsed > 2*time.Second {
			t.Fatalf("Stop took %s while a delivery was in flight; budget exceeded", elapsed)
		}

		err := acceptWaitResult(t, res, "canceled in-flight batch")
		if err == nil {
			t.Fatal("the in-flight batch must fail when shutdown cancels its context")
		}
		time.Sleep(150 * time.Millisecond)
		if after := sink.callCount(); after != 1 {
			t.Fatalf("blocked sink had %d Process calls after Stop, want exactly 1", after)
		}
	})
}

// A5: 500 events to 4 concurrently dispatched in-memory sinks must meet the
// normal-path latency budget (P95 <= 200ms, P99 <= 400ms).
func TestBatchLatencyBudget(t *testing.T) {
	sinks := []*acceptPerfSink{
		{name: "perf-search"},
		{name: "perf-mq"},
		{name: "perf-cache"},
		{name: "perf-webhook"},
	}
	ifaces := make([]domain.Sink, len(sinks))
	for i, s := range sinks {
		ifaces[i] = s
	}
	svc := newAcceptService(t, CDCServiceConfig{ParallelSinks: true}, ifaces...)
	events := acceptEvents("perf", 500)
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		if err := svc.handleBatch(ctx, events); err != nil {
			t.Fatalf("warm batch %d failed: %v", i, err)
		}
	}

	const samples = 200
	latencies := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		start := time.Now()
		if err := svc.handleBatch(ctx, events); err != nil {
			t.Fatalf("measured batch %d failed: %v", i, err)
		}
		latencies = append(latencies, time.Since(start))
	}

	p50 := percentile(latencies, 0.50)
	p95 := percentile(latencies, 0.95)
	p99 := percentile(latencies, 0.99)
	sorted := slices.Clone(latencies)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	max := sorted[len(sorted)-1]
	t.Logf("500 events x 4 sinks over %d batches: p50=%v p95=%v p99=%v max=%v", samples, p50, p95, p99, max)

	if p95 > 200*time.Millisecond {
		t.Errorf("P95 batch latency %v exceeds 200ms budget", p95)
	}
	if p99 > 400*time.Millisecond {
		t.Errorf("P99 batch latency %v exceeds 400ms budget", p99)
	}
	wantDelivered := int64((10 + samples) * 500)
	for _, s := range sinks {
		if got := s.delivered.Load(); got != wantDelivered {
			t.Errorf("sink %s delivered %d events, want %d", s.name, got, wantDelivered)
		}
	}
}

// A6: an unrecoverable data error is Permanent: it never enters hold/retry,
// ends that sink's round immediately, keeps the diagnostic cause and sink
// identity, and creates no stall record.
func TestPermanentErrorNoHold(t *testing.T) {
	t.Run("whole batch rejected", func(t *testing.T) {
		sink := newAcceptSink("search-index")
		sink.setReject("perm-1", "document rejected: invalid_document_id")
		svc := newAcceptService(t, CDCServiceConfig{
			ParallelSinks:       true,
			StallBackoffInitial: time.Hour, // if hold were entered, the test would block
			StallBackoffMax:     time.Hour,
		}, sink)

		start := time.Now()
		err := svc.handleBatch(context.Background(), []domain.CDCEvent{batch("perm-1")[0]})
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("a permanent failure must return immediately, took %v", elapsed)
		}
		if err == nil {
			t.Fatal("a rejected batch must return an error so the position is not confirmed")
		}
		if !errors.Is(err, domain.ErrSinkProcessFailed) {
			t.Fatalf("expected ErrSinkProcessFailed wrap, got %v", err)
		}
		if !domain.IsPermanent(err) {
			t.Fatalf("the permanent data classification must survive wrapping, got %v", err)
		}
		if !strings.Contains(err.Error(), "invalid_document_id") {
			t.Errorf("diagnostic cause must be preserved in the error, got %v", err)
		}
		if !strings.Contains(err.Error(), "search-index") {
			t.Errorf("the failing sink name must be preserved for diagnosis, got %v", err)
		}
		if sink.callCount() != 1 {
			t.Errorf("the sink must be called exactly once with no wait-retry, calls=%d", sink.callCount())
		}
		if stalls := svc.Stalls(); len(stalls) != 0 {
			t.Errorf("a data rejection is not an availability stall, got %+v", stalls)
		}
	})

	t.Run("permanent failure in a later segment stops the round", func(t *testing.T) {
		sink := newAcceptSink("webhook")
		sink.setLimit(1) // one event per delivery unit
		sink.setReject("perm-2", "422 unprocessable entity")
		svc := newAcceptService(t, CDCServiceConfig{
			StallBackoffInitial: time.Hour,
			StallBackoffMax:     time.Hour,
		}, sink)

		events := []domain.CDCEvent{
			acceptTableEvent("public", "shipments", "perm-1"),
			acceptTableEvent("public", "shipments", "perm-2"),
			acceptTableEvent("public", "shipments", "perm-3"),
		}
		err := svc.handleBatch(context.Background(), events)
		if err == nil || !domain.IsPermanent(err) {
			t.Fatalf("expected a permanent failure, got %v", err)
		}
		if !strings.Contains(err.Error(), "422 unprocessable entity") {
			t.Errorf("diagnostic detail missing: %v", err)
		}
		if got := sink.appliedIDs(); !slices.Equal(got, []string{"perm-1"}) {
			t.Errorf("only the segment before the rejection is delivered, applied=%v", got)
		}
		// Segment perm-1 (ok) and perm-2 (permanent): perm-3 is never attempted.
		if calls := sink.callCount(); calls != 2 {
			t.Errorf("expected exactly 2 segment calls (ok then permanent), got %d", calls)
		}
		if stalls := svc.Stalls(); len(stalls) != 0 {
			t.Errorf("permanent segment must not create a stall, got %+v", stalls)
		}
	})
}

// A7: excluded tables never reach any downstream and never produce a stall
// record, even when every registered sink is down. Included tables in a mixed
// batch are still delivered, in order.
func TestExcludedNoStall(t *testing.T) {
	excluded := map[string]struct{}{
		"public.migrations": {}, // schema-qualified match
		"audit_logs":        {}, // bare table match across schemas
	}

	t.Run("excluded-only batch with all sinks down", func(t *testing.T) {
		sinks := []*acceptSink{
			newAcceptSink("search-index"),
			newAcceptSink("nats"),
			newAcceptSink("redis-json"),
			newAcceptSink("webhook"),
		}
		ifaces := make([]domain.Sink, len(sinks))
		for i, s := range sinks {
			s.setDown(true)
			ifaces[i] = s
		}
		svc := newAcceptService(t, CDCServiceConfig{
			ParallelSinks:       true,
			ExcludedTables:      excluded,
			StallBackoffInitial: 30 * time.Second,
			StallBackoffMax:     30 * time.Second,
		}, ifaces...)

		events := []domain.CDCEvent{
			acceptTableEvent("public", "migrations", "ex-1"),
			acceptTableEvent("other", "audit_logs", "ex-2"),
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := svc.handleBatch(ctx, events); err != nil {
			t.Fatalf("excluded events must be dropped before delivery and succeed: %v", err)
		}
		for _, s := range sinks {
			if calls := s.callCount(); calls != 0 {
				t.Errorf("excluded table events must not reach sink %s (calls=%d)", s.name, calls)
			}
		}
		if stalls := svc.Stalls(); len(stalls) != 0 {
			t.Errorf("excluded tables must not produce stall records, got %+v", stalls)
		}
	})

	t.Run("mixed batch keeps only included events in order", func(t *testing.T) {
		sink := newAcceptSink("search-index")
		svc := newAcceptService(t, CDCServiceConfig{
			ParallelSinks:  true,
			ExcludedTables: excluded,
		}, sink)

		events := []domain.CDCEvent{
			acceptTableEvent("public", "shipments", "in-0"),
			acceptTableEvent("public", "migrations", "ex-a"),
			acceptTableEvent("public", "shipments", "in-1"),
			acceptTableEvent("billing", "audit_logs", "ex-b"),
			acceptTableEvent("public", "shipments", "in-2"),
		}
		if err := svc.handleBatch(context.Background(), events); err != nil {
			t.Fatalf("mixed batch must succeed: %v", err)
		}
		if got := sink.appliedIDs(); !slices.Equal(got, []string{"in-0", "in-1", "in-2"}) {
			t.Errorf("sink received %v, want only included events in order", got)
		}
		if stalls := svc.Stalls(); len(stalls) != 0 {
			t.Errorf("no stalls expected for healthy sinks, got %+v", stalls)
		}
	})
}

// A8: the first successful batch after a stall recovers is no slower than
// 1.5x a normal batch. Sinks carry a small per-batch cost so the comparison
// is dominated by delivery work rather than scheduler noise; the residual
// backoff is capped at 1ms.
func TestRecoveryLatencyRatio(t *testing.T) {
	const sinkCost = 10 * time.Millisecond
	sinks := []*acceptSink{
		newAcceptSink("rec-search"),
		newAcceptSink("rec-mq"),
		newAcceptSink("rec-cache"),
		newAcceptSink("rec-hook"),
	}
	for _, s := range sinks {
		s.setDelay(sinkCost)
	}
	ifaces := make([]domain.Sink, len(sinks))
	for i, s := range sinks {
		ifaces[i] = s
	}
	svc := newAcceptService(t, CDCServiceConfig{
		ParallelSinks:       true,
		StallBackoffInitial: time.Microsecond,
		StallBackoffMax:     time.Millisecond,
	}, ifaces...)
	events := acceptEvents("rec", 500)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		if err := svc.handleBatch(ctx, events); err != nil {
			t.Fatalf("warm batch failed: %v", err)
		}
	}
	const baselineSamples = 30
	baseline := make([]time.Duration, 0, baselineSamples)
	for i := 0; i < baselineSamples; i++ {
		start := time.Now()
		if err := svc.handleBatch(ctx, events); err != nil {
			t.Fatalf("baseline batch failed: %v", err)
		}
		baseline = append(baseline, time.Since(start))
	}
	baseMedian := percentile(baseline, 0.50)
	baseP95 := percentile(baseline, 0.95)
	t.Logf("normal batch median=%v p95=%v", baseMedian, baseP95)

	// Induce an outage on one sink and hold a 500-event batch.
	sinks[0].setDown(true)
	held := acceptRunAsync(svc, events)
	acceptWaitStalls(t, svc, 1)
	time.Sleep(20 * time.Millisecond) // let a few retry rounds accumulate

	// The first successful delivery after recovery is the held batch's
	// final attempt; measure from the recovery flip to its completion.
	recStart := time.Now()
	sinks[0].setDown(false)
	if err := acceptWaitResult(t, held, "recovery batch"); err != nil {
		t.Fatalf("recovery batch must succeed: %v", err)
	}
	recoveryLatency := time.Since(recStart)
	t.Logf("first successful batch after recovery: %v (normal median %v, 1.5x=%v)",
		recoveryLatency, baseMedian, 15*baseMedian/10)

	if recoveryLatency > baseMedian*3/2 {
		t.Errorf("recovery first batch %v exceeds 1.5x normal median %v (budget %v)",
			recoveryLatency, baseMedian, baseMedian*3/2)
	}

	// A few fresh batches in the converged state must stay on the normal
	// latency path; compare their median so a single scheduling stall under
	// a loaded CI host cannot fail the test. The stall episode left no
	// residual state or cost.
	var fresh []time.Duration
	for i := 0; i < 5; i++ {
		start := time.Now()
		if err := svc.handleBatch(ctx, events); err != nil {
			t.Fatalf("post-recovery batch %d failed: %v", i, err)
		}
		fresh = append(fresh, time.Since(start))
	}
	freshMedian := percentile(fresh, 0.50)
	t.Logf("post-recovery fresh batches median=%v", freshMedian)
	if freshMedian > baseMedian*3/2 {
		t.Errorf("post-recovery median %v exceeds 1.5x normal median %v (budget %v)",
			freshMedian, baseMedian, baseMedian*3/2)
	}
	if stalls := svc.Stalls(); len(stalls) != 0 {
		t.Fatalf("stall state must be converged, got %+v", stalls)
	}
}

// TestReadinessEndpointConvergesAfterRecovery verifies the HTTP readiness
// verdict flips from 503 (stalled) back to 200 within the single successful
// delivery that clears the stall, using the same callback wiring as
// cmd/gateway/modules.go.
func TestReadinessEndpointConvergesAfterRecovery(t *testing.T) {
	sink := newAcceptSink("http-search")
	health := server.NewHealthStatus()
	health.UpdateSinkStatus(map[string]bool{sink.Name(): true})
	health.SetReady(true)

	svc := newAcceptService(t, CDCServiceConfig{
		ParallelSinks:       true,
		StallBackoffInitial: time.Millisecond,
		StallBackoffMax:     2 * time.Millisecond,
		OnStallChange: func(name string, stalled bool) {
			health.RecordSinkHealth(name, !stalled)
			statuses := health.SinkStatuses()
			allHealthy := true
			for _, healthy := range statuses {
				if !healthy {
					allHealthy = false
				}
			}
			health.SetReady(allHealthy)
		},
	}, sink)

	srv := server.New(server.ServerParams{
		Config:  server.Config{Port: 0},
		Checker: health,
		Stalls:  svc,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	readiness := func() (int, map[string]any) {
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readiness", nil))
		var body map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		return rec.Code, body
	}

	if code, body := readiness(); code != http.StatusOK || body["status"] != "ready" {
		t.Fatalf("baseline readiness should be ready, got %d %v", code, body)
	}

	sink.setDown(true)
	res := acceptRunAsync(svc, []domain.CDCEvent{batch("http-1")[0]})
	acceptWaitStalls(t, svc, 1)

	deadline := time.Now().Add(2 * time.Second)
	var code int
	var body map[string]any
	for time.Now().Before(deadline) {
		code, body = readiness()
		if code == http.StatusServiceUnavailable {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if code != http.StatusServiceUnavailable || body["status"] != "not_ready" {
		t.Fatalf("a stalled sink must make /readiness not_ready, got %d %v", code, body)
	}
	stalled, _ := body["stalled_sinks"].([]any)
	if len(stalled) != 1 {
		t.Fatalf("readiness must name exactly the stalled sink, got %v", body["stalled_sinks"])
	}

	sink.setDown(false)
	if err := acceptWaitResult(t, res, "http recovery batch"); err != nil {
		t.Fatalf("recovery batch failed: %v", err)
	}
	// Convergence must already be visible on the first poll after the
	// successful delivery — no monitor interval wait.
	code, body = readiness()
	if code != http.StatusOK || body["status"] != "ready" {
		t.Fatalf("readiness must converge to ready within one successful delivery, got %d %v", code, body)
	}
}
