// Package enginetest provides in-process Source, Sink and StateStore
// implementations for exercising the processing engine without MySQL, Kafka or
// any other external service. They are ordinary (non _test) files so the same
// doubles can back both the unit suite and the standalone acceptance binary.
package enginetest

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/engine"
)

// ErrUnavailable is the canonical downstream failure used by the doubles.
var ErrUnavailable = errors.New("downstream unavailable")

// PositionFor renders the canonical position token for an event index.
func PositionFor(i int) string { return strconv.Itoa(i) }

// SliceSource replays a fixed, ordered slice of events. Positions are 0-based
// indices; Open resumes strictly after the committed position, exactly like a
// real source resuming after its last committed token.
type SliceSource struct {
	events []cdc_event.CDCEvent
	buf    int

	out  chan cdc_event.CDCEvent
	stop chan struct{}
	done chan struct{}
	once sync.Once
	err  atomic.Pointer[error]
}

// NewSliceSource builds a source over events. Events should carry Position and
// CommitOnly set by the caller (see BuildEvents). buf controls how many changes
// may be buffered ahead of the engine; a small buffer approximates backpressure
// and keeps measured latency honest.
func NewSliceSource(events []cdc_event.CDCEvent, buf int) *SliceSource {
	if buf < 0 {
		buf = 0
	}
	return &SliceSource{
		events: events,
		buf:    buf,
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
}

func (s *SliceSource) Open(ctx context.Context, from engine.Position) error {
	start := 0
	if from != "" {
		i, err := strconv.Atoi(from)
		if err != nil {
			return err
		}
		start = i + 1
	}

	s.out = make(chan cdc_event.CDCEvent, s.buf)
	go func() {
		defer close(s.done)
		defer close(s.out)
		for i := start; i < len(s.events); i++ {
			ev := s.events[i]
			// Stamp the moment the change enters the processing queue so the
			// measured latency covers queueing + transform + delivery, not only
			// the write.
			ev.EnqueuedAt = time.Now()
			select {
			case s.out <- ev:
			case <-ctx.Done():
				return
			case <-s.stop:
				return
			}
		}
	}()
	return nil
}

func (s *SliceSource) Events() <-chan cdc_event.CDCEvent { return s.out }

func (s *SliceSource) Err() error {
	if p := s.err.Load(); p != nil {
		return *p
	}
	return nil
}

func (s *SliceSource) Close() error {
	s.once.Do(func() {
		close(s.stop)
		if s.done != nil {
			// Wait only if Open actually started the goroutine.
			select {
			case <-s.done:
			default:
			}
		}
	})
	return nil
}

// Wait blocks until the producer goroutine has exited. Useful in tests that
// want to assert the source stopped promptly.
func (s *SliceSource) Wait() { <-s.done }

// Sink records delivered messages and lets a test interject failures or
// blocking. Interceptor is invoked with the 1-based global attempt number
// before the message is recorded.
type Sink struct {
	mu          sync.Mutex
	delivered   []engine.Outbound
	attempts    int64
	closed      bool
	interceptor func(ctx context.Context, attempt int64, msg engine.Outbound) error
}

func NewSink() *Sink { return &Sink{} }

// SetInterceptor installs a hook. Returning a non-nil error fails the attempt;
// returning nil after blocking simulates recovery. Pass nil to clear.
func (s *Sink) SetInterceptor(fn func(ctx context.Context, attempt int64, msg engine.Outbound) error) {
	s.mu.Lock()
	s.interceptor = fn
	s.mu.Unlock()
}

func (s *Sink) Write(ctx context.Context, msgs []engine.Outbound) error {
	s.mu.Lock()
	s.attempts++
	n := s.attempts
	fn := s.interceptor
	s.mu.Unlock()

	if fn != nil {
		for _, m := range msgs {
			if err := fn(ctx, n, m); err != nil {
				return err
			}
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("sink closed")
	}
	s.delivered = append(s.delivered, msgs...)
	return nil
}

func (s *Sink) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

// Delivered returns a copy of everything accepted downstream, in order.
func (s *Sink) Delivered() []engine.Outbound {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]engine.Outbound, len(s.delivered))
	copy(out, s.delivered)
	return out
}

// Attempts returns the number of Write invocations, including failed ones.
func (s *Sink) Attempts() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}

// MemoryState is an in-memory StateStore with optional commit failure
// injection.
type MemoryState struct {
	mu          sync.Mutex
	pos         engine.Position
	commits     int
	closed      bool
	interceptor func(ctx context.Context, attempt int, pos engine.Position) error
}

func NewMemoryState() *MemoryState { return &MemoryState{} }

func (m *MemoryState) SetCommitInterceptor(fn func(ctx context.Context, attempt int, pos engine.Position) error) {
	m.mu.Lock()
	m.interceptor = fn
	m.mu.Unlock()
}

func (m *MemoryState) Load(ctx context.Context) (engine.Position, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pos, nil
}

func (m *MemoryState) Commit(ctx context.Context, pos engine.Position) error {
	m.mu.Lock()
	m.commits++
	n := m.commits
	fn := m.interceptor
	m.mu.Unlock()

	if fn != nil {
		if err := fn(ctx, n, pos); err != nil {
			return err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.pos = pos
	return nil
}

func (m *MemoryState) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	return nil
}

// Position returns the last committed position.
func (m *MemoryState) Position() engine.Position {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pos
}

// Commits returns how many successful and failed Commit calls were made.
func (m *MemoryState) Commits() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.commits
}

// BuildEvents creates n insert events with positions 0..n-1. Every event is its
// own transaction boundary (Position set, CommitOnly false) unless commitOnly
// is true, in which case each event carries no payload and only advances the
// position.
func BuildEvents(n int, pipeline string, commitOnly bool) []cdc_event.CDCEvent {
	events := make([]cdc_event.CDCEvent, 0, n)
	for i := 0; i < n; i++ {
		id := i
		ev := cdc_event.NewEvent(
			"test_db", "test_table", "insert",
			nil,
			[]map[string]interface{}{{"id": int64(id), "text_col": "value-" + strconv.Itoa(id)}},
			cdc_event.KafkaMeta{Topic: "test_db.test_table", Key: strconv.Itoa(id)},
			pipeline,
		)
		ev.Position = PositionFor(i)
		ev.CommitOnly = commitOnly
		events = append(events, ev)
	}
	return events
}
