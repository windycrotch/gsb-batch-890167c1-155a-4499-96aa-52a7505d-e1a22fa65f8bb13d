package guiserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/robert-kisteleki/netiscope/checks"
)

// Defaults for the manager. The stop/start convergence budget is deliberately
// below the 2 second end-to-end stop SLA: all check network calls are
// context-aware and abort immediately on cancellation.
const (
	defaultTakeoverTimeout = 3 * time.Second
	defaultQueueSize       = 4096
	defaultWriteTimeout    = 10 * time.Second
)

// RunnerRequest is passed to a Runner when a session starts.
type RunnerRequest struct {
	ID     string
	Checks []string
	IPv4   bool
	IPv6   bool
}

// Runner executes the checks of one session. It must honor ctx cancellation
// promptly (all blocking network calls use the context) and emit findings via
// the supplied callback. Returning an error marks the session as failed.
type Runner func(ctx context.Context, req RunnerRequest, emit func(checks.ResultItem)) error

// ManagerConfig configures a Manager.
type ManagerConfig struct {
	Version         string
	Runner          Runner
	TakeoverTimeout time.Duration
	QueueSize       int
	WriteTimeout    time.Duration
	Now             func() time.Time
}

// Session is one independent diagnostic run.
type Session struct {
	ID        string
	Request   RunnerRequest
	StartedAt time.Time

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu          sync.Mutex
	status      string
	stopReason  string
	endMessage  *Message
	counts      map[string]int
	resultCount int
	events      [][]byte // serialized Messages, in publication order
	nextSeq     uint64
}

// Status returns the current session status.
func (s *Session) Status() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// Done is closed once the session runner has fully returned and its terminal
// event has been published.
func (s *Session) Done() <-chan struct{} { return s.done }

// EndMessage returns the terminal message (nil while running).
func (s *Session) EndMessage() *Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.endMessage
}

// Info is a concurrency-safe snapshot of the session for API consumers.
type Info struct {
	SessionID   string         `json:"session_id"`
	Status      string         `json:"status"`
	Reason      string         `json:"reason,omitempty"`
	StartedAt   time.Time      `json:"started_at"`
	EndedAt     *time.Time     `json:"ended_at,omitempty"`
	Checks      []string       `json:"checks"`
	ResultCount int            `json:"result_count"`
	Counts      map[string]int `json:"counts,omitempty"`
	DurationMS  int64          `json:"duration_ms,omitempty"`
}

// Info returns a snapshot.
func (s *Session) Info() Info {
	s.mu.Lock()
	defer s.mu.Unlock()
	info := Info{
		SessionID:   s.ID,
		Status:      s.status,
		Reason:      s.stopReason,
		StartedAt:   s.StartedAt,
		Checks:      append([]string(nil), s.Request.Checks...),
		ResultCount: s.resultCount,
		Counts:      make(map[string]int, len(s.counts)),
	}
	for k, v := range s.counts {
		info.Counts[k] = v
	}
	if s.status != StatusRunning {
		ended := s.StartedAt.Add(time.Duration(s.endDurationMS()) * time.Millisecond)
		info.EndedAt = &ended
		info.DurationMS = s.endDurationMS()
	}
	return info
}

// endDurationMS reads the cached end message duration; callers hold s.mu.
func (s *Session) endDurationMS() int64 {
	if s.endMessage != nil {
		return s.endMessage.DurationMS
	}
	return time.Since(s.StartedAt).Milliseconds()
}

// Cancel requests cancellation of the session with the given reason. It is
// safe to call multiple times.
func (s *Session) Cancel(reason string) {
	s.mu.Lock()
	if s.status == StatusRunning && s.stopReason == "" {
		s.stopReason = reason
	}
	s.mu.Unlock()
	s.cancel()
}

func (s *Session) cancelReason() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopReason
}

// Manager owns the single current session and the set of WebSocket clients.
type Manager struct {
	version         string
	runner          Runner
	takeoverTimeout time.Duration
	queueSize       int
	writeTimeout    time.Duration
	now             func() time.Time

	// lifeMu serializes start/stop lifecycle decisions so that rapid clicks
	// cannot interleave two sessions' creation/convergence.
	lifeMu sync.Mutex

	// mu protects current, clients and the per-session event logs. Every
	// event publication appends to the log and fans out under this lock, which
	// makes subscribe+replay atomic with respect to live events.
	mu      sync.Mutex
	current *Session
	clients map[*wsClient]struct{}
}

// NewManager creates a Manager with the given configuration.
func NewManager(cfg ManagerConfig) *Manager {
	if cfg.Runner == nil {
		cfg.Runner = func(context.Context, RunnerRequest, func(checks.ResultItem)) error {
			return fmt.Errorf("no check runner configured")
		}
	}
	if cfg.TakeoverTimeout <= 0 {
		cfg.TakeoverTimeout = defaultTakeoverTimeout
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = defaultQueueSize
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = defaultWriteTimeout
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Manager{
		version:         cfg.Version,
		runner:          cfg.Runner,
		takeoverTimeout: cfg.TakeoverTimeout,
		queueSize:       cfg.QueueSize,
		writeTimeout:    cfg.WriteTimeout,
		now:             cfg.Now,
		clients:         make(map[*wsClient]struct{}),
	}
}

// QueueSize exposes the per-connection outbound queue capacity.
func (m *Manager) QueueSize() int { return m.queueSize }

// WriteTimeout exposes the per-message WebSocket write deadline.
func (m *Manager) WriteTimeout() time.Duration { return m.writeTimeout }

// Current returns the latest session (running or terminal), or nil before the
// first start.
func (m *Manager) Current() *Session {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current
}

// CurrentInfo returns the current session snapshot, or nil.
func (m *Manager) CurrentInfo() *Info {
	s := m.Current()
	if s == nil {
		return nil
	}
	info := s.Info()
	return &info
}

// Start converges any running previous session to a terminal state and then
// creates and launches a new isolated session. At most one session is ever
// running: the call waits for the old session's runner to fully return
// (including its terminal event publication) before the new session emits
// anything.
func (m *Manager) Start(req RunnerRequest) (*Session, error) {
	m.lifeMu.Lock()
	defer m.lifeMu.Unlock()

	if old := m.Current(); old != nil {
		// Cancel a still-running old session (takeover). Then always wait for
		// its done channel, which closes only after the terminal event has
		// been published. A session that already finished has a closed done
		// channel, so this is instant. This guarantees the old session's end
		// is on the wire before the new session's start.
		if old.Status() == StatusRunning {
			old.Cancel(ReasonTakeover)
		}
		select {
		case <-old.Done():
		case <-time.After(m.takeoverTimeout):
			return nil, fmt.Errorf("previous session %s did not converge within %s", old.ID, m.takeoverTimeout)
		}
	}

	id, err := newSessionID()
	if err != nil {
		return nil, err
	}
	// Propagate the generated ID into the runner request so runners (and
	// tests) can correlate their own output with the session envelope.
	req.ID = id
	startedAt := m.now()
	ctx, cancel := context.WithCancel(context.Background())
	s := &Session{
		ID:        id,
		Request:   req,
		StartedAt: startedAt,
		ctx:       ctx,
		cancel:    cancel,
		done:      make(chan struct{}),
		status:    StatusRunning,
		counts:    make(map[string]int),
	}

	m.mu.Lock()
	m.current = s
	m.mu.Unlock()

	startItem := checks.NewFinding(
		"admin",
		checks.LogLevelAdmin,
		"START",
		fmt.Sprintf("Session %s started (version %s)", id, m.version),
	)
	m.publish(s, &Message{
		Type:       MessageSessionStart,
		SessionID:  id,
		ResultItem: startItem,
		Checks:     append([]string(nil), req.Checks...),
	})

	go m.runSession(s)
	return s, nil
}

// Stop requests cancellation of the current running session. It returns
// immediately; the session's explicit end event is published as soon as the
// checks converge (typically well under the 2 second budget).
func (m *Manager) Stop() *Session {
	m.lifeMu.Lock()
	defer m.lifeMu.Unlock()

	s := m.Current()
	if s != nil && s.Status() == StatusRunning {
		s.Cancel(ReasonUserStop)
	}
	return s
}

// runSession executes the configured runner and always publishes exactly one
// terminal event and closes s.done.
func (m *Manager) runSession(s *Session) {
	defer close(s.done)

	var runErr error
	defer func() {
		if r := recover(); r != nil {
			runErr = fmt.Errorf("check runner panicked: %v", r)
		}

		status := StatusCompleted
		reason := ""
		switch {
		case s.ctx.Err() != nil:
			status = StatusStopped
			reason = s.cancelReason()
			if reason == "" {
				reason = ReasonUserStop
			}
		case runErr != nil:
			status = StatusFailed
			reason = ReasonRunnerError + ": " + runErr.Error()
		}

		durationMS := m.now().Sub(s.StartedAt).Milliseconds()
		endItem := checks.NewFinding(
			"admin",
			checks.LogLevelAdmin,
			"FINISH",
			fmt.Sprintf("Session %s ended: %s (%s)", s.ID, status, reason),
		)
		end := &Message{
			Type:        MessageSessionEnd,
			SessionID:   s.ID,
			ResultItem:  endItem,
			Status:      status,
			Reason:      reason,
			DurationMS:  durationMS,
			ResultCount: s.resultCountSnapshot(),
			Counts:      s.countsSnapshot(),
		}

		s.mu.Lock()
		s.status = status
		s.endMessage = end
		s.mu.Unlock()

		m.publish(s, end)
	}()

	runErr = m.runner(s.ctx, s.Request, func(item checks.ResultItem) {
		m.publishResult(s, item)
	})
}

// publishResult wraps one check finding as a result message and updates the
// session counters.
func (m *Manager) publishResult(s *Session, item checks.ResultItem) {
	msg := &Message{
		Type:       MessageResult,
		SessionID:  s.ID,
		ResultItem: item,
	}

	s.mu.Lock()
	s.resultCount++
	if name, ok := LevelNames[item.Level]; ok {
		s.counts[name]++
	} else {
		s.counts["unknown"]++
	}
	s.mu.Unlock()

	m.publish(s, msg)
}

func (s *Session) countsSnapshot() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int, len(s.counts))
	for k, v := range s.counts {
		out[k] = v
	}
	return out
}

func (s *Session) resultCountSnapshot() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resultCount
}

// newSessionID returns a random, URL-safe session identifier.
func newSessionID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "s-" + hex.EncodeToString(b[:]), nil
}
