package poweractions

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Default bounds. They mirror the bmc package's confirmation window and the
// daemon's 15-second shutdown grace.
const (
	DefaultConfirmTimeout = 5 * time.Minute
	DefaultShutdownGrace  = 15 * time.Second
	// DefaultMaxRecords caps retained terminal records so a long-running
	// daemon's memory stays bounded even under sustained request pressure.
	DefaultMaxRecords = 10_000
	// DefaultRetention bounds how long terminal records are kept.
	DefaultRetention = 24 * time.Hour
	purgeInterval    = time.Minute
)

// ErrShuttingDown is returned by Submit once Shutdown has begun. New work is
// refused rather than queued for a process that is leaving.
var ErrShuttingDown = errors.New("power action manager is shutting down")

// Config configures a Manager.
type Config struct {
	Store    Store
	Executor Executor
	// ConfirmTimeout bounds a single wait=true action. Zero uses the default.
	ConfirmTimeout time.Duration
	// ShutdownGrace bounds convergence on Shutdown. Zero uses 15 seconds.
	ShutdownGrace time.Duration
	// MaxRecords caps in-memory/job history. Zero uses the default.
	MaxRecords int
	// Retention purges terminal records older than this. Zero uses the default.
	Retention time.Duration
	// Now is overridable in tests.
	Now func() time.Time
}

// job is the runtime handle for one in-flight or completed action.
type job struct {
	rec    *Record
	req    Request
	waiter *waiter

	// abandoned flips on when the originating HTTP request is cancelled or
	// times out. Once true, the conclusion can never be "confirmed": the caller
	// was no longer present to receive a confirmation, so an issued-but-
	// unconfirmed verdict is the honest answer.
	abandoned atomic.Bool
	// abandonReason carries the stable Kind* token explaining why the caller
	// went away (client-cancelled or client-timeout).
	abandonReason atomic.Value

	// cancelDispatch stops BMC work. It is nil until the worker starts.
	cancelDispatch context.CancelFunc

	// notify is replaced (closed) on every record update; GET requests block on
	// it instead of polling.
	notify chan struct{}

	// done is closed when the worker has finalized the record.
	done chan struct{}
}

// Manager owns the action records, the per-target exclusion gates, and the
// worker goroutines that talk to the BMC.
type Manager struct {
	store  Store
	exec   Executor
	cfg    Config
	keeper *gateKeeper

	mu           sync.Mutex
	jobs         map[string]*job
	shuttingDown bool
	shutdownCh   chan struct{}

	wg        sync.WaitGroup
	purgeStop chan struct{}
	now       func() time.Time
}

// NewManager builds a manager, reconciling any records left by a previous
// process in the store.
func NewManager(cfg Config) (*Manager, error) {
	if cfg.Store == nil {
		cfg.Store = NewMemoryStore()
	}
	if cfg.Executor == nil {
		return nil, errors.New("poweractions: Executor is required")
	}
	if cfg.ConfirmTimeout <= 0 {
		cfg.ConfirmTimeout = DefaultConfirmTimeout
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = DefaultShutdownGrace
	}
	if cfg.MaxRecords <= 0 {
		cfg.MaxRecords = DefaultMaxRecords
	}
	if cfg.Retention <= 0 {
		cfg.Retention = DefaultRetention
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	m := &Manager{
		store:      cfg.Store,
		exec:       cfg.Executor,
		cfg:        cfg,
		keeper:     newGateKeeper(),
		jobs:       map[string]*job{},
		shutdownCh: make(chan struct{}),
		purgeStop:  make(chan struct{}),
		now:        cfg.Now,
	}
	if err := m.reconcile(); err != nil {
		return nil, err
	}
	go m.purgeLoop()
	return m, nil
}

// reconcile finalizes records interrupted by a previous process exit. An
// action that had dispatched to a BMC cannot be confirmed after a restart, so
// it becomes "issued"; one that never dispatched becomes "not-executed".
func (m *Manager) reconcile() error {
	existing, err := m.store.List(context.Background(), 0, false)
	if err != nil {
		return fmt.Errorf("reconcile power actions: %w", err)
	}
	for _, rec := range existing {
		if rec.Status.Terminal() {
			m.mu.Lock()
			m.jobs[rec.ID] = &job{rec: rec, notify: make(chan struct{}), done: closedChan()}
			m.mu.Unlock()
			continue
		}
		terminal := StatusNotExecuted
		kind := KindShutdown
		reason := "interrupted by process restart before dispatch"
		if rec.DispatchedAt != nil || rec.Status == StatusRunning {
			terminal = StatusIssued
			kind = KindShutdown
			reason = "dispatched before process restart; confirmation lost"
		}
		now := m.now()
		rec.Status = terminal
		rec.Kind = kind
		rec.Reason = reason
		rec.UpdatedAt = now
		rec.TerminalAt = &now
		if err := m.store.Update(context.Background(), rec); err != nil {
			return err
		}
		m.mu.Lock()
		m.jobs[rec.ID] = &job{rec: rec, notify: make(chan struct{}), done: closedChan()}
		m.mu.Unlock()
	}
	return nil
}

// Submit accepts a validated request, persists a queued record, and schedules
// execution. The returned record is immediately queryable by ID.
func (m *Manager) Submit(req Request) (*Record, error) {
	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
		return nil, ErrShuttingDown
	}
	now := m.now()
	rec := &Record{
		ID:        newID(),
		BMC:       req.BMC,
		System:    req.System,
		Operation: req.Operation,
		ResetType: req.ResetType,
		Wait:      req.Wait,
		Status:    StatusQueued,
		CreatedAt: now,
		UpdatedAt: now,
	}
	j := &job{rec: rec, req: req, notify: make(chan struct{}), done: make(chan struct{})}
	m.jobs[rec.ID] = j
	m.mu.Unlock()

	if err := m.store.Create(context.Background(), rec); err != nil {
		m.mu.Lock()
		delete(m.jobs, rec.ID)
		m.mu.Unlock()
		return nil, err
	}

	g := m.keeper.gateFor(req.TargetKey())
	w := newWaiter()
	j.waiter = w

	if g.tryAcquire() {
		// Fast path: slot was free. The gate is now busy; close ready so the
		// worker proceeds immediately.
		close(w.ready)
	} else {
		if req.Policy == PolicyReject {
			// Explicit conflict rejection: still a durable, queryable record.
			// No worker is scheduled, so mark the job done and release the
			// unused waiter slot so Shutdown's WaitGroup never waits on it.
			m.finalize(j, StatusRejected, KindConflict,
				"target "+req.TargetKey()+" is executing another action; request rejected by onConflict=reject", nil)
			close(j.done)
			return m.snapshot(rec.ID), nil
		}
		g.enqueue(w)
	}

	m.wg.Add(1)
	go m.run(j, g, w)
	return m.snapshot(rec.ID), nil
}

// run owns one action's lifecycle from queueing through its terminal record.
func (m *Manager) run(j *job, g *gate, w *waiter) {
	defer m.wg.Done()
	defer close(j.done)

	// Shutdown takes precedence over a coincident client cancellation so
	// draining work is always attributed to the process, not the caller.
	select {
	case <-m.shutdownCh:
		g.abandon(w)
		m.finalize(j, StatusNotExecuted, KindShutdown, "process shutdown before execution", nil)
		return
	default:
	}
	select {
	case <-w.ready:
		// Slot acquired.
	case <-m.shutdownCh:
		g.abandon(w)
		m.finalize(j, StatusNotExecuted, KindShutdown, "process shutdown before execution", nil)
		return
	case <-w.cancel:
		// Client abandoned the action while it was queued: the reset was never
		// dispatched, so the verdict is cancelled. The recorded abandonment
		// kind distinguishes a timeout from an explicit cancel.
		m.finalize(j, StatusCancelled, j.abandonedKind(), "request ended before dispatch", nil)
		return
	}

	m.transition(j, func(r *Record) {
		r.Status = StatusRunning
		r.Reason = ""
	})

	timeout := m.cfg.ConfirmTimeout
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	m.mu.Lock()
	j.cancelDispatch = cancel
	m.mu.Unlock()

	onDispatched := func() { m.markDispatched(j) }
	outcome, err := m.exec.Dispatch(ctx, j.req, onDispatched)

	dispatched := m.wasDispatched(j)
	switch {
	case err != nil && !dispatched && !j.abandoned.Load() && !m.isShuttingDown():
		// The caller is still waiting and nothing demonstrably left the
		// process: an honest, retryable rejection (connection refused,
		// unsupported operation resolved before the reset call, ...).
		m.finalize(j, StatusRejected, dispatchErrorKind(err), err.Error(), nil)
	case err != nil || !outcome.Confirmed || j.abandoned.Load() || m.isShuttingDown():
		// Once the caller abandoned the request or shutdown began, a lost
		// reset response cannot be proven not to have executed, so even a
		// pre-hook failure settles as "issued" rather than "rejected". A
		// confirmed result is never reported: the caller was not present to
		// receive the confirmation, or the target state was not reached.
		switch {
		case m.isShuttingDown():
			m.finalize(j, StatusIssued, KindShutdown,
				"process shutdown; action may have been dispatched but is unconfirmed", &outcome)
		default:
			m.finalize(j, StatusIssued, m.issuedKind(j), m.issuedReason(j, err), &outcome)
		}
	default:
		m.finalize(j, StatusConfirmed, "", "", &outcome)
	}
	g.release()
}

// dispatchErrorKind extracts the stable kind from a DispatchError, defaulting
// to a generic dispatch failure for plain executor errors.
func dispatchErrorKind(err error) string {
	var derr *DispatchError
	if errors.As(err, &derr) && derr.Kind != "" {
		return derr.Kind
	}
	return KindDispatch
}

// issuedKind classifies an issued-but-unconfirmed action.
func (m *Manager) issuedKind(j *job) string {
	if j.abandoned.Load() {
		return j.abandonedKind()
	}
	return KindDispatch
}

// issuedReason distinguishes the ways an issued action fails to confirm, so
// callers can tell client cancellation apart from a timeout or a BMC error.
func (m *Manager) issuedReason(j *job, err error) string {
	switch {
	case j.abandoned.Load():
		// The caller went away; the recorded abandonment kind keeps client
		// cancellation and server-side request timeout distinguishable even
		// though both cancel the same dispatch context.
		return j.abandonedKind() + ": request ended after dispatch; action issued but unconfirmed"
	case err != nil:
		return "issued but confirmation failed: " + err.Error()
	default:
		return "issued but target state was not confirmed before the deadline"
	}
}

// MarkAbandoned tells the manager the originating HTTP request ended (client
// disconnect or server-side timeout). reason is one of KindClientCancelled or
// KindClientTimeout. Queued actions are cancelled without a BMC call;
// dispatched actions stop waiting and settle as issued.
func (m *Manager) MarkAbandoned(id, reason string) {
	m.mu.Lock()
	j, ok := m.jobs[id]
	m.mu.Unlock()
	if !ok || !j.abandoned.CompareAndSwap(false, true) {
		return
	}
	if reason == "" {
		reason = KindClientCancelled
	}
	j.abandonReason.Store(reason)
	if j.waiter != nil {
		m.keeper.gateFor(j.req.TargetKey()).abandon(j.waiter)
	}
	m.mu.Lock()
	cancel := j.cancelDispatch
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// AbandonedKind returns the recorded abandonment kind, defaulting to a client
// cancellation when nothing more specific was supplied.
func (j *job) abandonedKind() string {
	if v := j.abandonReason.Load(); v != nil {
		if s, ok := v.(string); ok && s != "" {
			return s
		}
	}
	return KindClientCancelled
}

// markDispatched records the instant the BMC accepted the reset, while the
// action remains running through confirmation.
func (m *Manager) markDispatched(j *job) {
	m.transition(j, func(r *Record) {
		if r.DispatchedAt == nil {
			now := m.now()
			r.DispatchedAt = &now
		}
	})
}

// wasDispatched reports whether a reset left the process for this action.
func (m *Manager) wasDispatched(j *job) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return j.rec.DispatchedAt != nil
}

// transition applies mutate to the record under lock, swaps the broadcast
// channel, and persists the result. Terminal transitions also stamp
// TerminalAt.
func (m *Manager) transition(j *job, mutate func(r *Record)) {
	m.mu.Lock()
	mutate(j.rec)
	j.rec.UpdatedAt = m.now()
	if j.rec.Status.Terminal() && j.rec.TerminalAt == nil {
		now := m.now()
		j.rec.TerminalAt = &now
	}
	old := j.notify
	j.notify = make(chan struct{})
	rec := cloneRecord(j.rec)
	m.mu.Unlock()
	close(old)
	if err := m.store.Update(context.Background(), rec); err != nil {
		// Persistence failure must not lose the in-memory truth; surface it in
		// the reason field so the next query still explains the outcome.
		m.mu.Lock()
		j.rec.Reason = appendReason(j.rec.Reason, "warning: record persistence failed: "+err.Error())
		m.mu.Unlock()
	}
}

// finalize is transition specialized for a terminal status and kind.
func (m *Manager) finalize(j *job, status Status, kind, reason string, outcome *Outcome) {
	m.transition(j, func(r *Record) {
		r.Status = status
		r.Kind = kind
		r.Reason = reason
		if outcome != nil {
			r.FinalState = outcome.FinalState
			r.Escalated = outcome.Escalated
			r.EscalatedTo = outcome.EscalatedTo
		}
	})
}

// isShuttingDown reports whether Shutdown has begun.
func (m *Manager) isShuttingDown() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.shuttingDown
}

// Get returns the current record for id, falling back to the durable store for
// records purged from the hot map.
func (m *Manager) Get(_ context.Context, id string) (*Record, error) {
	m.mu.Lock()
	_, ok := m.jobs[id]
	m.mu.Unlock()
	if ok {
		return m.snapshot(id), nil
	}
	rec, err := m.store.Get(context.Background(), id)
	if err != nil {
		return nil, err
	}
	return rec, nil
}

// Await blocks until the action reaches a terminal state or ctx ends. It
// returns the latest record either way; the error is non-nil only when ctx
// ended before termination, letting the caller distinguish "still running".
func (m *Manager) Await(ctx context.Context, id string) (*Record, error) {
	for {
		m.mu.Lock()
		j, ok := m.jobs[id]
		var rec *Record
		var ch chan struct{}
		if ok {
			rec = cloneRecord(j.rec)
			ch = j.notify
		}
		m.mu.Unlock()
		if !ok {
			// Purged from memory but still durable: its status is terminal.
			stored, err := m.store.Get(context.Background(), id)
			if err != nil {
				return nil, err
			}
			return stored, nil
		}
		if rec.Status.Terminal() {
			return rec, nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return rec, ctx.Err()
		}
	}
}

// List returns up to limit records, newest first.
func (m *Manager) List(ctx context.Context, limit int) ([]*Record, error) {
	return m.store.List(ctx, limit, true)
}

// Shutdown stops accepting work, marks queued actions not-executed, cancels
// running BMC work, and waits for every action to converge to a terminal
// record within ShutdownGrace (15 seconds by default).
func (m *Manager) Shutdown() error {
	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
		return nil
	}
	m.shuttingDown = true
	close(m.shutdownCh)
	jobs := make([]*job, 0, len(m.jobs))
	for _, j := range m.jobs {
		jobs = append(jobs, j)
	}
	m.mu.Unlock()

	// Wake every queued worker (its select includes shutdownCh) and cancel any
	// in-flight BMC work so running actions converge quickly.
	for _, j := range jobs {
		if j.waiter != nil {
			m.keeper.gateFor(j.req.TargetKey()).abandon(j.waiter)
		}
		m.mu.Lock()
		cancel := j.cancelDispatch
		m.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	}

	done := make(chan struct{})
	go func() { m.wg.Wait(); close(done) }()
	deadline := time.NewTimer(m.cfg.ShutdownGrace)
	defer deadline.Stop()
	select {
	case <-done:
	case <-deadline.C:
		// Defensive fallback: a misbehaving executor that ignores cancellation
		// still must leave every record terminal before the process exits.
		m.forceConverge()
		<-done
	}
	close(m.purgeStop)
	return m.store.Close()
}

// forceConverge finalizes any record still non-terminal when the shutdown
// deadline passes.
func (m *Manager) forceConverge() {
	m.mu.Lock()
	pending := make([]*job, 0)
	for _, j := range m.jobs {
		if !j.rec.Status.Terminal() {
			pending = append(pending, j)
		}
	}
	m.mu.Unlock()
	for _, j := range pending {
		if m.wasDispatched(j) {
			m.finalize(j, StatusIssued, KindShutdown, "shutdown deadline elapsed after dispatch; unconfirmed", nil)
		} else {
			m.finalize(j, StatusNotExecuted, KindShutdown, "shutdown deadline elapsed before dispatch", nil)
		}
	}
}

// purgeLoop periodically removes aged terminal records and enforces the
// in-memory cap, so history cannot grow without bound under repeated traffic.
func (m *Manager) purgeLoop() {
	ticker := time.NewTicker(purgeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.purgeStop:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			cutoff := m.now().Add(-m.cfg.Retention)
			_, _ = m.store.Purge(ctx, cutoff)
			cancel()
			m.enforceMaxRecords()
			m.keeper.reapIdleGates()
		}
	}
}

// enforceMaxRecords trims the oldest terminal records when the hot map
// exceeds the configured cap. Non-terminal jobs are never trimmed.
func (m *Manager) enforceMaxRecords() {
	m.mu.Lock()
	terminal := make([]*job, 0, len(m.jobs))
	for _, j := range m.jobs {
		if j.rec.Status.Terminal() {
			terminal = append(terminal, j)
		}
	}
	excess := len(terminal) - m.cfg.MaxRecords
	m.mu.Unlock()
	if excess <= 0 {
		return
	}
	sortJobsByAge(terminal)
	for _, j := range terminal[:excess] {
		m.mu.Lock()
		delete(m.jobs, j.rec.ID)
		m.mu.Unlock()
	}
}

// snapshot returns a detached copy of one record.
func (m *Manager) snapshot(id string) *Record {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j, ok := m.jobs[id]; ok {
		return cloneRecord(j.rec)
	}
	return nil
}

func closedChan() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func appendReason(existing, addition string) string {
	if existing == "" {
		return addition
	}
	return existing + "; " + addition
}
