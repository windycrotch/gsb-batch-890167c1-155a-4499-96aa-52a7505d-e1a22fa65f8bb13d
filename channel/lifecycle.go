package channel

// Disconnect / migration convergence kernel.
//
// A player departure has three observable entries and they must converge to
// exactly one terminal state:
//
//   - Normal logout (graceful client close / return-to-login): full settlement.
//   - Abnormal disconnect (TCP drop, alive timeout, process kill): identical
//     full settlement.
//   - Active channel / cash-shop migration: an expected handoff. Only the
//     character snapshot is persisted by the departing server; presence,
//     the account login bit and the world offline notification are owned by
//     the destination server and must NOT be touched by the old channel.
//
// The saga executed by DepartureCoordinator is:
//
//	Save snapshot (retry until durable)
//	  -> [migration? stop here]
//	  -> load persisted presence
//	  -> atomic, ownership-guarded ClearPresence (compare-and-swap)
//	  -> ReconcileAccount (unlock only when no character/migration is active)
//	  -> NotifyWorldOffline (exactly once per applied clear)
//
// Every storage step is retried with backoff, so a transient database outage
// can never permanently lock an account: the account is unlocked and the world
// is notified only after the save and the guarded presence clear succeeded.
//
// The coordinator never runs database work on the channel dispatch loop:
// Submit is O(1) (a map lookup plus a channel send) and the saga runs on a
// per-character worker goroutine. Requests for the same character are processed
// FIFO, which makes "disconnect and migration arrive interleaved" deterministic.

import (
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// DepartureKind selects the settlement shape for a departure.
type DepartureKind int

const (
	// DepartureFull is used by both graceful logout and abnormal disconnect.
	// It performs save -> guarded clear -> account reconcile -> world notify.
	DepartureFull DepartureKind = iota
	// DepartureMigration is an expected channel/cash-shop handoff. The
	// departing server only persists the final snapshot.
	DepartureMigration
)

// OwnerScope identifies which server instance owns the persisted presence row.
type OwnerScope int

const (
	// OwnerChannel: the row's characters.channelID holds the channel index.
	OwnerChannel OwnerScope = iota
	// OwnerCashShop: the row is owned while characters.inCashShop = 1.
	OwnerCashShop
)

// Departure source labels used in logs and the local sample/report. They do
// not change the semantics of the settlement.
const (
	SourceGracefulLogout   = "graceful-logout"
	SourceSocketCrash      = "socket-disconnect"
	SourceMigrationHandoff = "migration-handoff"
	SourceMigrationAbort   = "migration-abort"
	SourceDuplicateEvent   = "duplicate-event"
)

// ErrStoreUnavailable is returned by the in-memory sample store while the
// simulated database is down. Production stores return their driver errors.
var ErrStoreUnavailable = errors.New("lifecycle store unavailable")

// Presence is the persisted online/migration footprint of a character.
type Presence struct {
	ChannelID   int32 // -1 when the character is not on any channel
	MigrationID int32 // -1 when no migration target is armed; otherwise channel id or 50 (cash shop)
	InCashShop  bool
	// ActivePending is true when an unconsumed, non-expired pending_migrations
	// row exists for the character (a handoff is legitimately in flight).
	ActivePending bool
	// PendingDestination is the destination id of the latest pending row.
	PendingDestination int32
}

// Terminal reports whether the persisted footprint already represents the
// converged offline state.
func (p Presence) Terminal() bool {
	return p.ChannelID == -1 && p.MigrationID == -1 && !p.InCashShop && !p.ActivePending
}

// ClearRequest is the compare-and-swap terminal cleanup. The store must only
// apply the reset when the row still belongs to the requesting owner, so a
// late settlement from an old channel can never overwrite the new channel's
// online state.
type ClearRequest struct {
	CharID  int32
	Owner   OwnerScope
	OwnerID int32 // channel index for OwnerChannel; ignored for OwnerCashShop
	// AbortMigration is set when a migration was armed but its handoff packet
	// was never delivered (the disconnect won the dispatch race). The guarded
	// clear then also matches an armed migrationID / inCashShop footprint.
	AbortMigration bool
}

// LifecycleStore is the persistence and notification boundary of the kernel.
// The production implementation wraps common.DB and the world connection;
// MemoryLifecycleStore is the deterministic local sample/test implementation.
type LifecycleStore interface {
	LoadPresence(charID int32) (Presence, error)
	// ClearPresence applies the guarded terminal reset. applied=false means
	// the compare-and-swap lost (another owner already claimed the character).
	ClearPresence(req ClearRequest) (applied bool, err error)
	// ReconcileAccount clears accounts.isLogedIn only when the account has no
	// active character presence and no active pending migration.
	ReconcileAccount(accountID int32) error
	// NotifyOffline publishes the world-server offline notification. It is
	// invoked only after a successful guarded clear and account reconciliation.
	NotifyOffline(charID int32, name string, guildID int32)
}

// DepartureRequest is one departure event for a character.
type DepartureRequest struct {
	AccountID int32
	CharID    int32
	Name      string
	GuildID   int32

	Kind    DepartureKind
	Owner   OwnerScope
	OwnerID int32

	// AbortMigration settles a collapsed migration handoff (see ClearRequest).
	AbortMigration bool

	// Source is a human-readable entry label for measurements and logs.
	Source string

	// Save persists the character's final snapshot. It is retried until it
	// succeeds before any presence mutation. nil skips the save step (used for
	// the second half of an interleaved migration+abort pair whose migration
	// request already saved the same snapshot).
	Save func() error
}

// Outcome is the terminal result of one settlement saga.
type Outcome string

const (
	OutcomeSettled         Outcome = "settled"          // full terminal transition applied and world notified
	OutcomeMigrationSaved  Outcome = "migration-saved"  // expected handoff: snapshot saved, handoff owns state
	OutcomeAlreadyTerminal Outcome = "already-terminal" // duplicate settlement found the converged state
	OutcomeSuperseded      Outcome = "superseded"       // a newer owner/handoff owns the character
)

// Future is returned by Submit so callers (tests and the local sample) can
// wait for a settlement without blocking the channel main loop.
type Future struct {
	done chan Outcome
}

func newFuture() *Future {
	return &Future{done: make(chan Outcome, 1)}
}

func (f *Future) complete(o Outcome) {
	select {
	case f.done <- o:
	default:
	}
}

// Wait blocks until the settlement finishes.
func (f *Future) Wait() Outcome {
	return <-f.done
}

// WaitTimeout waits up to d; the second return is false on timeout.
func (f *Future) WaitTimeout(d time.Duration) (Outcome, bool) {
	select {
	case o := <-f.done:
		return o, true
	case <-time.After(d):
		return "", false
	}
}

// recorderCapacity bounds the number of latency samples retained by a
// long-running coordinator (a ring buffer). The budget tests use at most a few
// hundred samples; production keeps the most recent 4096.
const recorderCapacity = 4096

// Recorder collects settlement latency samples for the budget measurements.
type Recorder struct {
	mu      sync.Mutex
	samples []time.Duration // ring buffer of at most recorderCapacity entries
	head    int
}

func (r *Recorder) Observe(d time.Duration) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if len(r.samples) < recorderCapacity {
		r.samples = append(r.samples, d)
	} else {
		r.samples[r.head] = d
		r.head = (r.head + 1) % recorderCapacity
	}
	r.mu.Unlock()
}

func (r *Recorder) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.samples)
}

// Percentile returns the p-th percentile (0..100) using nearest-rank over the
// retained samples.
func (r *Recorder) Percentile(p float64) time.Duration {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	samples := make([]time.Duration, len(r.samples))
	copy(samples, r.samples)
	r.mu.Unlock()
	if len(samples) == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	if p <= 0 {
		return samples[0]
	}
	if p >= 100 {
		return samples[len(samples)-1]
	}
	idx := int(p/100*float64(len(samples)-1) + 0.5)
	if idx >= len(samples) {
		idx = len(samples) - 1
	}
	return samples[idx]
}

// Samples returns a copy of the retained latencies (in ring storage order).
func (r *Recorder) Samples() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]time.Duration, len(r.samples))
	copy(out, r.samples)
	return out
}

type queuedRequest struct {
	req DepartureRequest
	fut *Future
}

// DepartureCoordinator executes departure sagas off the channel dispatch loop
// with per-character FIFO serialization and unbounded retry of store steps.
type DepartureCoordinator struct {
	Store LifecycleStore

	// Sleep is the backoff function; tests replace it with a no-op.
	Sleep func(time.Duration)
	// Now is the clock used for latency samples; tests may override.
	Now func() time.Time
	// BackoffBase is the initial retry backoff (doubled per attempt, capped).
	BackoffBase time.Duration
	// Logf receives retry diagnostics; tests may silence it.
	Logf func(format string, args ...any)

	recorder Recorder

	mu      sync.Mutex
	workers map[int32]chan *queuedRequest
}

// NewDepartureCoordinator creates a coordinator with production defaults.
func NewDepartureCoordinator(store LifecycleStore) *DepartureCoordinator {
	return &DepartureCoordinator{
		Store:       store,
		Sleep:       time.Sleep,
		Now:         time.Now,
		BackoffBase: 50 * time.Millisecond,
		Logf:        log.Printf,
		workers:     make(map[int32]chan *queuedRequest),
	}
}

// Recorder exposes the latency samples.
func (c *DepartureCoordinator) Recorder() *Recorder { return &c.recorder }

func (c *DepartureCoordinator) logf(format string, args ...any) {
	if c.Logf != nil {
		c.Logf(format, args...)
	}
}

func (c *DepartureCoordinator) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *DepartureCoordinator) sleep(d time.Duration) {
	if c.Sleep != nil {
		c.Sleep(d)
		return
	}
	time.Sleep(d)
}

// Submit enqueues a departure. It never blocks on database work and is safe to
// call from the channel main loop.
func (c *DepartureCoordinator) Submit(req DepartureRequest) *Future {
	fut := newFuture()
	if c == nil || c.Store == nil || req.CharID == 0 {
		fut.complete(OutcomeSuperseded)
		return fut
	}

	c.mu.Lock()
	ch, ok := c.workers[req.CharID]
	if !ok {
		ch = make(chan *queuedRequest, 64)
		c.workers[req.CharID] = ch
		go c.runWorker(req.CharID, ch)
	}
	c.mu.Unlock()

	q := &queuedRequest{req: req, fut: fut}
	select {
	case ch <- q:
	default:
		// A single character never produces 64 pending departures; if it
		// somehow does, hand the blocking enqueue to a helper goroutine so
		// the main loop still never blocks.
		go func() { ch <- q }()
	}
	return fut
}

func (c *DepartureCoordinator) runWorker(charID int32, ch chan *queuedRequest) {
	for q := range ch {
		outcome := c.settle(q.req)
		q.fut.complete(outcome)
	}
}

// settle runs the idempotent saga. It only returns a terminal outcome after
// every required step has succeeded (retries never give up).
func (c *DepartureCoordinator) settle(req DepartureRequest) Outcome {
	start := c.now()
	defer func() { c.recorder.Observe(c.now().Sub(start)) }()

	// Step 1: durable character save. The account stays locked and the world
	// is not notified until this succeeds.
	if req.Save != nil {
		c.retryStep(req, "save", req.Save)
	}

	// Expected handoff: the old channel's job ends after the save.
	if req.Kind == DepartureMigration {
		return OutcomeMigrationSaved
	}

	// Step 2: read current presence (retried).
	var pres Presence
	c.retryStep(req, "presence-load", func() error {
		p, err := c.Store.LoadPresence(req.CharID)
		if err != nil {
			return err
		}
		pres = p
		return nil
	})

	// A duplicate notification for an already-converged character is a no-op.
	if pres.Terminal() {
		return OutcomeAlreadyTerminal
	}

	// Step 3: atomic ownership-guarded clear. This compare-and-swap is the
	// linearization point that prevents a stale old-channel settlement from
	// clobbering a destination channel that already claimed the character.
	var applied bool
	c.retryStep(req, "presence-clear", func() error {
		a, err := c.Store.ClearPresence(ClearRequest{
			CharID:         req.CharID,
			Owner:          req.Owner,
			OwnerID:        req.OwnerID,
			AbortMigration: req.AbortMigration,
		})
		if err != nil {
			return err
		}
		applied = a
		return nil
	})
	if !applied {
		c.logf("departure: char=%d source=%s clear lost ownership race; skipping unlock/notify", req.CharID, req.Source)
		return OutcomeSuperseded
	}

	// Step 4: unlock the account iff nothing (this or another character, or
	// a live migration) still keeps it active.
	c.retryStep(req, "account-reconcile", func() error {
		return c.Store.ReconcileAccount(req.AccountID)
	})

	// Step 5: world offline notification, exactly once per applied clear.
	c.Store.NotifyOffline(req.CharID, req.Name, req.GuildID)
	return OutcomeSettled
}

// retryStep runs fn until it succeeds, backing off exponentially. The saga
// must eventually complete: giving up would lock the account forever or leak
// presence after a database blip.
func (c *DepartureCoordinator) retryStep(req DepartureRequest, step string, fn func() error) {
	attempt := 0
	for {
		err := fn()
		if err == nil {
			if attempt > 0 {
				c.logf("departure: char=%d step=%s recovered after %d attempts", req.CharID, step, attempt+1)
			}
			return
		}
		attempt++
		if attempt == 1 || attempt%20 == 0 {
			c.logf("departure: char=%d step=%s failed (attempt %d): %v", req.CharID, step, attempt, err)
		}
		base := c.BackoffBase
		if base <= 0 {
			base = 50 * time.Millisecond
		}
		d := base << minInt(attempt-1, 6)
		if d > time.Second {
			d = time.Second
		}
		c.sleep(d)
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// OfflineNotice records a world offline notification emitted by the store.
type OfflineNotice struct {
	CharID   int32
	Name     string
	GuildID  int32
	Sequence int64
}

// MemoryCharacter is the in-memory row shape used by MemoryLifecycleStore.
type MemoryCharacter struct {
	AccountID   int32
	ChannelID   int32
	MigrationID int32
	InCashShop  bool
	Pending     *MemoryPending
	SaveCount   int
}

// MemoryPending mirrors a pending_migrations row.
type MemoryPending struct {
	DestinationType string
	DestinationID   int32
	Consumed        bool
	ExpiresAtMS     int64
}

// MemoryLifecycleStore is a concurrency-safe in-memory LifecycleStore used by
// the repeatable local sample (cmd/disconnectlab) and the acceptance tests.
// It implements the same guarded compare-and-swap and account reconciliation
// semantics as the MySQL adapter.
type MemoryLifecycleStore struct {
	mu sync.Mutex

	chars    map[int32]*MemoryCharacter
	accounts map[int32]*struct {
		LoggedIn bool
	}
	notices []OfflineNotice
	events  []string

	noticeSeq int64

	// OpDelay, when non-nil, is invoked on every store operation to simulate
	// database round-trip latency (the delay runs outside the lock).
	OpDelay func(op string)

	// DB down simulation: when dbDown is true every gated operation fails
	// with ErrStoreUnavailable.
	dbDown atomic.Bool
	// FailFirstN, when > 0, makes the next N gated calls fail once.
	failRemaining atomic.Int64
}

// NewMemoryLifecycleStore creates an empty sample store.
func NewMemoryLifecycleStore() *MemoryLifecycleStore {
	return &MemoryLifecycleStore{
		chars:    make(map[int32]*MemoryCharacter),
		accounts: make(map[int32]*struct{ LoggedIn bool }),
	}
}

// SeedAccount marks an account existing and optionally logged in.
func (m *MemoryLifecycleStore) SeedAccount(accountID int32, loggedIn bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.accounts[accountID] = &struct {
		LoggedIn bool
	}{LoggedIn: loggedIn}
}

// SeedCharacter inserts a character row with the given presence.
func (m *MemoryLifecycleStore) SeedCharacter(charID, accountID, channelID, migrationID int32, inCashShop bool, pending *MemoryPending) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.chars[charID] = &MemoryCharacter{
		AccountID:   accountID,
		ChannelID:   channelID,
		MigrationID: migrationID,
		InCashShop:  inCashShop,
		Pending:     pending,
	}
	if _, ok := m.accounts[accountID]; !ok {
		m.accounts[accountID] = &struct{ LoggedIn bool }{LoggedIn: true}
	}
}

// SetDBDown toggles the simulated database outage.
func (m *MemoryLifecycleStore) SetDBDown(down bool) { m.dbDown.Store(down) }

// FailNextN makes the next n gated store/save calls return an error.
func (m *MemoryLifecycleStore) FailNextN(n int64) { m.failRemaining.Store(n) }

// IsAccountLoggedIn reports the persisted login bit (relogin gate).
func (m *MemoryLifecycleStore) IsAccountLoggedIn(accountID int32) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.accounts[accountID]
	return ok && a.LoggedIn
}

// CanLogin mirrors the login server's decision: the account may authenticate
// and select a character once the login bit is clear.
func (m *MemoryLifecycleStore) CanLogin(accountID int32) bool {
	return !m.IsAccountLoggedIn(accountID)
}

// Character returns a copy of the character row for assertions.
func (m *MemoryLifecycleStore) Character(charID int32) MemoryCharacter {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.chars[charID]
	if !ok {
		return MemoryCharacter{ChannelID: -1, MigrationID: -1}
	}
	cp := *c
	if c.Pending != nil {
		p := *c.Pending
		cp.Pending = &p
	}
	return cp
}

// Notices returns a copy of the offline notifications emitted so far.
func (m *MemoryLifecycleStore) Notices() []OfflineNotice {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]OfflineNotice, len(m.notices))
	copy(out, m.notices)
	return out
}

// NoticeCount returns the number of world offline notifications.
func (m *MemoryLifecycleStore) NoticeCount(charID int32) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, nt := range m.notices {
		if nt.CharID == charID {
			n++
		}
	}
	return n
}

// Events returns the ordered saga step log (save/presence/clear/reconcile/notify).
func (m *MemoryLifecycleStore) Events() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, len(m.events))
	copy(out, m.events)
	return out
}

// ClaimMigration simulates the destination server consuming the pending
// migration and taking ownership of the character.
func (m *MemoryLifecycleStore) ClaimMigration(charID, destinationChannel int32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.chars[charID]
	if c == nil {
		return
	}
	if c.Pending != nil {
		c.Pending.Consumed = true
	}
	c.Pending = nil
	c.MigrationID = -1
	c.InCashShop = false
	c.ChannelID = destinationChannel
}

// SaveFunc returns a Save closure backed by the fake store (fault-gated and
// latency-simulated), suitable for DepartureRequest.Save.
func (m *MemoryLifecycleStore) SaveFunc(charID int32) func() error {
	return func() error { return m.SaveCharacter(charID) }
}

// SaveCharacter simulates the character checkpoint save.
func (m *MemoryLifecycleStore) SaveCharacter(charID int32) error {
	if err := m.gate("save"); err != nil {
		return err
	}
	if m.OpDelay != nil {
		m.OpDelay("save")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.chars[charID]
	if !ok {
		return fmt.Errorf("character %d missing", charID)
	}
	c.SaveCount++
	m.events = append(m.events, "save")
	return nil
}

func (m *MemoryLifecycleStore) gate(op string) error {
	if m.dbDown.Load() {
		return ErrStoreUnavailable
	}
	if n := m.failRemaining.Load(); n > 0 {
		if m.failRemaining.Add(-1) >= 1 {
			return ErrStoreUnavailable
		}
	}
	return nil
}

func (m *MemoryLifecycleStore) delayOp(op string) {
	if m.OpDelay != nil {
		m.OpDelay(op)
	}
}

// LoadPresence implements LifecycleStore.
func (m *MemoryLifecycleStore) LoadPresence(charID int32) (Presence, error) {
	if err := m.gate("presence-load"); err != nil {
		return Presence{}, err
	}
	m.delayOp("presence-load")
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.chars[charID]
	if !ok {
		return Presence{ChannelID: -1, MigrationID: -1}, nil
	}
	p := Presence{
		ChannelID:   c.ChannelID,
		MigrationID: c.MigrationID,
		InCashShop:  c.InCashShop,
	}
	if c.Pending != nil && !c.Pending.Consumed {
		nowMS := time.Now().UnixMilli()
		if c.Pending.ExpiresAtMS == 0 || c.Pending.ExpiresAtMS >= nowMS {
			p.ActivePending = true
			p.PendingDestination = c.Pending.DestinationID
		}
	}
	m.events = append(m.events, "presence")
	return p, nil
}

// ClearPresence implements the guarded compare-and-swap.
func (m *MemoryLifecycleStore) ClearPresence(req ClearRequest) (bool, error) {
	if err := m.gate("presence-clear"); err != nil {
		return false, err
	}
	m.delayOp("presence-clear")
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.chars[req.CharID]
	if !ok {
		return false, nil
	}

	match := false
	switch req.Owner {
	case OwnerCashShop:
		match = c.InCashShop
	case OwnerChannel:
		if req.AbortMigration {
			match = c.ChannelID == req.OwnerID && c.MigrationID != -1
		} else {
			match = c.ChannelID == req.OwnerID && c.MigrationID == -1
		}
	}
	if !match {
		m.events = append(m.events, "clear-miss")
		return false, nil
	}

	c.ChannelID = -1
	c.MigrationID = -1
	c.InCashShop = false
	c.Pending = nil
	m.events = append(m.events, "clear")
	return true, nil
}

// ReconcileAccount mirrors common.ReconcileAccountLoginState.
func (m *MemoryLifecycleStore) ReconcileAccount(accountID int32) error {
	if err := m.gate("account-reconcile"); err != nil {
		return err
	}
	m.delayOp("account-reconcile")
	m.mu.Lock()
	defer m.mu.Unlock()

	activeCharacters := 0
	activeMigrations := 0
	for _, c := range m.chars {
		if c.AccountID != accountID {
			continue
		}
		if c.ChannelID != -1 || c.InCashShop {
			activeCharacters++
		}
		if c.Pending != nil && !c.Pending.Consumed {
			nowMS := time.Now().UnixMilli()
			if c.Pending.ExpiresAtMS == 0 || c.Pending.ExpiresAtMS >= nowMS {
				activeMigrations++
			}
		}
	}
	if activeCharacters > 0 || activeMigrations > 0 {
		m.events = append(m.events, "reconcile-busy")
		return nil
	}

	if a, ok := m.accounts[accountID]; ok {
		a.LoggedIn = false
	}
	for _, c := range m.chars {
		if c.AccountID == accountID {
			c.MigrationID = -1
			c.InCashShop = false
			c.Pending = nil
		}
	}
	m.events = append(m.events, "reconcile")
	return nil
}

// NotifyOffline records the notification.
func (m *MemoryLifecycleStore) NotifyOffline(charID int32, name string, guildID int32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.noticeSeq++
	m.notices = append(m.notices, OfflineNotice{
		CharID: charID, Name: name, GuildID: guildID, Sequence: m.noticeSeq,
	})
	m.events = append(m.events, "notify")
}
