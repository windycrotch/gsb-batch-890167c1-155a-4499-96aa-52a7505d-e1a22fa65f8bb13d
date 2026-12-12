package lifecycle

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Manager owns the channel -> session map and enforces every lifecycle
// invariant. The zero value is not usable; construct one with New.
type Manager struct {
	cfg Config

	auth Authenticator
	svc  BusinessService
	orch Orchestrator

	mu       sync.Mutex
	sessions map[ChannelID]*Session
	nextID   uint64
	closed   bool

	// wg tracks every heartbeat goroutine so Shutdown can prove none are
	// still running before it returns.
	wg sync.WaitGroup
}

// New constructs a Manager. All three collaborators are required: nil is a
// programming error and panics, because a session cannot be started without
// authentication, registration and announcement.
func New(cfg Config, auth Authenticator, svc BusinessService, orch Orchestrator) *Manager {
	if auth == nil || svc == nil || orch == nil {
		panic("lifecycle: authenticator, business service and orchestrator are required")
	}
	return &Manager{
		cfg:      cfg.withDefaults(),
		auth:     auth,
		svc:      svc,
		orch:     orch,
		sessions: make(map[ChannelID]*Session),
	}
}

// ActiveSessions returns a snapshot of the currently active channels. The
// returned slice is a copy; callers may keep it.
func (m *Manager) ActiveSessions() []ChannelID {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ChannelID, 0, len(m.sessions))
	for ch := range m.sessions {
		out = append(out, ch)
	}
	return out
}

// Get returns the live session for a channel, or ErrChannelNotFound once the
// channel has been fully reaped (or never existed). The pointer is only
// valid for observation; never mutate it.
func (m *Manager) Get(channel ChannelID) (*Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[channel]
	if !ok {
		return nil, ErrChannelNotFound
	}
	return s, nil
}

// Start runs the full broadcast-on path for a channel:
//
//  1. reject the attempt if the manager is shutting down,
//  2. claim the channel slot so a concurrent Start gets ErrChannelConflict,
//  3. authenticate the stream key,
//  4. register the stream with the business service,
//  5. announce it to the orchestrator,
//  6. publish the session and launch its heartbeat loop.
//
// If steps 3-5 fail, every completed step is compensated (retract, end
// stream) and the claimed slot is released before the error is returned, so
// no half-built session remains and a later Start on the same channel can
// succeed.
func (m *Manager) Start(parent context.Context, channel ChannelID, key StreamKey) (*Session, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrShuttingDown
	}
	if _, exists := m.sessions[channel]; exists {
		m.mu.Unlock()
		return nil, ErrChannelConflict
	}
	// Reserve the slot immediately. The placeholder is replaced atomically
	// once registration succeeds; on failure it is removed under the same
	// lock. While reserved, concurrent Starts see the conflict and Gets see
	// a session that has not gone active yet.
	m.nextID++
	reserved := newSession(m.nextID, channel, 0, m.cfg.Now(), false)
	m.sessions[channel] = reserved
	m.mu.Unlock()

	// Step 3: authenticate. A bounded context keeps a hung authenticator
	// from pinning the slot forever.
	authCtx, authCancel := context.WithTimeout(parent, m.cfg.ShutdownTimeout)
	err := m.auth.Authenticate(authCtx, channel, key)
	authCancel()
	if err != nil {
		m.abortReservation(channel, reserved)
		return nil, errors.Join(ErrAuthentication, err)
	}

	// Step 4: register on the business service.
	regCtx, regCancel := context.WithTimeout(parent, m.cfg.ShutdownTimeout)
	streamID, err := m.svc.RegisterStream(regCtx, channel)
	regCancel()
	if err != nil {
		m.abortReservation(channel, reserved)
		return nil, err
	}

	// Step 5: announce to the orchestrator. Failure must undo the business
	// registration so the backend does not keep a "live" stream with no
	// orchestrator presence.
	annCtx, annCancel := context.WithTimeout(parent, m.cfg.ShutdownTimeout)
	err = m.orch.Announce(annCtx, channel, streamID)
	annCancel()
	if err != nil {
		m.externalRetract(channel, streamID)
		m.externalEnd(streamID)
		m.abortReservation(channel, reserved)
		return nil, err
	}

	// Step 6: publish the real session and start the heartbeat loop. The
	// swap happens under the lock so a concurrent Stop can only ever see
	// one of the two sessions for the channel.
	m.mu.Lock()
	// Between releasing the lock above and re-acquiring it, Shutdown may
	// have run. Re-check closed here and tear the fully-built session down
	// through the normal Stop path rather than leaking it. A session built
	// after closing owns no heartbeat goroutine, so its loop-exit signal is
	// pre-closed, keeping Stop from waiting on a goroutine that will never
	// exist.
	session := newSession(reserved.id, channel, streamID, reserved.startedAt, !m.closed)
	if m.closed {
		session.markActive()
		m.sessions[channel] = session
		m.mu.Unlock()
		_ = m.Stop(channel, "shutdown-during-start")
		return nil, ErrShuttingDown
	}
	session.markActive()
	m.sessions[channel] = session
	m.mu.Unlock()

	m.wg.Add(1)
	go m.heartbeatLoop(session)

	return session, nil
}

// abortReservation removes a stillborn session placeholder. It must only be
// called on the failure path before markActive, and guarantees the channel is
// left with no session at all.
func (m *Manager) abortReservation(channel ChannelID, reserved *Session) {
	reserved.beginReaping("start-rollback")
	reserved.finalize()

	m.mu.Lock()
	defer m.mu.Unlock()
	// Only delete if the map still holds our placeholder. The identity
	// check keeps the invariant explicit even under a racing Shutdown.
	if cur, ok := m.sessions[channel]; ok && cur.id == reserved.id {
		delete(m.sessions, channel)
	}
}

// externalRetract / externalEnd undo remote side effects. Each call gets its
// own timeout derived from ShutdownTimeout so a misbehaving dependency cannot
// block local convergence forever. Errors are intentionally non-fatal: the
// single-terminal-state guarantee is local and must not depend on a remote
// call succeeding.
func (m *Manager) externalRetract(channel ChannelID, stream StreamID) {
	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.ShutdownTimeout)
	defer cancel()
	_ = m.orch.Retract(ctx, channel, stream)
}

func (m *Manager) externalEnd(stream StreamID) {
	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.ShutdownTimeout)
	defer cancel()
	_ = m.svc.EndStream(ctx, stream)
}

// Stop drives a channel through the single reaping path. It is safe to call
// from any of the three triggers (stream interruption, heartbeat-failure
// self-reap, external stop) and any number of times: only the first call
// performs teardown, later calls block until that teardown finishes and then
// return nil without side effects.
//
// After Stop returns nil, Get returns ErrChannelNotFound and the heartbeat
// goroutine has exited, so no further heartbeat or metadata report can be
// emitted.
func (m *Manager) Stop(channel ChannelID, reason string) error {
	m.mu.Lock()
	session, ok := m.sessions[channel]
	m.mu.Unlock()
	if !ok {
		// Idempotent: no active session means the requested terminal state
		// already holds.
		return nil
	}

	// beginReaping serializes concurrent callers: exactly one winner runs
	// teardown; every other caller waits for completion instead.
	if !session.beginReaping(reason) {
		return session.waitReaped(context.Background())
	}

	// Re-read under the lock: a racing in-flight Start may have replaced
	// the placeholder with the fully-built session between our two lock
	// acquisitions. Always finish tearing down the session that is actually
	// registered for the channel, and let the placeholder's own failure
	// path finalize itself.
	m.mu.Lock()
	if current, exists := m.sessions[channel]; exists && current.id != session.id {
		m.mu.Unlock()
		session.finalize()
		return m.Stop(channel, reason)
	}
	m.mu.Unlock()

	// Wait for the heartbeat loop to observe stopC and exit before making
	// external retract/end calls. This ordering is the guarantee that no
	// heartbeat or metadata report can be emitted after teardown completes.
	waitCtx, waitCancel := context.WithTimeout(context.Background(), m.cfg.ShutdownTimeout)
	waitErr := session.waitLoopExit(waitCtx)
	waitCancel()

	// External cleanup only applies to sessions that actually registered.
	// A placeholder (stream ID 0) never announced anything, so touching the
	// remote systems would fabricate state. Retract first so the
	// orchestrator stops routing before the business service ends the stream.
	if session.StreamID != 0 {
		m.externalRetract(channel, session.StreamID)
		m.externalEnd(session.StreamID)
	}

	m.mu.Lock()
	if cur, ok := m.sessions[channel]; ok && cur.id == session.id {
		delete(m.sessions, channel)
	}
	m.mu.Unlock()

	session.finalize()
	return waitErr
}

// heartbeatLoop is exactly one goroutine per active session. It exits on the
// first of: stopC closed (any Stop trigger, including Shutdown) or
// HeartbeatFailureLimit consecutive failed rounds, in which case it funnels
// into the same Stop path every other trigger uses.
func (m *Manager) heartbeatLoop(session *Session) {
	defer m.wg.Done()
	// loopDone must always be closed exactly once: on every return path and
	// before the self-reap Stop, which waits on it.
	defer close(session.loopDone)

	ticker := time.NewTicker(m.cfg.HeartbeatInterval)
	defer ticker.Stop()

	consecutiveFailures := 0

	for {
		select {
		case <-session.stopC:
			return
		case <-ticker.C:
		}

		// A Stop racing the tick wins: re-check before doing any work so a
		// report can never go out after teardown started.
		select {
		case <-session.stopC:
			return
		default:
		}

		if m.runHeartbeat(session) {
			consecutiveFailures = 0
			continue
		}
		consecutiveFailures++
		if consecutiveFailures >= m.cfg.HeartbeatFailureLimit {
			// Same reaping path as an external stop or stream interruption.
			// The detached goroutine is short-lived: Stop waits on loopDone,
			// which is already closing via the deferred close above.
			go func(ch ChannelID) {
				_ = m.Stop(ch, "heartbeat-failure-limit")
			}(session.ChannelID)
			return
		}
	}
}

// runHeartbeat performs one metadata + orchestrator heartbeat round. It
// returns true when every report succeeded. stopC is re-checked immediately
// before each external call and the call's context is cancelled the moment
// teardown begins, so a round can never emit a report once Stop has started,
// and a hung dependency cannot delay shutdown.
func (m *Manager) runHeartbeat(session *Session) bool {
	if session.Stopped() {
		return false
	}

	ok := true

	metaCtx, metaCancel := context.WithTimeout(context.Background(), m.cfg.HeartbeatInterval)
	go func() {
		select {
		case <-session.stopC:
			metaCancel()
		case <-metaCtx.Done():
		}
	}()
	err := m.svc.ReportMetadata(metaCtx, session.StreamID, StreamMetadata{
		IngestServer:      m.cfg.IngestServer,
		StreamTimeSeconds: int(m.cfg.Now().Sub(session.startedAt).Seconds()),
	})
	metaCancel()
	if err != nil {
		ok = false
	}

	// Second report of the round: re-check teardown so a Stop landing
	// between the two calls prevents the orchestrator ping entirely.
	if session.Stopped() {
		return false
	}

	hbCtx, hbCancel := context.WithTimeout(context.Background(), m.cfg.HeartbeatInterval)
	go func() {
		select {
		case <-session.stopC:
			hbCancel()
		case <-hbCtx.Done():
		}
	}()
	if err := m.orch.Heartbeat(hbCtx, session.ChannelID); err != nil {
		ok = false
	}
	hbCancel()

	return ok
}

// Shutdown reaps every active session. It returns nil when all sessions have
// converged within ShutdownTimeout (default 5s) and every heartbeat
// goroutine has exited; otherwise it returns the deadline error while still
// having requested teardown of every session. Start calls after Shutdown
// begins fail with ErrShuttingDown.
func (m *Manager) Shutdown(ctx context.Context) error {
	shutdownCtx, cancel := context.WithTimeout(ctx, m.cfg.ShutdownTimeout)
	defer cancel()

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return m.waitAll(shutdownCtx)
	}
	m.closed = true
	channels := make([]ChannelID, 0, len(m.sessions))
	for ch := range m.sessions {
		channels = append(channels, ch)
	}
	m.mu.Unlock()

	// Every Stop is independent; fan them out concurrently so the total
	// wall-clock is bounded by the slowest single-session teardown, not the
	// sum of them.
	var stopWG sync.WaitGroup
	errs := make(chan error, len(channels))
	for _, ch := range channels {
		stopWG.Add(1)
		go func(c ChannelID) {
			defer stopWG.Done()
			errs <- m.Stop(c, "service-shutdown")
		}(ch)
	}
	stopWG.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return err
		}
	}

	return m.waitAll(shutdownCtx)
}

// waitAll blocks until every heartbeat goroutine has exited or the context
// expires. This is the explicit "no unfinished heartbeat loops before
// process exit" guarantee.
func (m *Manager) waitAll(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
