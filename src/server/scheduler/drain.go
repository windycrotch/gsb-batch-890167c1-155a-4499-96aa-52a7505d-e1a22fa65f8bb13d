package scheduler

/**
 * drain.go - backend draining lifecycle and connection tracking
 *
 * When a health check confirms a backend is unhealthy the scheduler moves
 * it from the serving phase into draining:
 *
 *   - new connections are excluded from election immediately;
 *   - already proxied TCP sessions keep being forwarded until they end
 *     naturally or the configured drain budget elapses;
 *   - when the budget elapses (or the budget is zero, or the backend is
 *     deleted from discovery mid-drain) the still-open tracked sessions
 *     are closed;
 *   - active connection counters are decremented as the sessions really
 *     end, and the backend reaches the drained/removed state with a zero
 *     count.
 *
 * All state in this file is mutated by the single scheduler goroutine.
 * Timer callbacks only deliver a value to the drainFire channel; the actual
 * transitions happen in the scheduler select loop.
 */

import (
	"net"
	"time"

	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/logging"
	"github.com/yyyar/gobetween/metrics"
)

/*
 * Internal drain phase. The API-visible phase string lives in
 * core.BackendStats.Phase and is kept consistent with this state.
 */
type drainPhase int

const (
	// drainServing: healthy (or healthcheck none) and eligible for election.
	drainServing drainPhase = iota
	// drainDraining: unhealthy transition observed; budget timer running;
	// existing sessions are still forwarded.
	drainDraining
	// drainClosing: budget expired / zero budget / backend deleted; tracked
	// sessions have been asked to close and counters are converging.
	drainClosing
	// drainDrained: all tracked sessions ended and the count is zero.
	drainDrained
)

/**
 * backendRuntime holds scheduler-private drain state for one Target.
 */
type backendRuntime struct {

	/* Current internal phase */
	phase drainPhase

	/*
	 * Generation counter bumped on every (re)arm of a drain. A timer fire
	 * carries the generation it was armed with; stale fires from a drain
	 * that was cancelled by recovery are ignored.
	 */
	gen uint64

	/* Budget expiry timer for the current drain generation */
	timer *time.Timer

	/*
	 * Still-open proxied TCP sessions for this backend, keyed by the
	 * client-side connection. Used to force-close sessions at budget
	 * expiry or on backend deletion.
	 */
	conns map[net.Conn]struct{}

	/* True when the backend has been removed from discovery and is being
	 * torn down; late health results and connections must not revive it. */
	removing bool
}

/**
 * drainFireEvent is delivered by a drain budget timer callback.
 */
type drainFireEvent struct {
	target core.Target
	gen    uint64
}

func newBackendRuntime() *backendRuntime {
	return &backendRuntime{
		phase: drainServing,
		conns: make(map[net.Conn]struct{}),
	}
}

/**
 * runtime returns the runtime state for target, creating it on demand.
 * Must be called from the scheduler goroutine.
 */
func (this *Scheduler) runtime(target core.Target) *backendRuntime {
	rt := this.runtimes[target]
	if rt == nil {
		rt = newBackendRuntime()
		this.runtimes[target] = rt
	}
	return rt
}

/**
 * backendEligible reports whether a backend may receive new connections.
 * Election and the management snapshot both derive from this predicate on
 * scheduler-owned state, so the two views can never contradict each other.
 */
func backendEligible(b *core.Backend, rt *backendRuntime) bool {
	return b.Stats.Live &&
		b.Stats.Discovered &&
		rt != nil &&
		!rt.removing &&
		rt.phase == drainServing
}

/**
 * cancelTimer stops the active drain budget timer, if any.
 */
func (rt *backendRuntime) cancelTimer() {
	if rt.timer != nil {
		rt.timer.Stop()
		rt.timer = nil
	}
}

/**
 * beginDrain transitions a healthy backend into the draining phase and arms
 * the budget timer. A zero budget closes the tracked sessions immediately
 * (the "immediate removal" degradation).
 */
func (this *Scheduler) beginDrain(target core.Target, b *core.Backend, rt *backendRuntime) {

	log := logging.For("scheduler/drain")

	budget := this.DrainBudget

	if budget <= 0 {
		rt.phase = drainClosing
		// Report the teardown as draining until the counters reach zero and
		// completeDrain flips it to "drained"; this keeps phase/live
		// consistent in every management snapshot.
		b.Stats.Phase = core.PhaseDraining
		log.Info("Backend marked unhealthy with zero drain budget, removing immediately: ", target,
			" active=", b.Stats.ActiveConnections)
		this.closeTrackedConns(rt)
		this.reapIfIdle(target, b, rt)
		return
	}

	rt.phase = drainDraining
	b.Stats.Phase = core.PhaseDraining

	rt.gen++
	gen := rt.gen

	rt.cancelTimer()
	rt.timer = time.AfterFunc(budget, func() {
		// The callback runs on a timer goroutine; hand the event to the
		// scheduler loop. Stop-aware so shutdown never blocks the timer.
		select {
		case this.drainFire <- drainFireEvent{target: target, gen: gen}:
		case <-this.stop:
		}
	})

	log.Info("Backend entering drain for ", budget, ": ", target,
		" active=", b.Stats.ActiveConnections)

	// No existing sessions to wait for: drain converges immediately while
	// still keeping the entry (and its health worker) for recovery.
	this.reapIfIdle(target, b, rt)
}

/**
 * HandleDrainBudgetExpired force-closes the sessions that survived the full
 * drain budget. Stale events (cancelled by recovery or superseded by a new
 * transition) are ignored via the generation.
 */
func (this *Scheduler) HandleDrainBudgetExpired(fire drainFireEvent) {

	log := logging.For("scheduler/drain")

	b, ok := this.backends[fire.target]
	if !ok {
		return
	}

	rt := this.runtimes[fire.target]
	if rt == nil {
		return
	}

	if rt.phase != drainDraining || rt.gen != fire.gen {
		// Recovered, re-drained in a later generation, or already torn down.
		return
	}

	log.Info("Drain budget elapsed, closing remaining connections: ", fire.target,
		" active=", b.Stats.ActiveConnections)

	rt.phase = drainClosing
	// Phase stays "draining" in the API until the counters actually reach
	// zero; then completeDrain flips it to "drained".
	this.closeTrackedConns(rt)
	this.reapIfIdle(fire.target, b, rt)
}

/**
 * beginRemoval is used when a backend disappears from discovery while it is
 * draining (or otherwise out of the serving pool). The drain budget no
 * longer applies: cancel it and close all sessions immediately. The map
 * entry and counters are removed once the last decrement arrives.
 */
func (this *Scheduler) beginRemoval(target core.Target, b *core.Backend, rt *backendRuntime) {

	log := logging.For("scheduler/drain")

	rt.removing = true
	rt.cancelTimer()
	rt.phase = drainClosing
	b.Stats.Live = false
	b.Stats.Phase = core.PhaseDraining

	log.Info("Backend deleted during drain, closing all connections: ", target,
		" active=", b.Stats.ActiveConnections)

	this.closeTrackedConns(rt)
	this.reapIfIdle(target, b, rt)
}

/**
 * closeTrackedConns closes every session currently tracked for the backend.
 * Closing the client side of each proxied session unwinds both copy
 * directions in the TCP server and produces the matching decrement ops.
 */
func (this *Scheduler) closeTrackedConns(rt *backendRuntime) {
	for conn := range rt.conns {
		_ = conn.Close()
	}
}

/**
 * reapIfIdle completes the drain/removal transition when the backend has no
 * counted connections left. Must be called from the scheduler goroutine.
 */
func (this *Scheduler) reapIfIdle(target core.Target, b *core.Backend, rt *backendRuntime) {
	if b.Stats.ActiveConnections != 0 {
		return
	}

	// Counter and tracker must agree; drop any stale tracks.
	for conn := range rt.conns {
		delete(rt.conns, conn)
	}

	this.handleConnectionEnded(target, b)
}

/**
 * handleConnectionEnded converges the drain state after a connection
 * decrement (or after a close request with zero counted connections).
 */
func (this *Scheduler) handleConnectionEnded(target core.Target, b *core.Backend) {

	rt := this.runtimes[target]
	if rt == nil {
		return
	}

	if b.Stats.ActiveConnections > 0 {
		return
	}

	if rt.removing {
		// Discovery deletion cleanup is complete: drop the entry, runtime,
		// metrics labels and reconcile healthcheck/counter workers.
		this.removeBackend(target)
		this.syncAuxiliaryTargets()
		return
	}

	if rt.phase == drainDraining || rt.phase == drainClosing {
		rt.cancelTimer()
		rt.phase = drainDrained
		b.Stats.Phase = core.PhaseDrained
		logging.For("scheduler/drain").Info("Backend fully drained: ", target)
	}
}

/**
 * removeBackend deletes the backend entry, its runtime and prometheus labels.
 * Callers are responsible for syncing healthcheck/counter target sets when
 * they need workers/counters stopped. Must be called from the scheduler loop.
 */
func (this *Scheduler) removeBackend(target core.Target) {

	b, ok := this.backends[target]
	if !ok {
		return
	}

	metrics.RemoveBackend(this.StatsHandler.Name, b)

	delete(this.backends, target)

	if rt := this.runtimes[target]; rt != nil {
		rt.cancelTimer()
		delete(this.runtimes, target)
	}

	logging.For("scheduler/drain").Info("Backend removed from scheduler pool: ", target)
}

/**
 * syncAuxiliaryTargets reconciles healthcheck workers and bandwidth counters
 * with the current backend target set. Safe to call from the scheduler loop;
 * the stop-aware selects avoid blocking during shutdown.
 */
func (this *Scheduler) syncAuxiliaryTargets() {

	targets := this.Targets()

	select {
	case this.Healthcheck.In <- targets:
	case <-this.stop:
	}

	select {
	case this.StatsHandler.BackendsCounter.In <- targets:
	case <-this.stop:
	}
}
