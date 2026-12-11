package scheduler

/**
 * scheduler.go - schedule operations on backends and manages them
 *
 * @author Yaroslav Pogrebnyak <yyyaroslav@gmail.com>
 */

import (
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/discovery"
	"github.com/yyyar/gobetween/healthcheck"
	"github.com/yyyar/gobetween/logging"
	"github.com/yyyar/gobetween/metrics"
	"github.com/yyyar/gobetween/stats"
	"github.com/yyyar/gobetween/stats/counters"
)

/**
 * Backend Operation action
 */
type OpAction int

/**
 * Constants for backend operation
 */
const (
	IncrementConnection OpAction = iota
	DecrementConnection
	IncrementRefused
	IncrementTx
	IncrementRx
)

/**
 * Operation on backend
 */
type Op struct {
	target core.Target
	op     OpAction
	param  interface{}

	/*
	 * conn is the client-side connection of a proxied TCP session when the
	 * operation is a connection increment/decrement. It is tracked per
	 * backend so that a drain budget expiry (or a backend deletion) can
	 * close exactly the still-open sessions of that backend. UDP sessions
	 * pass nil; UDP is outside the TCP drain path.
	 */
	conn net.Conn
}

/**
 * Request to elect backend
 */
type ElectRequest struct {
	Context  core.Context
	Response chan core.Backend
	Err      chan error
}

/**
 * Scheduler
 */
type Scheduler struct {

	/* Balancer impl */
	Balancer core.Balancer

	/* Discovery impl */
	Discovery *discovery.Discovery

	/* Healthcheck impl */
	Healthcheck *healthcheck.Healthcheck

	/* ----- backends ------*/

	/* Current cached backends map */
	backends map[core.Target]*core.Backend

	/* Per-backend drain / connection-tracking runtime state */
	runtimes map[core.Target]*backendRuntime

	/* Stats */
	StatsHandler *stats.Handler

	/*
	 * DrainBudget is the configured grace period for healthy->unhealthy
	 * transitions. Zero means immediate removal (no drain window).
	 */
	DrainBudget time.Duration

	/* ----- channels ----- */

	/* Backend operation channel */
	ops chan Op

	/* Stop channel (closed once on Stop) */
	stop chan struct{}

	stopOnce sync.Once

	/* Elect backend channel */
	elect chan ElectRequest

	/* Serialized external backend list updates (deletion / management) */
	backendsUpdate chan []core.Backend

	/* Live snapshot requests from the management API */
	snapshot chan chan []core.Backend

	/* Drain budget timer expirations */
	drainFire chan drainFireEvent
}

/**
 * Start scheduler
 */
func (this *Scheduler) Start() {

	log := logging.For("scheduler")

	log.Info("Starting scheduler ", this.StatsHandler.Name)

	this.ops = make(chan Op)
	this.elect = make(chan ElectRequest)
	this.stop = make(chan struct{})
	this.backends = make(map[core.Target]*core.Backend)
	this.runtimes = make(map[core.Target]*backendRuntime)
	this.backendsUpdate = make(chan []core.Backend)
	this.snapshot = make(chan chan []core.Backend)
	this.drainFire = make(chan drainFireEvent, 64)

	// Serve management reads from the authoritative scheduler state.
	this.StatsHandler.LiveBackends = this.LiveBackends

	this.Discovery.Start()
	this.Healthcheck.Start()

	// backends stats pusher ticker
	backendsPushTicker := time.NewTicker(2 * time.Second)

	/**
	 * Goroutine updates and manages backends
	 */
	go func() {
		for {
			select {

			/* ----- discovery ----- */

			// handle newly discovered backends
			case backends := <-this.Discovery.Discover():
				this.HandleBackendsUpdate(backends)
				this.syncAuxiliaryTargets()

			// externally requested backend list update (e.g. backend deleted)
			case backends := <-this.backendsUpdate:
				this.HandleBackendsUpdate(backends)
				this.syncAuxiliaryTargets()

			/* ------ healthcheck ----- */

			// handle backend healthcheck result
			case checkResult := <-this.Healthcheck.Out:
				this.HandleBackendLiveChange(checkResult.Target, checkResult.Status == healthcheck.Healthy)

			/* ----- drain ----- */

			// drain budget elapsed for a backend
			case fire := <-this.drainFire:
				this.HandleDrainBudgetExpired(fire)

			/* ----- management snapshots ----- */

			// serve a live backend snapshot to the stats/management API
			case reply := <-this.snapshot:
				reply <- this.Backends()

			/* ----- stats ----- */

			// push current backends to stats handler
			case <-backendsPushTicker.C:
				this.StatsHandler.Backends <- this.Backends()

			// handle new bandwidth stats of a backend
			case bs := <-this.StatsHandler.BackendsCounter.Out:
				this.HandleBackendStatsChange(bs.Target, &bs)

			/* ----- operations ----- */

			// handle backend operation
			case op := <-this.ops:
				this.HandleOp(op)

			// elect backend
			case electReq := <-this.elect:
				this.HandleBackendElect(electReq)

			/* ----- stop ----- */

			// handle scheduler stop
			case <-this.stop:
				log.Info("Stopping scheduler ", this.StatsHandler.Name)
				backendsPushTicker.Stop()
				this.Discovery.Stop()
				this.Healthcheck.Stop()
				metrics.RemoveServer(fmt.Sprintf("%s", this.StatsHandler.Name), this.backends)
				return
			}
		}
	}()
}

/**
 * Returns targets of current backends
 */
func (this *Scheduler) Targets() []core.Target {

	keys := make([]core.Target, 0, len(this.backends))
	for k := range this.backends {
		keys = append(keys, k)
	}

	return keys
}

/**
 * Return current backends
 */
func (this *Scheduler) Backends() []core.Backend {

	backends := make([]core.Backend, 0, len(this.backends))
	for _, b := range this.backends {
		backends = append(backends, *b)
	}

	return backends
}

/**
 * Updated backend stats
 */
func (this *Scheduler) HandleBackendStatsChange(target core.Target, bs *counters.BandwidthStats) {

	backend, ok := this.backends[target]
	if !ok {
		logging.For("scheduler").Warn("No backends for checkResult ", target)
		return
	}

	backend.Stats.RxBytes = bs.RxTotal
	backend.Stats.TxBytes = bs.TxTotal
	backend.Stats.RxSecond = bs.RxSecond
	backend.Stats.TxSecond = bs.TxSecond

	metrics.ReportHandleBackendStatsChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, this.backends)
}

/**
 * Updated backend live status.
 *
 * This is the single healthy<->unhealthy transition point. An unhealthy
 * result moves the backend into the draining phase: it is immediately
 * excluded from election while existing sessions keep being forwarded
 * until the drain budget expires. A healthy result cancels any pending
 * drain and returns the same backend entry (same Target key) to the
 * selectable pool.
 */
func (this *Scheduler) HandleBackendLiveChange(target core.Target, live bool) {

	log := logging.For("scheduler")

	backend, ok := this.backends[target]
	if !ok {
		log.Warn("No backends for checkResult ", target)
		return
	}

	rt := this.runtime(target)

	// The backend has been deleted from discovery and its connections are
	// being cleaned up; late health results must not resurrect it.
	if rt.removing {
		return
	}

	if live {
		backend.Stats.Live = true

		if rt.phase != drainServing {
			// Recovery before drain completion (or after convergence): cancel
			// the budget timer and rejoin the pool without touching the map
			// key, so no duplicate entry or counter can be created.
			rt.cancelTimer()
			rt.phase = drainServing
			rt.gen++
			backend.Stats.Phase = core.PhaseActive
			log.Info("Backend recovered and rejoining pool: ", target)
		}

		metrics.ReportHandleBackendLiveChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, true)
		return
	}

	// Unhealthy result. If the backend is already out of the selectable
	// pool (e.g. initial_status=unhealthy or a repeated edge), there is no
	// new transition to act on.
	if !backend.Stats.Live && rt.phase == drainServing == false {
		metrics.ReportHandleBackendLiveChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, false)
		return
	}

	backend.Stats.Live = false
	this.beginDrain(target, backend, rt)

	metrics.ReportHandleBackendLiveChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, false)
}

/**
 * Update backends map.
 *
 * Discovery updates reconcile the pool by Target key, so a backend that
 * flaps in/out of discovery or health keeps the same map entry and the same
 * counters. Backends that disappear from discovery while still healthy with
 * live connections keep the historical grace behavior; backends that are
 * already draining (or have no connections) are cleaned up together with
 * their tracked connections and counters.
 */
func (this *Scheduler) HandleBackendsUpdate(backends []core.Backend) {

	log := logging.For("scheduler")

	// first mark all existing backends as not discovered
	for _, b := range this.backends {
		b.Stats.Discovered = false
	}

	for _, b := range backends {
		oldB, ok := this.backends[b.Target]

		if ok {
			// if we have this backend, update it's discovery properties
			oldB.MergeFrom(b)
			// mark found backend as discovered
			oldB.Stats.Discovered = true
			continue
		}

		b := b // b has to be local variable in order to make unique pointers
		b.Stats.Discovered = true

		initialLive := this.Healthcheck.InitialBackendHealthCheckStatus() == healthcheck.Healthy
		b.Stats.Live = initialLive

		rt := this.runtime(b.Target)
		if initialLive {
			rt.phase = drainServing
			b.Stats.Phase = core.PhaseActive
		} else {
			// Starting as unhealthy: nothing to drain, but keep the entry so
			// later healthy checks can move it to the active phase.
			rt.phase = drainDrained
			b.Stats.Phase = core.PhaseDrained
		}

		this.backends[b.Target] = &b
	}

	// Reconcile backends that are no longer discovered.
	for t, b := range this.backends {
		if b.Stats.Discovered {
			continue
		}

		rt := this.runtimes[t]

		// Healthy backend with live connections that vanished from discovery
		// keeps serving them until they end (historical keeplast behavior).
		if b.Stats.Live && (rt == nil || rt.phase == drainServing) && b.Stats.ActiveConnections > 0 {
			continue
		}

		// No connections left: remove the entry and its metrics immediately.
		if b.Stats.ActiveConnections == 0 || rt == nil {
			log.Info("Removing undiscovered backend without active connections: ", t)
			this.removeBackend(t)
			continue
		}

		// The backend was deleted while draining: cancellation of the budget
		// is moot -- close its connections now and clean up as they end.
		log.Info("Backend deleted during drain, closing its connections: ", t)
		this.beginRemoval(t, b, rt)
	}
}

/**
 * Perform backend election
 */
func (this *Scheduler) HandleBackendElect(req ElectRequest) {

	// Filter only backends that are discovered and in the serving phase.
	// Draining/drained/removing backends are never elected, which is the
	// same state the management API reports for them, so election and the
	// observable pool can never disagree.
	var backends []*core.Backend
	for _, b := range this.backends {
		rt := this.runtime(b.Target)
		if !backendEligible(b, rt) {
			continue
		}

		backends = append(backends, b)
	}

	// Elect backend
	backend, err := this.Balancer.Elect(req.Context, backends)
	if err != nil {
		req.Err <- err
		return
	}

	req.Response <- *backend
}

/**
 * Handle operation on the backend
 */
func (this *Scheduler) HandleOp(op Op) {

	// Increment global counter, even if
	// backend for this count may be out of discovery pool
	switch op.op {
	case IncrementTx:
		this.StatsHandler.Traffic <- core.ReadWriteCount{CountWrite: op.param.(uint), Target: op.target}
		return
	case IncrementRx:
		this.StatsHandler.Traffic <- core.ReadWriteCount{CountRead: op.param.(uint), Target: op.target}
		return
	}

	log := logging.For("scheduler")

	backend, ok := this.backends[op.target]
	if !ok {
		log.Warn("Trying op ", op.op, " on not tracked target ", op.target)

		// A connection increment can race with a backend that was fully
		// removed (deletion cleanup reached zero first). The session is not
		// tracked anymore; close its client side so it cannot linger.
		if op.op == IncrementConnection && op.conn != nil {
			_ = op.conn.Close()
		}
		return
	}

	switch op.op {
	case IncrementRefused:
		backend.Stats.RefusedConnections++
	case IncrementConnection:
		backend.Stats.ActiveConnections++
		backend.Stats.TotalConnections++

		rt := this.runtime(op.target)
		if op.conn != nil {
			rt.conns[op.conn] = struct{}{}

			// A connection whose election raced with a backend deletion is
			// registered after the removal teardown started; close it too so
			// no session (and no count) leaks.
			if rt.removing {
				_ = op.conn.Close()
			}
		}
	case DecrementConnection:
		if backend.Stats.ActiveConnections > 0 {
			backend.Stats.ActiveConnections--
		}

		rt := this.runtimes[op.target]
		if rt != nil && op.conn != nil {
			delete(rt.conns, op.conn)
		}

		this.handleConnectionEnded(op.target, backend)
	default:
		log.Warn("Don't know how to handle op ", op.op)
	}

	// If the last decrement removed the backend from the map as part of a
	// deletion cleanup, its metrics labels were already deleted.
	if _, stillTracked := this.backends[op.target]; !stillTracked {
		return
	}

	metrics.ReportHandleOp(fmt.Sprintf("%s", this.StatsHandler.Name), op.target, this.backends)
}

/**
 * Stop scheduler
 */
func (this *Scheduler) Stop() {
	this.stopOnce.Do(func() {
		close(this.stop)
	})
}

/**
 * ApplyBackendsUpdate serializes an external backend list update through the
 * scheduler goroutine. It is the thread-safe entry point used by management
 * actions (and tests) that remove or replace the pool outside of discovery.
 */
func (this *Scheduler) ApplyBackendsUpdate(backends []core.Backend) {
	select {
	case this.backendsUpdate <- backends:
	case <-this.stop:
	}
}

/**
 * LiveBackends returns an authoritative copy of the current backends with
 * their drain phase and counters. It is safe to call from management API
 * goroutines and is serviced by the scheduler's single state loop, so the
 * returned state is linearizable with election decisions.
 */
func (this *Scheduler) LiveBackends() []core.Backend {

	reply := make(chan []core.Backend, 1)

	select {
	case this.snapshot <- reply:
	case <-this.stop:
		return nil
	}

	select {
	case backends := <-reply:
		return backends
	case <-this.stop:
		return nil
	}
}

/**
 * Take elect backend for proxying
 */
func (this *Scheduler) TakeBackend(context core.Context) (*core.Backend, error) {
	r := ElectRequest{context, make(chan core.Backend), make(chan error)}
	this.elect <- r
	select {
	case err := <-r.Err:
		return nil, err
	case backend := <-r.Response:
		return &backend, nil
	}
}

/**
 * Increment connection refused count for backend
 */
func (this *Scheduler) IncrementRefused(backend core.Backend) {
	this.ops <- Op{target: backend.Target, op: IncrementRefused, param: nil}
}

/**
 * Increment backend connection counter.
 *
 * The optional conn is the proxied client connection for TCP sessions; it
 * is registered for drain-time forced closure. UDP callers omit it.
 */
func (this *Scheduler) IncrementConnection(backend core.Backend, conn ...net.Conn) {
	var c net.Conn
	if len(conn) > 0 {
		c = conn[0]
	}
	this.ops <- Op{target: backend.Target, op: IncrementConnection, param: nil, conn: c}
}

/**
 * Decrement backends connection counter.
 *
 * The optional conn must match the one passed to IncrementConnection so the
 * drain tracker can release the session.
 */
func (this *Scheduler) DecrementConnection(backend core.Backend, conn ...net.Conn) {
	var c net.Conn
	if len(conn) > 0 {
		c = conn[0]
	}
	this.ops <- Op{target: backend.Target, op: DecrementConnection, param: nil, conn: c}
}

/**
 * Increment Rx stats for backend
 */
func (this *Scheduler) IncrementRx(backend core.Backend, c uint) {
	this.ops <- Op{target: backend.Target, op: IncrementRx, param: c}
}

/**
 * Increment Tx stats for backends
 */
func (this *Scheduler) IncrementTx(backend core.Backend, c uint) {
	this.ops <- Op{target: backend.Target, op: IncrementTx, param: c}
}
