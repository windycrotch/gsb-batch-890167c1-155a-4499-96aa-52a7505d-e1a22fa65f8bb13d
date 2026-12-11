package stats

/**
 * handler.go - server stats handler
 *
 * @author Yaroslav Pogrebnyak <yyyaroslav@gmail.com>
 */

import (
	"fmt"
	"sync"
	"time"

	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/metrics"
	"github.com/yyyar/gobetween/stats/counters"
)

const (
	/* Stats update interval */
	INTERVAL = 2 * time.Second
)

/**
 * Handler processess data from server
 */
type Handler struct {

	/* Server's name */
	Name string

	/* Server counter */
	serverCounter *counters.BandwidthCounter
	/* Backends counters */
	BackendsCounter *counters.BackendsBandwidthCounter

	/* Current stats; guarded by mu */
	mu          sync.RWMutex
	latestStats Stats

	/*
	 * LiveBackends, when set, returns the authoritative current backend
	 * snapshots (including drain phase and per-backend active connection
	 * counts) directly from the scheduler. The periodic Backends channel
	 * push remains as a fallback / for metrics, but management reads use
	 * this live provider so counters converge as connections end instead
	 * of waiting for the 2s refresh.
	 */
	LiveBackends func() []core.Backend

	/* ----- channels ----- */

	/* Server traffic data */
	Traffic chan core.ReadWriteCount

	/* Server current connections count */
	Connections chan uint

	/* Current backends pool */
	Backends chan []core.Backend

	/* Channel for indicating stop request */
	stopChan chan bool

	/* Input channel for latest stats */
	ServerStats chan counters.BandwidthStats
}

/**
 * Creates new stats handler for the server
 * with name 'name'
 */
func NewHandler(name string) *Handler {

	handler := &Handler{
		Name:        name,
		ServerStats: make(chan counters.BandwidthStats, 1),
		Traffic:     make(chan core.ReadWriteCount),
		Connections: make(chan uint),
		Backends:    make(chan []core.Backend),
		stopChan:    make(chan bool),
		latestStats: Stats{
			RxTotal:  0,
			TxTotal:  0,
			RxSecond: 0,
			TxSecond: 0,
			Backends: []core.Backend{},
		},
	}

	handler.serverCounter = counters.NewBandwidthCounter(INTERVAL, handler.ServerStats)
	handler.BackendsCounter = counters.NewBackendsBandwidthCounter()

	Store.Lock()
	Store.handlers[name] = handler
	Store.Unlock()

	return handler
}

/**
 * Start handler work asynchroniously
 */
func (this *Handler) Start() {

	this.serverCounter.Start()
	this.BackendsCounter.Start()

	go func() {

		for {
			select {

			/* stop stats processor requested */
			case <-this.stopChan:

				this.serverCounter.Stop()
				this.BackendsCounter.Stop()

				Store.Lock()
				delete(Store.handlers, this.Name)
				Store.Unlock()

				// close channels
				close(this.ServerStats)
				close(this.Traffic)
				close(this.Connections)
				return

			/* New server stats available */
			case b := <-this.ServerStats:
				this.mu.Lock()
				this.latestStats.RxTotal = b.RxTotal
				this.latestStats.TxTotal = b.TxTotal
				this.latestStats.RxSecond = b.RxSecond
				this.latestStats.TxSecond = b.TxSecond
				this.mu.Unlock()

				metrics.ReportHandleStatsChange(fmt.Sprintf("%s", this.Name), b)

			/* New server backends with stats available */
			case backends := <-this.Backends:
				this.mu.Lock()
				this.latestStats.Backends = backends
				this.mu.Unlock()

			/* New sever connections count available */
			case connections := <-this.Connections:
				this.mu.Lock()
				this.latestStats.ActiveConnections = connections
				this.mu.Unlock()

				metrics.ReportHandleConnectionsChange(fmt.Sprintf("%s", this.Name), connections)

			/* New traffic stats available */
			case rwc := <-this.Traffic:
				// forward to counters
				go func() {
					this.serverCounter.Traffic <- rwc
					this.BackendsCounter.Traffic <- rwc
				}()
			}
		}
	}()

}

/**
 * Request handler stop and clear resources
 */
func (this *Handler) Stop() {
	this.stopChan <- true
}

/**
 * CurrentStats returns a concurrency-safe snapshot of the server stats.
 *
 * When a LiveBackends provider is registered (the scheduler), the backend
 * list is fetched on every call instead of using the periodically pushed
 * copy. This makes active connection counters and drain phases converge in
 * real time as connections end, rather than lagging behind the 2s stats
 * refresh interval.
 */
func (this *Handler) CurrentStats() Stats {

	this.mu.RLock()
	s := this.latestStats
	this.mu.RUnlock()

	if this.LiveBackends != nil {
		if backends := this.LiveBackends(); backends != nil {
			s.Backends = backends
		}
	}

	return s
}
