package poweractions

import (
	"sync"
)

// gate serializes the actions targeting a single (BMC, system) pair. At most
// one action holds the slot at any instant; everyone else either blocks on a
// FIFO condition variable (queue policy) or is turned away (reject policy).
//
// The gate enforces only mutual exclusion and wake ordering; it does not talk
// to the store or execute BMC work.
type gate struct {
	mu      sync.Mutex
	busy    bool
	waiters []*waiter
}

// waiter is one queued action's place in line.
type waiter struct {
	ready  chan struct{} // closed when this waiter reaches the head
	cancel chan struct{} // closed if the action gives up before its turn
	once   sync.Once
}

func newWaiter() *waiter {
	return &waiter{ready: make(chan struct{}), cancel: make(chan struct{})}
}

// tryAcquire claims the slot when it is free. It never blocks.
func (g *gate) tryAcquire() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.busy {
		return false
	}
	g.busy = true
	return true
}

// enqueue appends a waiter and returns it. The caller selects on ready (slot
// granted), cancel (client gave up), and the shutdown channel.
func (g *gate) enqueue(w *waiter) {
	g.mu.Lock()
	g.waiters = append(g.waiters, w)
	g.mu.Unlock()
}

// release frees the slot and hands it to the head waiter that has not
// cancelled. Cancelled waiters are removed without being woken as ready.
func (g *gate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for len(g.waiters) > 0 {
		head := g.waiters[0]
		g.waiters = g.waiters[1:]
		select {
		case <-head.cancel:
			continue // abandoned while queued; skip it
		default:
		}
		g.busy = true
		close(head.ready)
		return
	}
	g.busy = false
}

// isIdle reports whether the gate holds no slot and has no waiters, so it can
// be reaped without affecting any action.
func (g *gate) isIdle() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return !g.busy && len(g.waiters) == 0
}

// abandon removes a queued waiter (client cancellation or shutdown) and frees
// its place without changing the current slot holder.
func (g *gate) abandon(w *waiter) {
	w.once.Do(func() { close(w.cancel) })
	g.mu.Lock()
	for i, candidate := range g.waiters {
		if candidate == w {
			g.waiters = append(g.waiters[:i], g.waiters[i+1:]...)
			break
		}
	}
	g.mu.Unlock()
}

// gateKeeper owns one gate per target key.
type gateKeeper struct {
	mu    sync.Mutex
	gates map[string]*gate
}

func newGateKeeper() *gateKeeper {
	return &gateKeeper{gates: map[string]*gate{}}
}

// gateFor returns the gate for target, creating it on first use.
func (k *gateKeeper) gateFor(target string) *gate {
	k.mu.Lock()
	defer k.mu.Unlock()
	g, ok := k.gates[target]
	if !ok {
		g = &gate{}
		k.gates[target] = g
	}
	return g
}

// queuedCount reports how many actions are queued (not holding the slot) for
// target, primarily for diagnostics and tests.
func (k *gateKeeper) queuedCount(target string) int {
	k.mu.Lock()
	g, ok := k.gates[target]
	k.mu.Unlock()
	if !ok {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.waiters)
}

// reapIdleGates drops gates with no holder and no waiters, bounding the
// keeper's memory for daemons that see many transient targets.
func (k *gateKeeper) reapIdleGates() {
	k.mu.Lock()
	defer k.mu.Unlock()
	for target, g := range k.gates {
		if g.isIdle() {
			delete(k.gates, target)
		}
	}
}
