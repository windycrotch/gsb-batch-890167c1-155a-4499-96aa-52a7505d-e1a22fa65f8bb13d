package ingestor

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/datvietvac-techhub/open-streamer/internal/buffer"
	"github.com/datvietvac-techhub/open-streamer/internal/domain"
	"github.com/datvietvac-techhub/open-streamer/internal/ingestor/push"
)

// Registry maps ingest credentials (stream code used as key) to the
// destination buffer for a specific stream. Push servers (RTMP, SRT) use this
// to route incoming connections to the correct Buffer Hub slot.
//
// Only streams configured with a publish:// input URL are registered here.
// The registry key is always the stream code — encoders do not need to know
// an app name; the stream code alone is sufficient to locate the slot.
//
// Occupancy model (slot lifecycle follows the real connection lifecycle):
//
//   - Acquire marks the slot occupied for the duration of ONE connection and
//     returns an opaque lease token. Only one active pusher per key is
//     allowed; a second Acquire fails with push.ErrStreamAlreadyActive.
//   - Release(key, lease) only frees the slot when the lease matches the
//     current owner. A late Release from a dead connection can therefore
//     never evict a newer, healthy connection's occupancy.
//   - Close rejects every subsequent Acquire (service shutdown: no new
//     pushes) and atomically frees all still-occupied slots, returning the
//     number released so callers can assert the shutdown budget.
type Registry struct {
	mu      sync.Mutex
	entries map[string]registryEntry
	closed  atomic.Bool
}

type registryEntry struct {
	streamID      domain.StreamCode // logical stream identifier
	bufferWriteID domain.StreamCode // Buffer Hub slot for buf.Write
	buf           *buffer.Service
	active        bool   // true while a pusher holds this slot
	lease         uint64 // token of the current owner; bumps on every Acquire
}

// NewRegistry constructs an empty Registry.
func NewRegistry() *Registry {
	return &Registry{entries: make(map[string]registryEntry)}
}

// Register maps key to a stream's buffer.
// bufferWriteID is the slot used for buf.Write; if empty, streamID is used.
// Registering the same key twice updates the routing targets while PRESERVING
// any in-flight occupancy: a live pusher keeps writing to the slot until its
// connection ends, at which point Release frees it and the next Acquire uses
// the new targets. The active/lease state is intentionally not reset here —
// clearing it would let a second encoder double-write the same stream.
func (r *Registry) Register(key string, streamID domain.StreamCode, buf *buffer.Service, bufferWriteID domain.StreamCode) {
	if bufferWriteID == "" {
		bufferWriteID = streamID
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.entries[key] // zero value (active=false, lease=0) for a brand-new key
	e.streamID = streamID
	e.bufferWriteID = bufferWriteID
	e.buf = buf
	r.entries[key] = e
}

// Unregister removes a key from the registry. Any pusher currently holding
// the slot is detached from the routing table; subsequent Acquire calls for
// the key fail as "not registered".
func (r *Registry) Unregister(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.entries, key)
}

// Lookup returns the buffer write target, logical stream id, and buffer service
// for key without changing the active-pusher state.
// Used for pre-flight checks (e.g. SRT HandleConnect).
func (r *Registry) Lookup(key string) (bufferWriteID domain.StreamCode, streamID domain.StreamCode, buf *buffer.Service, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[key]
	if !ok {
		return "", "", nil, fmt.Errorf("ingestor: no stream registered for key %q", key)
	}
	return e.bufferWriteID, e.streamID, e.buf, nil
}

// Acquire atomically marks the slot for key as occupied and returns its
// targets together with an opaque lease token that the caller must pass back
// to Release when the connection ends.
//
// Returns push.ErrStreamAlreadyActive if another pusher is currently
// connected, ErrRegistryClosed once Close has been called, and a "not
// registered" error if key is unknown.
func (r *Registry) Acquire(key string) (bufferWriteID domain.StreamCode, streamID domain.StreamCode, buf *buffer.Service, lease uint64, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return "", "", nil, 0, push.ErrRegistryClosed
	}
	e, ok := r.entries[key]
	if !ok {
		return "", "", nil, 0, fmt.Errorf("ingestor: no stream registered for key %q", key)
	}
	if e.active {
		return "", "", nil, 0, push.ErrStreamAlreadyActive
	}
	e.lease++
	e.active = true
	r.entries[key] = e
	return e.bufferWriteID, e.streamID, e.buf, e.lease, nil
}

// Release clears the active-pusher mark for key so the next encoder can
// Acquire, but only when lease matches the slot's current owner. A stale
// Release (connection that already lost the slot, or a duplicate teardown
// callback) is therefore a safe no-op and can never evict a newer
// connection. It is also a no-op when the key was unregistered.
func (r *Registry) Release(key string, lease uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[key]
	if !ok || !e.active || e.lease != lease {
		return false
	}
	e.active = false
	r.entries[key] = e
	return true
}

// Close permanently stops accepting new push connections: every subsequent
// Acquire returns ErrRegistryClosed. All slots still occupied at call time
// are released atomically and the released count is returned so shutdown
// paths can verify the release budget. Registered routing entries are kept
// (a re-opened push server on the same registry keeps serving once a fresh
// Registry replaces the closed one — callers that want a full teardown also
// Unregister their keys). Safe to call multiple times; only the first call
// releases slots.
func (r *Registry) Close() int {
	if !r.closed.CompareAndSwap(false, true) {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	released := 0
	for k, e := range r.entries {
		if e.active {
			e.active = false
			r.entries[k] = e
			released++
		}
	}
	return released
}

// Reopen reverses a prior Close, making the registry accept Acquire calls
// again. Existing entries (and their occupancy state) are untouched. Used by
// tests and by registry-recycling shutdown/restart paths.
func (r *Registry) Reopen() {
	r.closed.Store(false)
}

// ActiveCount returns the number of slots currently held by a live pusher.
// Primarily used by shutdown assertions and metrics/tests.
func (r *Registry) ActiveCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.entries {
		if e.active {
			n++
		}
	}
	return n
}
