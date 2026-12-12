package push_test

// registry_adapter_test.go — a minimal in-memory push.Registry used by the
// lifecycle integration tests. It mirrors ingestor.Registry's lease-based
// occupancy semantics (the production implementation lives in package
// ingestor and cannot be imported here without a cycle through the test
// harness). Behaviour under test — Acquire/Release/Close ownership — is
// asserted against this adapter plus the real RTMPServer, which is the
// component that owns the connection lifecycle.

import (
	"sync"
	"sync/atomic"

	"github.com/datvietvac-techhub/open-streamer/internal/buffer"
	"github.com/datvietvac-techhub/open-streamer/internal/domain"
	"github.com/datvietvac-techhub/open-streamer/internal/ingestor/push"
)

// registryAdapterShim is the concrete adapter; it satisfies push.Registry.
type registryAdapterShim struct {
	mu      sync.Mutex
	buf     *buffer.Service
	entries map[string]*adapterEntry
	closed  atomic.Bool
	lease   uint64
}

type adapterEntry struct {
	streamID domain.StreamCode
	active   bool
	lease    uint64
}

func newRegistryAdapter(buf *buffer.Service) *registryAdapterShim {
	return &registryAdapterShim{
		buf:     buf,
		entries: make(map[string]*adapterEntry),
	}
}

func (r *registryAdapterShim) register(key string, streamID domain.StreamCode) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e, ok := r.entries[key]; ok {
		e.streamID = streamID // keep occupancy on re-register
		return
	}
	r.entries[key] = &adapterEntry{streamID: streamID}
}

func (r *registryAdapterShim) activeCount() int {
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

func (r *registryAdapterShim) Lookup(key string) (domain.StreamCode, domain.StreamCode, *buffer.Service, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[key]
	if !ok {
		return "", "", nil, errNotFound(key)
	}
	return e.streamID, e.streamID, r.buf, nil
}

func (r *registryAdapterShim) Acquire(key string) (domain.StreamCode, domain.StreamCode, *buffer.Service, uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return "", "", nil, 0, push.ErrRegistryClosed
	}
	e, ok := r.entries[key]
	if !ok {
		return "", "", nil, 0, errNotFound(key)
	}
	if e.active {
		return "", "", nil, 0, push.ErrStreamAlreadyActive
	}
	r.lease++
	e.lease = r.lease
	e.active = true
	return e.streamID, e.streamID, r.buf, e.lease, nil
}

func (r *registryAdapterShim) Release(key string, lease uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[key]
	if !ok || !e.active || e.lease != lease {
		return false
	}
	e.active = false
	return true
}

// close mirrors Registry.Close: reject further Acquire and free all slots.
func (r *registryAdapterShim) close() int {
	if !r.closed.CompareAndSwap(false, true) {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.entries {
		if e.active {
			e.active = false
			n++
		}
	}
	return n
}

type notFoundError struct{ key string }

func (e notFoundError) Error() string { return "no stream registered for key " + e.key }

func errNotFound(key string) error { return notFoundError{key: key} }
