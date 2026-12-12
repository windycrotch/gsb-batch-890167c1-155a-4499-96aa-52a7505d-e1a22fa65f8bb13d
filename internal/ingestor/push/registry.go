package push

import (
	"errors"

	"github.com/datvietvac-techhub/open-streamer/internal/buffer"
	"github.com/datvietvac-techhub/open-streamer/internal/domain"
)

// ErrStreamAlreadyActive is returned by Registry.Acquire when another pusher
// is already connected to the requested stream slot.
var ErrStreamAlreadyActive = errors.New("ingestor: stream already has an active pusher")

// ErrRegistryClosed is returned by Registry.Acquire after the registry has
// been closed (service shutdown): the push slot layer no longer accepts new
// encoder connections even though the TCP listener may still be draining.
var ErrRegistryClosed = errors.New("ingestor: push registry closed, no new push connections accepted")

// Registry maps a stream key (the stream code) to the stream's buffer hub slot.
// Push servers (RTMP, SRT) use this to route incoming encoder connections.
//
// A stream is eligible to receive a push connection only if it has been
// registered via ingestor.Service.Start with a publish:// input URL.
// Only one active pusher per stream is allowed at a time; subsequent
// connection attempts are rejected until the current pusher disconnects.
//
// The lease token returned by Acquire makes slot ownership explicit: the
// connection that acquired the slot must hand the same token to Release when
// it ends, so a stale teardown callback can never free a slot already owned
// by a newer connection (which would allow two writers on one stream).
type Registry interface {
	// Lookup checks whether key is registered and returns its targets.
	// It does NOT change the active-pusher state; use it for pre-flight
	// checks (e.g. SRT HandleConnect) where you can't yet commit.
	Lookup(key string) (bufferWriteID domain.StreamCode, streamID domain.StreamCode, buf *buffer.Service, err error)

	// Acquire atomically checks that key is registered and that no other
	// pusher is currently active, then marks the slot as occupied. The
	// returned lease must be passed to Release when this connection ends.
	// Returns ErrStreamAlreadyActive if another pusher holds the slot and
	// ErrRegistryClosed after the registry (service) has been shut down.
	Acquire(key string) (bufferWriteID domain.StreamCode, streamID domain.StreamCode, buf *buffer.Service, lease uint64, err error)

	// Release clears the active-pusher mark so the next encoder can Acquire,
	// but only when lease matches the current owner — stale/duplicate
	// releases are no-ops. Returns true when the slot was actually freed.
	Release(key string, lease uint64) bool
}
