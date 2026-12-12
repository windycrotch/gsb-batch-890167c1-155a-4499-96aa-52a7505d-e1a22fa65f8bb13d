// Package lifecycle implements a convergent channel lifecycle manager for a
// live streaming service.
//
// Invariants enforced by this package:
//
//  1. At any moment a channel has at most one active session. A second
//     concurrent Start receives ErrChannelConflict and never disturbs the
//     first session.
//  2. Starting a session performs authentication, business-service
//     registration and orchestrator announcement atomically: any failure
//     rolls every completed step back and leaves the channel in the
//     "not started" state, with no half-built session reusable by a later
//     request.
//  3. Stream interruption, consecutive heartbeat failures and external stop
//     requests all converge on a single teardown path. Once teardown
//     completes, Get reports ErrChannelNotFound and no heartbeat or metadata
//     report is ever emitted again.
//  4. Repeated stop requests are idempotent and succeed.
//  5. Shutdown reaps every active channel within the configured deadline and
//     every heartbeat goroutine exits before Shutdown returns, so there are
//     no leaked goroutines.
package lifecycle

import (
	"context"
	"errors"
	"time"
)

// ChannelID identifies a broadcast channel.
type ChannelID uint32

// StreamID identifies a stream registration on the business service.
type StreamID uint32

// StreamKey is the secret presented by the broadcaster.
type StreamKey []byte

// StreamMetadata is the payload reported to the business service on each
// heartbeat tick.
type StreamMetadata struct {
	IngestServer      string
	StreamTimeSeconds int
}

// Sentinel errors. Callers should test with errors.Is rather than string
// matching.
var (
	// ErrChannelConflict is returned by Start when the channel already has
	// an active session.
	ErrChannelConflict = errors.New("lifecycle: channel already has an active session")

	// ErrChannelNotFound is returned by Get / Stop when the channel has no
	// active session (either it never started or it was fully reaped).
	ErrChannelNotFound = errors.New("lifecycle: channel session does not exist")

	// ErrAuthentication is returned when the stream key cannot be verified.
	ErrAuthentication = errors.New("lifecycle: authentication failed")

	// ErrShuttingDown is returned by Start after the manager has begun
	// shutting down.
	ErrShuttingDown = errors.New("lifecycle: manager is shutting down")
)

// Authenticator verifies a broadcaster's credentials before a session is
// registered. Implementations must be safe for concurrent use.
type Authenticator interface {
	Authenticate(ctx context.Context, channel ChannelID, key StreamKey) error
}

// BusinessService is the backend of record (the "service" in waveguide
// terminology): it owns stream registrations and metadata.
type BusinessService interface {
	// RegisterStream creates a stream registration for the channel and
	// returns its server-assigned stream ID.
	RegisterStream(ctx context.Context, channel ChannelID) (StreamID, error)
	// EndStream marks a previously registered stream as ended.
	EndStream(ctx context.Context, stream StreamID) error
	// ReportMetadata pushes a heartbeat metadata snapshot.
	ReportMetadata(ctx context.Context, stream StreamID, metadata StreamMetadata) error
}

// Orchestrator is the external scheduling system that needs to know where a
// channel is live and receive periodic heartbeats.
type Orchestrator interface {
	// Announce tells the orchestrator the channel went live.
	Announce(ctx context.Context, channel ChannelID, stream StreamID) error
	// Retract tells the orchestrator the channel is gone.
	Retract(ctx context.Context, channel ChannelID, stream StreamID) error
	// Heartbeat is a liveness ping emitted while a session is active.
	Heartbeat(ctx context.Context, channel ChannelID) error
}

// Config tunes a Manager. The zero value is valid; every field is replaced by
// a default when it is not positive / empty.
type Config struct {
	// HeartbeatInterval is the period between heartbeat rounds.
	// Default: 5s.
	HeartbeatInterval time.Duration
	// HeartbeatFailureLimit is the number of consecutive heartbeat rounds
	// with at least one failed report after which the session reaps itself.
	// Default: 3.
	HeartbeatFailureLimit int
	// ShutdownTimeout bounds Shutdown and the internal teardown of a single
	// session. Default: 5s.
	ShutdownTimeout time.Duration
	// IngestServer identifies this ingest node in reported metadata.
	IngestServer string
	// Now is the clock used for stream-time accounting. Defaults to
	// time.Now, override in tests to inject a fake clock.
	Now func() time.Time
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.HeartbeatInterval <= 0 {
		out.HeartbeatInterval = 5 * time.Second
	}
	if out.HeartbeatFailureLimit <= 0 {
		out.HeartbeatFailureLimit = 3
	}
	if out.ShutdownTimeout <= 0 {
		out.ShutdownTimeout = 5 * time.Second
	}
	if out.Now == nil {
		out.Now = time.Now
	}
	return out
}
