package push

// rtmp_server.go — RTMP push-ingest server using lal/pkg/rtmp.
//
// Architecture (Path B — no loopback): each encoder pushes to this server
// in publish mode. The server's lal session decodes RTMP chunks into
// `base.RtmpMsg` values, which we convert in place to domain.AVPacket via
// pull.RTMPMsgConverter and write directly into the Buffer Hub.
//
//   Encoder ──RTMP push──► lal.Server (in this file)
//                              │ OnReadRtmpAvMsg(RtmpMsg)
//                              ▼
//                         RTMPMsgConverter (shared with pull reader)
//                              │
//                              ▼
//                         buffer.Service.Write(bufID, Packet{AV: ...})
//
// External RTMP play clients (common play clients) connect to the
// same TCP port; lal raises OnNewRtmpSubSession which delegates to the
// publisher-side PlayFunc — see internal/publisher/serve_rtmp.go for the
// reader-side that streams from the buffer hub into the lal session.
//
// Lifecycle:
//
//   - NewRTMPServer(addr, registry, buf): construct, no I/O yet.
//   - SetPlayFunc(fn): optional, register external play handler.
//   - Run(ctx): bind listener, accept connections until ctx is cancelled.
//
// Each ServerSession runs on its own goroutine inside lal; our callbacks
// (OnReadRtmpAvMsg for pubs, the PlayFunc loop for subs) execute on those
// goroutines and must be cheap. Heavy work (codec config parsing,
// buffer-hub fan-out) happens inside RTMPMsgConverter / buffer.Service
// which are designed for concurrent callers.

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/q191201771/lal/pkg/base"
	"github.com/q191201771/lal/pkg/rtmp"

	"github.com/datvietvac-techhub/open-streamer/internal/buffer"
	"github.com/datvietvac-techhub/open-streamer/internal/domain"
	"github.com/datvietvac-techhub/open-streamer/internal/ingestor/pull"
	"github.com/datvietvac-techhub/open-streamer/internal/timeline"
)

// rtmpRouteKey reconstructs the routing key from an RTMP session's app +
// stream name. RTMP carries the path as two pieces — `app` is set during
// the `connect` AMF command (everything between host and the last `/` the
// client treats as the app), `streamName` is set during `publish` / `play`
// (the last URL segment). Combining them with a `/` yields the full URL
// path, from which we always strip a leading `live/` so 1-segment stream
// codes map to `rtmp://host/live/<code>` while multi-segment codes map to
// `rtmp://host/<seg1>/<seg2>/...` directly (no `live/` prefix). A
// single-segment URL that did not come with the `live/` prefix returns ""
// — bare codes are rejected so encoders cannot accidentally hit a 1-segment
// stream from `rtmp://host/<code>`.
func rtmpRouteKey(app, streamName string) string {
	app = strings.TrimSpace(app)
	streamName = strings.TrimSpace(streamName)
	var combined string
	switch {
	case app == "" && streamName == "":
		return ""
	case app == "":
		combined = streamName
	case streamName == "":
		combined = app
	default:
		combined = app + "/" + streamName
	}
	hadLivePrefix := strings.HasPrefix(combined, "live/")
	combined = strings.TrimPrefix(combined, "live/")
	if combined == "" {
		return ""
	}
	if !hadLivePrefix && !strings.Contains(combined, "/") {
		return ""
	}
	return combined
}

// PlayFunc is invoked when an external play client connects to the RTMP
// server. Implementations should subscribe to the Buffer Hub for `key`
// and feed the lal session frames until ctx is cancelled or the session
// disconnects.
//
// Returning a non-nil error causes the session to be torn down with a
// "stream not found" status code.
type PlayFunc func(ctx context.Context, key string, info PlayInfo, session *rtmp.ServerSession) error

// PlayInfo describes the remote peer of an external RTMP play client.
type PlayInfo struct {
	// RemoteAddr is the peer's "ip:port" string from the underlying TCP
	// connection. Useful for the play-sessions tracker / abuse mitigation.
	RemoteAddr string

	// RawQuery is the query string of the play URL (the part after '?' in the
	// app or stream name), already stripped of the leading '?'. The push server
	// stays media-auth-agnostic and only forwards it; the publisher's RTMP play
	// handler extracts the playback token from it (?token=…), mirroring how the
	// SRT/RTSP play paths carry the token. Empty when the client sent no query.
	RawQuery string
}

// StreamCallbacks receives per-publish-session events for a single stream.
// The ingestor.Service registers these via SetStreamCallbacks at the same
// time it registers the routing slot — closures capture the input priority
// (and any other manager-side context) so the push server stays agnostic
// of those concerns. Without these the Stream Manager never sees that an
// encoder is connected and the stream stays "Exhausted" forever (Path B
// has no loopback pull worker to surface packets).
//
// Any field may be nil. Callbacks fire on lal's read goroutine and must
// be cheap; defer heavy work.
type StreamCallbacks struct {
	// OnConnect fires once when the encoder finishes the publish handshake.
	OnConnect func()
	// OnPacket fires for every RTMP AV message — drives the manager's
	// Active-status / clear-Exhausted logic.
	OnPacket func()
	// OnPacketBytes fires for every RTMP AV message with the payload byte
	// count, for ingest bytes / packets metrics.
	OnPacketBytes func(n int)
	// OnMedia fires for every emitted AVPacket — drives the manager's
	// per-track codec / bitrate / resolution panel.
	OnMedia func(p *domain.AVPacket)
	// OnDisconnect fires when the publish session ends (encoder closed,
	// network error, server shutdown). The manager uses this to mark
	// the input degraded and trigger failover.
	OnDisconnect func(err error)
}

// AutoPublishResolver materialises a runtime stream when the registry has
// no entry for an incoming push path. Implementations look the path up
// against a set of template prefixes; on a match they synthesise the
// stream (no config record needed) and register it with the ingestor so
// the push server's subsequent registry.Acquire succeeds. Returns
// ErrNoMatch (or a similar sentinel — caller compares with errors.Is)
// when no template prefix accepts the path.
//
// The push server treats this interface as optional: nil disables auto-
// publish, in which case any push to an unregistered path is rejected
// with the existing "stream not registered" semantics.
type AutoPublishResolver interface {
	ResolveOrCreate(ctx context.Context, path, secret string) (domain.StreamCode, error)
}

// StreamKeyResolver returns the configured push-ingest secret for a stream
// (its resolved `StreamKey`), or "" when the stream has no key set — in which
// case push is unauthenticated for that stream. Used by OnNewRtmpPubSession to
// gate a direct push before claiming the registry slot (S-8). nil resolver =
// push auth disabled (legacy behaviour).
type StreamKeyResolver func(domain.StreamCode) string

// pushKeyQueryParam is the publish-URL query key an encoder uses to carry the
// stream secret: rtmp://host/<path>?key=SECRET. lal strips the query from the
// stream name, so it never affects routing (rtmpRouteKey).
const pushKeyQueryParam = "key"

// errUnauthorizedPush rejects a publish whose supplied ?key= does not match the
// stream's configured StreamKey.
var errUnauthorizedPush = errors.New("rtmp server: unauthorized (missing or wrong stream key)")

// RTMPServer accepts RTMP push connections from encoders, validates them
// against the push Registry, and writes decoded AVPackets into the Buffer
// Hub. External RTMP play clients are served via the optional PlayFunc.
type RTMPServer struct {
	addr          string
	registry      Registry
	normaliserCfg timeline.Config

	mu          sync.Mutex
	pubs        map[*rtmp.ServerSession]*pubState
	subs        map[*rtmp.ServerSession]*subState
	playFunc    PlayFunc
	resolver    AutoPublishResolver
	streamKeyFn StreamKeyResolver

	// shuttingDown flips on graceful shutdown. While true, every new publish
	// handshake is rejected at OnNewRtmpPubSession even if lal still accepts
	// the TCP connection — the slot layer must stop admitting encoders the
	// moment service shutdown begins. Reads/writes of existing pubs are
	// unaffected while they drain.
	shuttingDown bool
	// pubsDrained closes once every accepted publish session has run its
	// OnDelRtmpPubSession teardown (registry Release included). Shutdown
	// waits on it with a bounded deadline so the 5 s stop budget holds even
	// if a peer hangs.
	pubsDrained chan struct{}

	// streamCallbacks: streamID → per-stream callback set. Populated by
	// the ingestor.Service at startPushRegistration time so the closures
	// can capture priority / metric labels without the push server having
	// to know those concepts.
	cbMu            sync.Mutex
	streamCallbacks map[domain.StreamCode]StreamCallbacks

	// streamNormalisers holds ONE timeline.Normaliser per logical stream,
	// reused across every successive publisher connection. The Normaliser's
	// wallclock origin therefore survives a reconnect: OnSession resets the
	// per-track anchors but keeps output time on the same monotonic axis, so
	// viewers never see the timeline jump backwards to zero after an encoder
	// restart / input switch. A per-connection Normaliser (the previous
	// behaviour) re-seeded wallOrigin at each publish and produced exactly
	// that backward jump. Entries are removed in ClearStreamCallbacks when
	// the stream is torn down.
	normalisersMu sync.Mutex
	normalisers   map[domain.StreamCode]*timeline.Normaliser

	server *rtmp.Server
}

// pubState is the per-publish-session bookkeeping: codec converter + buffer
// hub target + the stream-scoped timeline Normaliser. A new pubState is built
// on every fresh publisher connection (see OnNewRtmpPubSession), but the
// Normaliser itself is reused from RTMPServer.normalisers so its wallclock
// anchor survives reconnects — OnSession is called per connection to reset
// only the per-track state and align it with the buffer hub's SetSession.
type pubState struct {
	key           string
	bufferWriteID domain.StreamCode
	streamID      domain.StreamCode
	buf           *buffer.Service

	// lease is the Registry ownership token returned by Acquire. It is
	// handed back verbatim on teardown so a stale disconnect callback can
	// never evict a newer connection that re-acquired the same slot.
	lease uint64

	// disconnectFired ensures OnDisconnect is delivered exactly once for a
	// tracked session even when a shutdown force-release races lal's own
	// OnDelRtmpPubSession. Guarded by RTMPServer.mu.
	disconnectFired bool

	cb StreamCallbacks

	converter  *pull.RTMPMsgConverter
	normaliser *timeline.Normaliser
}

// subState is the per-play-session bookkeeping: cancel func to stop the
// PlayFunc goroutine when the session ends.
type subState struct {
	cancel context.CancelFunc
}

// NewRTMPServer creates an RTMPServer. `addr` is the TCP bind address
// (e.g. ":1935"). `registry` resolves push keys to buffer hub targets.
// `normaliserCfg` controls AV-path PTS anchoring; pass the zero value
// (Enabled=false) to leave incoming PTS untouched.
func NewRTMPServer(addr string, registry Registry, normaliserCfg timeline.Config) (*RTMPServer, error) {
	s := &RTMPServer{
		addr:          addr,
		registry:      registry,
		normaliserCfg: normaliserCfg,
		pubs:          make(map[*rtmp.ServerSession]*pubState),
		subs:          make(map[*rtmp.ServerSession]*subState),
		pubsDrained:   make(chan struct{}),
		normalisers:   make(map[domain.StreamCode]*timeline.Normaliser),
	}
	// No pubs yet — the drain channel starts "satisfied" and reopens only
	// while at least one publish session is alive.
	close(s.pubsDrained)
	return s, nil
}

// SetPlayFunc registers a handler for external RTMP play clients.
// Safe to call concurrently with Run.
func (s *RTMPServer) SetPlayFunc(fn PlayFunc) {
	s.mu.Lock()
	s.playFunc = fn
	s.mu.Unlock()
}

// SetAutoPublishResolver installs the fallback resolver consulted when a
// pusher targets a key that is not in the registry. Passing nil disables
// auto-publish (the server reverts to rejecting unregistered pushes).
// Safe to call concurrently with Run.
func (s *RTMPServer) SetAutoPublishResolver(r AutoPublishResolver) {
	s.mu.Lock()
	s.resolver = r
	s.mu.Unlock()
}

// SetStreamKeyResolver installs the push-auth resolver (S-8). Passing nil
// disables push key enforcement. Safe to call concurrently with Run.
func (s *RTMPServer) SetStreamKeyResolver(fn StreamKeyResolver) {
	s.mu.Lock()
	s.streamKeyFn = fn
	s.mu.Unlock()
}

// pushKeyOK reports whether secret authorises a push to streamID. A nil
// resolver (auth disabled) or an empty configured key (stream opted out) both
// allow; otherwise the supplied secret must match in constant time.
func (s *RTMPServer) pushKeyOK(streamID domain.StreamCode, secret string) bool {
	s.mu.Lock()
	fn := s.streamKeyFn
	s.mu.Unlock()
	if fn == nil {
		return true
	}
	want := fn(streamID)
	if want == "" {
		return true
	}
	return subtle.ConstantTimeCompare([]byte(secret), []byte(want)) == 1
}

// pushSecretFromQuery extracts the push secret an encoder supplies as the
// `key` query parameter on the publish URL (rtmp://host/<path>?key=SECRET).
func pushSecretFromQuery(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	v, err := url.ParseQuery(rawQuery)
	if err != nil {
		return ""
	}
	return v.Get(pushKeyQueryParam)
}

// acquireOrAutoPublish tries to claim the registry slot for key. On miss,
// the auto-publish resolver (when wired) is consulted: it walks template
// prefixes, materialises a runtime stream if one matches, and registers
// the slot synchronously. The acquire is then retried. Any non-nil error
// surfaces as a publish-rejection at the caller.
func (s *RTMPServer) acquireOrAutoPublish(
	key, secret, remoteAddr string,
) (domain.StreamCode, domain.StreamCode, *buffer.Service, uint64, error) {
	// Registered slot → direct push. Enforce the stream's configured StreamKey
	// (S-8) BEFORE claiming the slot, so a bad key never mutates slot state:
	// a stream with a non-empty key requires a matching ?key= on the publish
	// URL; an empty key means the stream opted out of push auth.
	if _, streamID, _, lerr := s.registry.Lookup(key); lerr == nil {
		if !s.pushKeyOK(streamID, secret) {
			return "", "", nil, 0, errUnauthorizedPush
		}
		return s.registry.Acquire(key)
	}

	// Not registered → auto-publish. The resolver enforces the matching
	// template's StreamKey against secret before materialising the stream.
	s.mu.Lock()
	resolver := s.resolver
	s.mu.Unlock()
	if resolver == nil {
		return "", "", nil, 0, fmt.Errorf("ingestor: no stream registered for key %q", key)
	}
	// Use a fresh background context — the resolver may outlive the
	// callback (it spawns goroutines for the runtime stream). lal's
	// OnNewRtmpPubSession blocks until we return, so the timeout is
	// effectively the publish handshake's own deadline; nothing extra
	// to enforce here.
	code, rerr := resolver.ResolveOrCreate(context.Background(), key, secret)
	if rerr != nil {
		slog.Debug("rtmp server: auto-publish resolver declined",
			"key", key, "remote", remoteAddr, "err", rerr)
		return "", "", nil, 0, rerr
	}
	return s.registry.Acquire(string(code))
}

// SetStreamCallbacks installs the per-session callback set for streamID.
// The ingestor.Service calls this once it has registered the routing
// slot (see startPushRegistration). Without callbacks the Stream Manager
// never sees that an encoder connected and the stream stays Exhausted.
//
// Pass an empty StreamCallbacks{} to detach (or call ClearStreamCallbacks).
// Replaces any previous callbacks for the same stream.
func (s *RTMPServer) SetStreamCallbacks(streamID domain.StreamCode, cb StreamCallbacks) {
	s.cbMu.Lock()
	if s.streamCallbacks == nil {
		s.streamCallbacks = make(map[domain.StreamCode]StreamCallbacks)
	}
	s.streamCallbacks[streamID] = cb
	s.cbMu.Unlock()
}

// ClearStreamCallbacks removes the callbacks for streamID. Safe to call
// for an unregistered stream; subsequent push sessions for streamID will
// simply have no observer hooks (the buffer-write path is unaffected).
// The stream's timeline Normaliser is also dropped: its lifecycle follows
// the stream registration, not an individual connection, so a re-created
// stream starts from a clean wallclock origin.
func (s *RTMPServer) ClearStreamCallbacks(streamID domain.StreamCode) {
	s.cbMu.Lock()
	delete(s.streamCallbacks, streamID)
	s.cbMu.Unlock()
	s.normalisersMu.Lock()
	delete(s.normalisers, streamID)
	s.normalisersMu.Unlock()
}

// normaliserFor returns the stream-scoped timeline Normaliser, creating it
// on first use. The same instance is handed to every successive publisher
// connection for streamID so its wallclock anchor (and hence output
// monotonicity) survives reconnects; each connection's OnSession still
// resets the per-track state for its fresh codec/PTS origin.
func (s *RTMPServer) normaliserFor(streamID domain.StreamCode) *timeline.Normaliser {
	s.normalisersMu.Lock()
	defer s.normalisersMu.Unlock()
	n, ok := s.normalisers[streamID]
	if !ok {
		n = timeline.New(s.normaliserCfg)
		s.normalisers[streamID] = n
	}
	return n
}

// callbacksFor returns the registered callbacks for streamID, or a zero
// value if none were installed. Zero StreamCallbacks fields are safe to
// invoke (each pubState method nil-checks before calling).
func (s *RTMPServer) callbacksFor(streamID domain.StreamCode) StreamCallbacks {
	s.cbMu.Lock()
	defer s.cbMu.Unlock()
	return s.streamCallbacks[streamID]
}

// Run binds the TCP listener and accepts RTMP connections until ctx is
// cancelled. lal's RunLoop blocks until the listener closes; we close
// the listener via Dispose() when ctx fires so RunLoop returns nil.
//
// On shutdown we first flip the rejecting gate (so no further publish can
// claim a slot), then close the lal listener, then wait for in-flight publish
// sessions' OnDelRtmpPubSession to Release their slots. The wait is bounded by
// shutdownDrainTimeout so a wedged/idle peer can't blow the service's 5 s stop
// budget; any session still tracked afterwards is force-released using the
// leases the server itself holds, and the registry's own Close() in
// ingestor.Service.Run is the final backstop that frees anything left and
// rejects all subsequent Acquire calls.
func (s *RTMPServer) Run(ctx context.Context) error {
	srv := rtmp.NewServer(s.addr, s)
	s.mu.Lock()
	s.server = srv
	s.mu.Unlock()

	if err := srv.Listen(); err != nil {
		return fmt.Errorf("rtmp server: listen %q: %w", s.addr, err)
	}
	slog.Info("rtmp server: listening", "addr", s.addr)

	// Watchdog: close the listener on context cancellation so RunLoop
	// unblocks. Spawned before RunLoop so it's already armed when accepts
	// start coming in.
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			s.beginShutdown()
			srv.Dispose()
		case <-done:
		}
	}()

	err := srv.RunLoop()
	close(done)
	s.beginShutdown()
	// Drain in-flight publish teardowns with a bounded wait. Run returning
	// normally means the listener is gone; lal still delivers OnDel for
	// accepted sessions, and each should Release before the drain window
	// closes. Peers that never complete teardown (idle keep-alive sessions
	// whose OnDel lal delivers asynchronously or not at all on Dispose) are
	// then force-released below so slot occupancy never depends on the outer
	// registry backstop alone — the server owns the leases and can free them.
	drained := s.WaitUntilPublishersDrained(shutdownDrainTimeout)
	if !drained {
		s.forceReleaseAllPublishers()
	}
	if ctx.Err() != nil {
		//nolint:nilerr // listener was closed by our watchdog on ctx.Done — shutdown, not failure.
		return nil
	}
	if err != nil {
		return fmt.Errorf("rtmp server: run loop: %w", err)
	}
	return nil
}

// forceReleaseAllPublishers deterministically releases the registry slot of
// every publish session still tracked after the bounded shutdown drain. The
// server holds each session's lease, so this frees the slot even when lal has
// not (yet) delivered OnDelRtmpPubSession. A later OnDel for the same session
// becomes a harmless no-op because its lease is no longer the slot owner.
// Also fires each session's OnDisconnect so the manager observes the loss and
// can run its normal failover/teardown bookkeeping.
func (s *RTMPServer) forceReleaseAllPublishers() {
	s.mu.Lock()
	remaining := make([]*pubState, 0, len(s.pubs))
	for session, state := range s.pubs {
		remaining = append(remaining, state)
		delete(s.pubs, session)
	}
	// Every tracked session is now detached; mark the server fully drained so
	// a concurrent WaitUntilPublishersDrained unblocks immediately.
	if len(remaining) > 0 {
		select {
		case <-s.pubsDrained:
		default:
			close(s.pubsDrained)
		}
	}
	s.mu.Unlock()

	for _, state := range remaining {
		if s.registry.Release(state.key, state.lease) {
			slog.Warn("rtmp server: force-released publisher slot at shutdown",
				"key", state.key, "stream_id", state.streamID)
		}
		s.fireDisconnectOnce(state, errServerShutdown)
	}
}

// fireDisconnectOnce delivers the session's OnDisconnect callback at most once.
// Must be called with state already removed from s.pubs (the caller holds the
// removal responsibility); the per-state latch makes the force-release vs
// OnDel race harmless.
func (s *RTMPServer) fireDisconnectOnce(state *pubState, cause error) {
	s.mu.Lock()
	if state.disconnectFired {
		s.mu.Unlock()
		return
	}
	state.disconnectFired = true
	cb := state.cb
	s.mu.Unlock()
	if cb.OnDisconnect != nil {
		cb.OnDisconnect(cause)
	}
}

// errServerShutdown is handed to OnDisconnect during a force-release so the
// manager can distinguish a server-stop teardown from a peer disconnect.
var errServerShutdown = errors.New("rtmp server: shutdown released publisher connection")

// shutdownDrainTimeout caps how long shutdown waits for accepted publish
// sessions to run their OnDel teardown (registry Release included). Kept well
// under the service-level 5 s stop budget so the subsequent deterministic
// force-release, listener close and registry Close backstop all fit with
// margin even on a slow, contended machine.
const shutdownDrainTimeout = 2 * time.Second

// beginShutdown flips the reject-new-publish gate idempotently. After it
// returns, OnNewRtmpPubSession refuses every connection regardless of slot
// state — no new slot can be occupied during/after teardown.
func (s *RTMPServer) beginShutdown() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shuttingDown {
		return
	}
	s.shuttingDown = true
	slog.Info("rtmp server: shutdown gate engaged — rejecting new publishers")
}

// isShuttingDown reports whether the reject gate is engaged.
func (s *RTMPServer) isShuttingDown() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shuttingDown
}

// WaitUntilPublishersDrained blocks until every accepted publish session has
// torn down (its registry slot Released) or timeout elapses. Returns true on
// a clean drain, false on timeout. The registry Close() backstop covers the
// timeout case so no slot can survive service stop.
func (s *RTMPServer) WaitUntilPublishersDrained(timeout time.Duration) bool {
	ch := s.drainChan()
	if ch == nil {
		return true
	}
	if timeout <= 0 {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-ch:
		return true
	case <-t.C:
		slog.Warn("rtmp server: publish drain timed out — registry backstop will release remaining slots",
			"timeout", timeout)
		return false
	}
}

// drainChan returns the channel that closes when no publish session is
// active, or nil when the server is already fully drained.
func (s *RTMPServer) drainChan() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pubsDrained
}

// ─── lal IServerObserver ────────────────────────────────────────────────

// OnRtmpConnect is invoked once per accepted TCP connection at the end of
// the RTMP `connect` command. We log the remote app/tcUrl combo for ops
// and don't reject anything here — rejections happen at OnNewRtmpPubSession
// / OnNewRtmpSubSession when we know whether the key is registered.
func (s *RTMPServer) OnRtmpConnect(session *rtmp.ServerSession, _ rtmp.ObjectPairArray) {
	slog.Debug("rtmp server: client connected",
		"remote", session.GetStat().RemoteAddr,
		"app", session.AppName(),
	)
}

// OnNewRtmpPubSession is invoked when an encoder issues a `publish`
// command. We acquire the registry slot for the stream key and wire the
// session's AV-message observer to feed our converter.
//
// Returning an error rejects the session — lal sends a NetStream.Publish.BadName
// status code and tears down the connection.
func (s *RTMPServer) OnNewRtmpPubSession(session *rtmp.ServerSession) error {
	// Reject the moment shutdown begins: a publish accepted here could race
	// the registry's Close() backstop and either fail mid-handshake or occupy
	// a slot the stop sequence is about to assert free.
	if s.isShuttingDown() {
		slog.Warn("rtmp server: rejected publisher during shutdown",
			"remote", session.GetStat().RemoteAddr)
		return ErrServerShuttingDown
	}
	key := rtmpRouteKey(session.AppName(), session.StreamName())
	if key == "" {
		slog.Warn("rtmp server: rejected publisher (invalid stream path)",
			"app", session.AppName(),
			"stream_name", session.StreamName(),
			"remote", session.GetStat().RemoteAddr,
		)
		return errors.New("rtmp server: invalid stream path")
	}
	secret := pushSecretFromQuery(session.RawQuery())
	bufWriteID, streamID, buf, lease, err := s.acquireOrAutoPublish(key, secret, session.GetStat().RemoteAddr)
	if err != nil {
		slog.Warn("rtmp server: rejected publisher",
			"key", key,
			"remote", session.GetStat().RemoteAddr,
			"err", err,
		)
		return err
	}

	cb := s.callbacksFor(streamID)
	// Reuse the stream-scoped Normaliser so the wallclock anchor survives
	// this reconnect (continuous output timeline); OnSession below resets
	// only the per-track anchor state for the connection's fresh PTS origin.
	normaliser := s.normaliserFor(streamID)
	state := &pubState{
		key:           key,
		bufferWriteID: bufWriteID,
		streamID:      streamID,
		buf:           buf,
		lease:         lease,
		cb:            cb,
		converter:     pull.NewRTMPMsgConverter(),
		normaliser:    normaliser,
	}
	// Mint a new StreamSession on the target buffer AND reset the
	// Normaliser's per-track anchor state in lockstep. A pusher
	// connecting is functionally equivalent to a pull reader's Reconnect
	// — fresh PTS origin, fresh codec config — so we use that reason
	// regardless of whether this is the very first publisher.
	sess := buf.SetSession(bufWriteID, domain.SessionStartReconnect, nil, nil)
	state.normaliser.OnSession(sess)
	session.SetPubSessionObserver(state)

	s.mu.Lock()
	s.pubs[session] = state
	// First live publish after a fully drained server: reopen the drain
	// signal so WaitUntilPublishersDrained blocks until this session ends.
	if len(s.pubs) == 1 {
		s.pubsDrained = make(chan struct{})
	}
	s.mu.Unlock()

	if cb.OnConnect != nil {
		cb.OnConnect()
	}

	slog.Info("rtmp server: publisher accepted",
		"key", key, "stream_id", streamID,
		"remote", session.GetStat().RemoteAddr,
	)
	return nil
}

// OnDelRtmpPubSession is invoked when a publish session ends (encoder
// disconnect, network error, server shutdown). Releases the registry slot —
// gated on the session's lease so a teardown arriving after the slot has
// already been re-acquired by a newer connection cannot evict that owner —
// and tells the manager the input has gone away so it can fail over.
func (s *RTMPServer) OnDelRtmpPubSession(session *rtmp.ServerSession) {
	s.mu.Lock()
	state, ok := s.pubs[session]
	if !ok {
		// Unknown session (e.g. rejected before being tracked). Nothing to
		// release and no drain transition to make.
		s.mu.Unlock()
		return
	}
	delete(s.pubs, session)
	if len(s.pubs) == 0 {
		// Last live publish ended: signal drain. Guard against double-close
		// in case lal delivers a duplicate teardown for this session.
		select {
		case <-s.pubsDrained:
		default:
			close(s.pubsDrained)
		}
	}
	s.mu.Unlock()

	if s.registry.Release(state.key, state.lease) {
		slog.Info("rtmp server: publisher disconnected, slot released",
			"key", state.key, "stream_id", state.streamID,
		)
	} else {
		// Stale teardown: the slot was already freed (e.g. registry Close or
		// a shutdown force-release) or now belongs to a newer connection with
		// a different lease.
		slog.Debug("rtmp server: publisher disconnect release skipped (lease not owner)",
			"key", state.key, "stream_id", state.streamID,
		)
	}
	s.fireDisconnectOnce(state, errPusherDisconnected)
}

// ErrServerShuttingDown rejects a publish handshake that arrives after the
// server's shutdown gate has engaged. lal maps the returned error into a
// NetStream.Publish.BadName-style failure and tears the connection down.
var ErrServerShuttingDown = errors.New("rtmp server: shutting down, no new push connections accepted")

// errPusherDisconnected is the sentinel handed to OnDisconnect. The manager
// only uses it for logging / event payload — the failover decision is
// driven by the input priority going degraded.
var errPusherDisconnected = errors.New("rtmp pusher disconnected")

// OnNewRtmpSubSession is invoked when a play client connects. We delegate
// to the registered PlayFunc (publisher side). If no PlayFunc is wired,
// reject — playback isn't available without the publisher being present.
func (s *RTMPServer) OnNewRtmpSubSession(session *rtmp.ServerSession) error {
	s.mu.Lock()
	fn := s.playFunc
	s.mu.Unlock()
	key := rtmpRouteKey(session.AppName(), session.StreamName())
	if key == "" {
		slog.Warn("rtmp server: play rejected (invalid stream path)",
			"app", session.AppName(),
			"stream_name", session.StreamName(),
			"remote", session.GetStat().RemoteAddr,
		)
		return errors.New("rtmp server: invalid stream path")
	}
	if fn == nil {
		slog.Warn("rtmp server: play rejected (no PlayFunc registered)",
			"key", key,
		)
		return errors.New("rtmp server: play handler not configured")
	}

	info := PlayInfo{
		RemoteAddr: session.GetStat().RemoteAddr,
		RawQuery:   session.RawQuery(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.subs[session] = &subState{cancel: cancel}
	s.mu.Unlock()

	// Run the play handler on its own goroutine — lal will block this
	// callback until we return, so we can't drive the read loop from
	// here. The handler is responsible for stopping when ctx fires.
	go func() {
		err := fn(ctx, key, info, session)
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Debug("rtmp server: play session ended",
				"key", key, "err", err)
		}
		_ = session.Dispose()
	}()

	slog.Info("rtmp server: play client accepted",
		"key", key, "remote", info.RemoteAddr,
	)
	return nil
}

// OnDelRtmpSubSession is invoked when a play session ends. Cancels the
// PlayFunc goroutine so it stops reading from the buffer hub.
func (s *RTMPServer) OnDelRtmpSubSession(session *rtmp.ServerSession) {
	s.mu.Lock()
	state, ok := s.subs[session]
	delete(s.subs, session)
	s.mu.Unlock()
	if ok {
		state.cancel()
	}
}

// ─── lal IPubSessionObserver (implemented by *pubState) ────────────────

// OnReadRtmpAvMsg is invoked by lal for every audio/video RtmpMsg the
// publisher sends. Convert to AVPackets, write to the buffer hub, and
// fire ingest observers so the Stream Manager sees liveness and codec
// metadata for this push input (without these the manager treats the
// stream as Exhausted forever — there is no loopback worker to surface
// packets in Path B).
//
// The session-boundary cue (first packet after a fresh publish session)
// is conveyed via the buffer hub's SessionStart=true marker on the next
// Write — already latched by SetSession in OnNewRtmpPubSession. No
// per-packet Discontinuity flag is set here; consumers read the session
// boundary explicitly.
func (p *pubState) OnReadRtmpAvMsg(msg base.RtmpMsg) {
	if p.cb.OnPacket != nil {
		p.cb.OnPacket()
	}
	if p.cb.OnPacketBytes != nil {
		p.cb.OnPacketBytes(len(msg.Payload))
	}
	for _, av := range p.converter.Convert(msg) {
		cl := av.Clone()
		// Anchor PTS/DTS via the Normaliser. Push-mode encoders are
		// normally already wallclock-aligned, so the drift cap rarely
		// fires — but skip the buffer write when the Normaliser drops a
		// packet (sustained input ahead of wallclock past MaxAheadMs) or
		// holds it during joint-seed hold. Joint-seed completion emits
		// the buffered packets alongside the current one — iterate so
		// each lands in the buffer hub with its stamped PTS/DTS.
		for _, q := range p.normaliser.Apply(cl, time.Now()) {
			if err := p.buf.Write(p.bufferWriteID, buffer.Packet{AV: q}); err != nil {
				slog.Debug("rtmp server: buffer write failed",
					"key", p.key, "err", err)
			}
			if p.cb.OnMedia != nil {
				p.cb.OnMedia(q)
			}
		}
	}
}
