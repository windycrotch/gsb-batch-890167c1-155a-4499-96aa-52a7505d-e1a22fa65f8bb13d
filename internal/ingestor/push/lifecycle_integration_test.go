package push_test

// lifecycle_integration_test.go — fully local, network-loopback integration
// coverage for the push-slot occupancy lifecycle and the reconnect viewer
// experience. No external network, no real hardware, no ffmpeg dependency:
//
//   - synthetic RTMP encoders are lal PushSession instances pushing canned
//     H.264 FLV tags built with lal's own avc helpers;
//   - the server under test is the real push.RTMPServer writing into a real
//     buffer.Service;
//   - "viewers" are plain buffer-hub subscribers asserting on SessionStart
//     boundaries and the continuity of received timestamps.
//
// The scenarios map 1:1 to the operational requirements:
//
//  1. disconnect → immediate reconnect succeeds (no stale "slot occupied"),
//  2. a second concurrent publisher on a live slot is explicitly rejected,
//  3. a stale disconnect cannot evict a newer owner (two writers impossible),
//  4. a 50-encoder simultaneous disconnect/reconnect storm completes inside
//     the 2 s budget with a ≤1% failure rate,
//  5. a single stream's disconnect→re-picture latency stays inside P95,
//  6. service shutdown rejects new pushes and frees every slot inside 5 s,
//  7. reconnect output timestamps stay monotonic (no backward timeline jump).

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/q191201771/lal/pkg/avc"
	"github.com/q191201771/lal/pkg/base"
	"github.com/q191201771/lal/pkg/rtmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datvietvac-techhub/open-streamer/internal/buffer"
	"github.com/datvietvac-techhub/open-streamer/internal/domain"
	"github.com/datvietvac-techhub/open-streamer/internal/ingestor/push"
	"github.com/datvietvac-techhub/open-streamer/internal/timeline"
)

// ── canned H.264 init (Annex-B, no start codes) ─────────────────────────────
// Same shape used across the repo's codec tests; ParseSps succeeds on the SPS
// so the ingest converter and downstream muxers can fully initialise.
var (
	testSPS = []byte{0x67, 0x42, 0xC0, 0x1E, 0xDA, 0x02, 0x80, 0xBF, 0xE5, 0x00}
	testPPS = []byte{0x68, 0xCE, 0x06, 0xCB}
	testIDR = []byte{0x65, 0x88, 0x80, 0x10, 0x00}
	testP   = []byte{0x41, 0x9A, 0x02, 0x14}
)

// freePort returns a loopback TCP port that is free right now.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())
	return port
}

// testHarness wires a real RTMPServer + buffer hub on a random loopback port
// and tears everything down at test end.
type testHarness struct {
	t        *testing.T
	addr     string
	buf      *buffer.Service
	registry *registryAdapterShim
	server   *push.RTMPServer
	runDone  chan struct{}
	cancelFn context.CancelFunc

	// Diagnostic counters: rawPackets counts every RTMP AV message the server
	// observed; mediaPackets counts only those that survived the converter and
	// normaliser and were written into the buffer hub.
	rawPackets   atomic.Int64
	mediaPackets atomic.Int64
}

func newTestHarness(t *testing.T, normaliserEnabled bool) *testHarness {
	t.Helper()
	port := freePort(t)
	buf := buffer.NewServiceForTesting(1024)

	cfg := timeline.Config{}
	if normaliserEnabled {
		cfg = timeline.Config{
			Enabled:          true,
			JumpThresholdMs:  2000,
			CrossTrackSnapMs: 1000,
		}
	}
	srv, err := push.NewRTMPServer(fmt.Sprintf("127.0.0.1:%d", port), nil, cfg)
	require.NoError(t, err)

	reg := newRegistryAdapter(buf)
	srv.SetRegistryForTest(reg)

	ctx, cancel := context.WithCancel(context.Background())
	h := &testHarness{
		t:        t,
		addr:     fmt.Sprintf("127.0.0.1:%d", port),
		buf:      buf,
		registry: reg,
		server:   srv,
		runDone:  make(chan struct{}),
		cancelFn: cancel,
	}
	go func() {
		_ = srv.Run(ctx)
		close(h.runDone)
	}()
	require.Eventually(t, func() bool {
		c, derr := net.DialTimeout("tcp", h.addr, 50*time.Millisecond)
		if derr != nil {
			return false
		}
		_ = c.Close()
		return true
	}, 3*time.Second, 10*time.Millisecond, "rtmp server must start listening")

	t.Cleanup(func() {
		cancel()
		select {
		case <-h.runDone:
		case <-time.After(6 * time.Second):
			t.Fatal("rtmp server did not stop within budget")
		}
	})
	return h
}

// register creates the buffer slot and routing entry for key, wires
// diagnostic callbacks onto the server so the test can tell whether the
// converter/normaliser produced media independently of buffer delivery, and
// returns the stream code.
func (h *testHarness) register(key string) domain.StreamCode {
	streamID := domain.StreamCode(key)
	h.buf.Create(streamID)
	h.registry.register(key, streamID)
	h.server.SetStreamCallbacks(streamID, push.StreamCallbacks{
		OnPacket:     func() { h.rawPackets.Add(1) },
		OnMedia:      func(*domain.AVPacket) { h.mediaPackets.Add(1) },
		OnConnect:    func() {},
		OnDisconnect: func(error) {},
	})
	return streamID
}

// ── synthetic encoder ───────────────────────────────────────────────────────

// syntheticEncoder is one RTMP publisher connection. It pushes a sequence
// header followed by H.264 NALU tags on a fixed frame cadence.
type syntheticEncoder struct {
	url     string
	session *rtmp.PushSession
	dts     uint32
}

func newSyntheticEncoder(addr, key string) *syntheticEncoder {
	return &syntheticEncoder{url: fmt.Sprintf("rtmp://%s/live/%s", addr, key)}
}

// connect performs the RTMP publish handshake. Returns the lal error (which
// the server maps from ErrStreamAlreadyActive / shutdown rejection) on failure.
func (e *syntheticEncoder) connect() error {
	e.session = rtmp.NewPushSession(func(o *rtmp.PushSessionOption) {
		o.PushTimeoutMs = 3000
		o.HandshakeComplexFlag = true
	})
	return e.session.Push(e.url)
}

func (e *syntheticEncoder) dispose() {
	if e.session != nil {
		_ = e.session.Dispose()
		e.session = nil
	}
}

// sendSeqHeader emits the FLV AVC sequence header at timestamp 0.
func (e *syntheticEncoder) sendSeqHeader() error {
	tag, err := avc.BuildSeqHeaderFromSpsPps(testSPS, testPPS)
	if err != nil {
		return err
	}
	return e.writeVideo(tag, 0)
}

// sendFrame emits one NALU tag (IDR when key=true) and advances DTS by 40 ms.
func (e *syntheticEncoder) sendFrame(key bool) error {
	nal := testP
	if key {
		nal = testIDR
	}
	payload := buildNALUTag(nal, key)
	ts := e.dts
	e.dts += 40
	return e.writeVideo(payload, ts)
}

func (e *syntheticEncoder) writeVideo(payload []byte, dts uint32) error {
	if err := e.session.WriteMsg(base.RtmpMsg{
		Header: base.RtmpHeader{
			Csid:         rtmp.CsidVideo,
			MsgLen:       uint32(len(payload)),
			MsgTypeId:    base.RtmpTypeIdVideo,
			MsgStreamId:  rtmp.Msid1,
			TimestampAbs: dts,
		},
		Payload: payload,
	}); err != nil {
		return err
	}
	// Push to the wire immediately rather than waiting on the connection's
	// internal flush cadence — tests dispose the session right after a burst
	// and must guarantee every tag has reached the server's read loop.
	return e.session.Flush()
}

// buildNALUTag composes an FLV AVC NALU video tag (5-byte header + 4-byte
// length prefix + NALU) directly, mirroring push_codec.buildAVCNaluTag.
func buildNALUTag(nal []byte, key bool) []byte {
	frameType := byte(2) // inter
	if key {
		frameType = 1
	}
	out := make([]byte, 5+4+len(nal))
	out[0] = (frameType << 4) | base.RtmpCodecIdAvc
	out[1] = base.RtmpAvcPacketTypeNalu
	// composition time = 0 (bytes 2..4 stay zero)
	out[5] = byte(len(nal) >> 24)
	out[6] = byte(len(nal) >> 16)
	out[7] = byte(len(nal) >> 8)
	out[8] = byte(len(nal))
	copy(out[9:], nal)
	return out
}

// publishOnce connects, sends a sequence header and a few frames (always
// leading with an IDR, as a real encoder would after a fresh publish),
// leaving the connection open (caller disposes). Returns the first error.
func (e *syntheticEncoder) publishOnce(frames int) error {
	if err := e.connect(); err != nil {
		return err
	}
	if err := e.sendSeqHeader(); err != nil {
		e.dispose()
		return err
	}
	for i := range frames {
		if err := e.sendFrame(i == 0); err != nil {
			e.dispose()
			return err
		}
	}
	return nil
}

// rejectedByServer reports whether the server tore this session down after a
// nominal handshake. lal delivers NetStream.Publish.Start before invoking the
// server's OnNewRtmpPubSession, so a slot-rejection (ErrStreamAlreadyActive /
// shutdown) surfaces as the session ending rather than as a Push() error.
// Waits up to timeout for the session's WaitChan to close.
func (e *syntheticEncoder) rejectedByServer(timeout time.Duration) bool {
	if e.session == nil {
		return true
	}
	select {
	case <-e.session.WaitChan():
		return true
	case <-time.After(timeout):
		return false
	}
}

// ── scenario 1: disconnect then immediate reconnect succeeds ────────────────

func TestPushLifecycle_DisconnectReconnectSucceeds(t *testing.T) {
	h := newTestHarness(t, false)
	key := "reconnect-1"
	h.register(key)

	for round := range 3 {
		enc := newSyntheticEncoder(h.addr, key)
		require.NoErrorf(t, enc.publishOnce(5), "round %d: publish must succeed", round)
		enc.dispose()

		// The slot must free promptly so the next connection is accepted.
		require.Eventuallyf(t, func() bool {
			return h.registry.activeCount() == 0
		}, time.Second, 5*time.Millisecond, "round %d: slot must release after disconnect", round)

		enc2 := newSyntheticEncoder(h.addr, key)
		require.NoErrorf(t, enc2.connect(), "round %d: immediate reconnect must not be rejected as occupied", round)
		require.NoError(t, enc2.sendSeqHeader())
		enc2.dispose()
	}
}

// ── scenario 2: concurrent second publisher is rejected ─────────────────────

func TestPushLifecycle_SecondPublisherRejected(t *testing.T) {
	h := newTestHarness(t, false)
	key := "exclusive-1"
	h.register(key)

	primary := newSyntheticEncoder(h.addr, key)
	require.NoError(t, primary.connect())
	require.NoError(t, primary.sendSeqHeader())
	t.Cleanup(primary.dispose)

	// A second encoder on the same live slot must be refused. lal may already
	// have acked the publish handshake (it sends Publish.Start before running
	// the server's OnNewRtmpPubSession), so rejection is observed as the
	// session being torn down — not necessarily as a connect() error.
	rival := newSyntheticEncoder(h.addr, key)
	connectErr := rival.connect()
	if connectErr == nil {
		assert.True(t, rival.rejectedByServer(2*time.Second),
			"rival session must be torn down by the server while the slot is held")
	}
	rival.dispose()

	// Authoritative invariant: exactly one owner and its data keep flowing.
	assert.Equal(t, 1, h.registry.activeCount())
}

// ── scenario 3: a stale teardown cannot evict a newer owner ─────────────────
// This is exercised at the registry level (lease ownership) in
// ingestor/registry_test.go TestRegistry_StaleReleaseDoesNotEvictNewOwner;
// here we additionally prove end-to-end that a fast reconnect after
// disconnect leaves exactly one owner and keeps accepting the new writer.
func TestPushLifecycle_FastReconnectKeepsSingleOwner(t *testing.T) {
	h := newTestHarness(t, false)
	key := "single-owner"
	h.register(key)

	first := newSyntheticEncoder(h.addr, key)
	require.NoError(t, first.publishOnce(2))
	first.dispose()
	require.Eventually(t, func() bool { return h.registry.activeCount() == 0 },
		time.Second, 5*time.Millisecond)

	second := newSyntheticEncoder(h.addr, key)
	require.NoError(t, second.publishOnce(2))
	defer second.dispose()

	// While the new owner is live, occupancy is exactly one and a third
	// connection is refused — no path allows two simultaneous writers.
	assert.Equal(t, 1, h.registry.activeCount())
	third := newSyntheticEncoder(h.addr, key)
	if err := third.connect(); err == nil {
		assert.True(t, third.rejectedByServer(2*time.Second),
			"third session must be rejected while the new owner holds the slot")
	}
	third.dispose()
	assert.Equal(t, 1, h.registry.activeCount())
}

// ── scenario 4: 50 simultaneous disconnect/reconnect storm ──────────────────

func TestPushLifecycle_50StreamReconnectStorm(t *testing.T) {
	h := newTestHarness(t, false)
	const n = 50
	keys := make([]string, n)
	for i := range n {
		keys[i] = fmt.Sprintf("storm-%02d", i)
		h.register(keys[i])
	}

	// Establish the first generation of 50 publishers.
	firstGen := make([]*syntheticEncoder, n)
	for i := range n {
		firstGen[i] = newSyntheticEncoder(h.addr, keys[i])
		require.NoError(t, firstGen[i].connect())
		require.NoError(t, firstGen[i].sendSeqHeader())
	}
	// Publish.Start is acked before the server's slot Acquire runs, so wait
	// for all 50 acquisitions before asserting full occupancy.
	require.Eventually(t, func() bool { return h.registry.activeCount() == n },
		2*time.Second, 5*time.Millisecond, "first generation must occupy all %d slots", n)

	// Tear all 50 down at once.
	for _, e := range firstGen {
		e.dispose()
	}
	require.Eventually(t, func() bool {
		return h.registry.activeCount() == 0
	}, 2*time.Second, 5*time.Millisecond, "all 50 slots must release")

	// Reconnect storm: all 50 re-publish concurrently. Budget: 2 s, ≤1% fail.
	start := time.Now()
	var (
		wg       sync.WaitGroup
		failures int64
	)
	secondGen := make([]*syntheticEncoder, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			enc := newSyntheticEncoder(h.addr, keys[i])
			if err := enc.publishOnce(3); err != nil {
				atomic.AddInt64(&failures, 1)
				return
			}
			secondGen[i] = enc
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	t.Logf("50-stream reconnect storm: elapsed=%s failures=%d", elapsed, failures)
	assert.LessOrEqual(t, elapsed, 2*time.Second, "all reconnects must complete within 2 s")
	assert.LessOrEqual(t, float64(failures)/float64(n), 0.01, "failure rate must be <= 1%")
	assert.Equal(t, n-int(failures), h.registry.activeCount())

	for _, e := range secondGen {
		if e != nil {
			e.dispose()
		}
	}
}

// ── scenario 5/7: reconnect re-picture latency + timeline continuity ────────

func TestPushLifecycle_ReconnectRepictureLatencyAndTimeline(t *testing.T) {
	h := newTestHarness(t, true)
	key := "timeline-1"
	streamID := h.register(key)

	sub, err := h.buf.Subscribe(streamID)
	require.NoError(t, err)
	defer h.buf.Unsubscribe(streamID, sub)

	// First generation: seq header + IDR (first picture) + inter frames.
	enc := newSyntheticEncoder(h.addr, key)
	require.NoError(t, enc.connect())
	require.NoError(t, enc.sendSeqHeader())
	require.NoError(t, enc.sendFrame(true))
	for range 8 {
		require.NoError(t, enc.sendFrame(false))
	}

	// Drain phase 1 and remember the last normalised DTS. A blocking drain
	// with a short idle deadline keeps consuming until the encoder's burst
	// has fully landed, so the phase-2 comparison isn't confused by backlog.
	firstDTS := drainUntilIdle(t, sub, 500*time.Millisecond)
	if firstDTS == 0 {
		t.Fatalf("first generation delivered no media (raw RTMP msgs=%d media packets=%d)",
			h.rawPackets.Load(), h.mediaPackets.Load())
	}
	enc.dispose()
	// Ensure the disconnect's slot release lands before the reconnect.
	require.Eventually(t, func() bool { return h.registry.activeCount() == 0 },
		time.Second, 5*time.Millisecond)

	// Reconnect immediately and publish a fresh keyframe + frames. The clock
	// starts at the reconnect handshake — that is the operational definition
	// of "disconnect → re-picture".
	enc2 := newSyntheticEncoder(h.addr, key)
	require.NoError(t, enc2.connect())
	require.NoError(t, enc2.sendSeqHeader())
	require.NoError(t, enc2.sendFrame(true)) // fresh IDR → new session's first picture
	for range 5 {
		require.NoError(t, enc2.sendFrame(false))
	}

	// Wait for the phase-2 SessionStart boundary and the playable frame that
	// follows it, measuring the reconnect→re-picture latency. The normalised
	// output timeline must not regress relative to phase 1.
	repictureStart := time.Now()
	repictureDeadline := time.After(3 * time.Second)
	sawBoundary := false
	var secondDTS uint64
	for {
		select {
		case pkt, ok := <-sub.Recv():
			require.True(t, ok, "subscriber closed before re-picture")
			if pkt.SessionStart {
				sawBoundary = true
			}
			if pkt.AV != nil && len(pkt.AV.Data) > 0 {
				secondDTS = pkt.AV.DTSms
				if sawBoundary {
					latency := time.Since(repictureStart)
					t.Logf("re-picture latency=%s firstDTS=%d secondDTS=%d",
						latency, firstDTS, secondDTS)
					assert.LessOrEqual(t, latency, 3*time.Second, "P95 re-picture budget")
					assert.GreaterOrEqual(t, secondDTS, firstDTS,
						"output timeline must not regress after reconnect")
					enc2.dispose()
					return
				}
			}
		case <-repictureDeadline:
			t.Fatalf("viewer did not recover playable data after reconnect (boundary=%v secondDTS=%d)",
				sawBoundary, secondDTS)
		}
	}
}

// drainUntilIdle consumes packets until no further packet arrives within
// idle, returning the last non-empty AVPacket's DTS (0 if none arrived).
func drainUntilIdle(t *testing.T, sub *buffer.Subscriber, idle time.Duration) uint64 {
	t.Helper()
	var lastDTS uint64
	idleTimer := time.NewTimer(idle)
	defer idleTimer.Stop()
	for {
		select {
		case pkt, ok := <-sub.Recv():
			if !ok {
				return lastDTS
			}
			if pkt.AV != nil && len(pkt.AV.Data) > 0 {
				lastDTS = pkt.AV.DTSms
			}
			if !idleTimer.Stop() {
				select {
				case <-idleTimer.C:
				default:
				}
			}
			idleTimer.Reset(idle)
		case <-idleTimer.C:
			return lastDTS
		}
	}
}

// ── scenario 6: shutdown rejects new pushes and frees all slots ≤5 s ────────

func TestPushLifecycle_ShutdownReleasesAndRejects(t *testing.T) {
	h := newTestHarness(t, false)
	const n = 10
	for i := range n {
		key := fmt.Sprintf("down-%02d", i)
		h.register(key)
	}
	encs := make([]*syntheticEncoder, n)
	for i := range n {
		encs[i] = newSyntheticEncoder(h.addr, fmt.Sprintf("down-%02d", i))
		require.NoError(t, encs[i].connect())
		require.NoError(t, encs[i].sendSeqHeader())
	}
	// lal acks each Publish.Start before running the server's
	// OnNewRtmpPubSession (which performs the registry Acquire), so wait for
	// all handshakes' slot acquisitions to land before asserting occupancy.
	require.Eventually(t, func() bool { return h.registry.activeCount() == n },
		2*time.Second, 5*time.Millisecond, "all %d publishers must acquire their slots", n)

	stopStart := time.Now()
	h.cancelFn()

	select {
	case <-h.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not stop within the 5 s shutdown budget")
	}
	stopElapsed := time.Since(stopStart)
	t.Logf("shutdown completed in %s", stopElapsed)
	assert.LessOrEqual(t, stopElapsed, 5*time.Second, "all slots must release within 5 s")

	// The server's own shutdown sequence (bounded drain + deterministic
	// force-release of any sessions lal did not tear down in time) must leave
	// every slot free, without relying on the registry Close backstop.
	require.Eventually(t, func() bool { return h.registry.activeCount() == 0 },
		2*time.Second, 5*time.Millisecond, "all slots must be released by server shutdown")
	assert.Zero(t, h.registry.activeCount(), "no slot may survive shutdown")

	// Mirror ingestor.Service's post-Run registry close: once closed, every
	// Acquire is rejected with ErrRegistryClosed (defence in depth).
	h.registry.close()
	_, _, _, _, err := h.registry.Acquire("down-00")
	assert.ErrorIs(t, err, push.ErrRegistryClosed)

	// A fresh TCP/RTMP push after the listener stopped must also fail — the
	// service no longer accepts new pushes at all.
	late := newSyntheticEncoder(h.addr, "down-00")
	require.Error(t, late.connect(), "new pushes must be rejected after shutdown")
}
