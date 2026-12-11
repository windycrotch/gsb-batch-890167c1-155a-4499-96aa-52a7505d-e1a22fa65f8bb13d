// Tests for the publish authorization / callback behavior
//
// These tests are the repeatable local verification sample for the callback
// contract:
//   - a start event produces a decision within the configured budget,
//   - a slow / failing callback rejects the publish and releases the channel,
//   - two concurrent publish requests for the same channel can not both win,
//   - the stop event is sent once, only after the stream ended, and never
//     blocks the connection close,
//   - the server recovers as soon as the callback service becomes available.
//
// Run them with:
//
//	go test -race -v ./...
//
// The tests use only in-process fakes (an httptest callback server and an
// in-memory conn), so they are fully repeatable and need no external service.

package main

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const testJWTSecret = "test-jwt-secret"

/* ------------------------------------------------------------------ */
/* Test doubles                                                        */
/* ------------------------------------------------------------------ */

// testConn is an in-memory net.Conn. Writes are captured so the test can
// decode the RTMP messages the server produces; reads block until the
// connection is closed.
type testConn struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
	closed chan struct{}
	once   sync.Once
}

func newTestConn() *testConn {
	return &testConn{
		closed: make(chan struct{}),
	}
}

func (c *testConn) Write(b []byte) (int, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	select {
	case <-c.closed:
		return 0, io.ErrClosedPipe
	default:
	}

	return c.buffer.Write(b)
}

func (c *testConn) Read(b []byte) (int, error) {
	<-c.closed
	return 0, io.EOF
}

func (c *testConn) Close() error {
	c.once.Do(func() {
		close(c.closed)
	})
	return nil
}

func (c *testConn) bytes() []byte {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return append([]byte(nil), c.buffer.Bytes()...)
}

func (c *testConn) LocalAddr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50000} }
func (c *testConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50001}
}
func (c *testConn) SetDeadline(time.Time) error      { return nil }
func (c *testConn) SetReadDeadline(time.Time) error  { return nil }
func (c *testConn) SetWriteDeadline(time.Time) error { return nil }

// fakeCallback is a configurable stand-in for the external authorization
// service. It records the decoded JWT of every event it receives.
type fakeCallback struct {
	t      *testing.T
	secret string

	mutex           sync.Mutex
	startLastStatus int
	startDelay      time.Duration
	startStreamID   string
	stopLastStatus  int
	stopDelay       time.Duration

	startEvents []jwt.MapClaims
	stopEvents  []jwt.MapClaims
}

func newFakeCallback(t *testing.T) *fakeCallback {
	return &fakeCallback{
		t:               t,
		secret:          testJWTSecret,
		startLastStatus: http.StatusOK,
		startStreamID:   "stream-1",
		stopLastStatus:  http.StatusOK,
	}
}

func (f *fakeCallback) setStart(status int, delay time.Duration, streamID string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	f.startLastStatus = status
	f.startDelay = delay
	f.startStreamID = streamID
}

func (f *fakeCallback) setStop(status int, delay time.Duration) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	f.stopLastStatus = status
	f.stopDelay = delay
}

func (f *fakeCallback) counts() (starts int, stops int) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	return len(f.startEvents), len(f.stopEvents)
}

func (f *fakeCallback) lastStop() jwt.MapClaims {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	if len(f.stopEvents) == 0 {
		return nil
	}

	return f.stopEvents[len(f.stopEvents)-1]
}

func (f *fakeCallback) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	tokenStr := r.Header.Get("rtmp-event")

	claims := jwt.MapClaims{}

	if tokenStr != "" {
		token, err := jwt.Parse(tokenStr, func(t *jwt.Token) (interface{}, error) {
			return []byte(f.secret), nil
		})

		if err == nil && token.Valid {
			if c, ok := token.Claims.(jwt.MapClaims); ok {
				claims = c
			}
		}
	}

	event, _ := claims["event"].(string)

	f.mutex.Lock()

	var status int
	var delay time.Duration
	var streamID string

	switch event {
	case "start":
		f.startEvents = append(f.startEvents, claims)
		status = f.startLastStatus
		delay = f.startDelay
		streamID = f.startStreamID
	case "stop":
		f.stopEvents = append(f.stopEvents, claims)
		status = f.stopLastStatus
		delay = f.stopDelay
	default:
		status = http.StatusBadRequest
	}

	f.mutex.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}

	if event == "start" {
		w.Header().Set("stream-id", streamID)
	}

	w.WriteHeader(status)
}

/* ------------------------------------------------------------------ */
/* Helpers                                                             */
/* ------------------------------------------------------------------ */

func newTestServer() *RTMPServer {
	return &RTMPServer{
		host:              "localhost",
		port:              1935,
		mutex:             &sync.Mutex{},
		session_id_mutex:  &sync.Mutex{},
		ip_mutex:          &sync.Mutex{},
		sessions:          make(map[uint64]*RTMPSession),
		channels:          make(map[string]*RTMPChannel),
		ipCount:           make(map[string]uint32),
		ipLimit:           1000,
		next_session_id:   1,
		streamIdMaxLength: 128,
		callbackTimeout:   2 * time.Second,
		callbackClient:    createCallbackHTTPClient(CALLBACK_MAX_TIMEOUT_MS * time.Millisecond),
	}
}

// newTestSession creates a session that already completed the RTMP handshake
// and connect command, ready to handle a publish command.
func newTestSession(server *RTMPServer, id uint64, channel string, key string) (*RTMPSession, *testConn) {
	conn := newTestConn()

	s := CreateRTMPSession(server, id, "127.0.0.1", conn)
	s.outChunkSize = 65536
	s.inChunkSize = 65536
	s.channel = channel
	s.key = key
	s.isConnected = true

	server.AddSession(&s)

	return &s, conn
}

func publishCommand(key string) *RTMPCommand {
	cmd := RTMPCommand{
		cmd:       "publish",
		arguments: make(map[string]*AMF0Value),
	}

	streamName := createAMF0Value(AMF0_TYPE_STRING)
	streamName.str_val = key
	cmd.arguments["streamName"] = &streamName

	return &cmd
}

func publishPacket() *RTMPPacket {
	packet := createBlankRTMPPacket()
	packet.header.stream_id = 1
	return &packet
}

type parsedPacket struct {
	packetType uint32
	payload    []byte
}

// parseOutgoingPackets decodes the RTMP chunks captured by testConn.
// Test sessions use a chunk size large enough for every message to fit in a
// single chunk, so only format 0/1 headers and format 3 continuations are
// handled.
func parseOutgoingPackets(t *testing.T, data []byte) []parsedPacket {
	t.Helper()

	packets := make([]parsedPacket, 0)
	pos := 0

	var lastLength uint32
	var lastType uint32

	for pos < len(data) {
		b0 := data[pos]
		fmtValue := uint32(b0 >> 6)
		cs := b0 & 0x3f

		basicSize := 1

		switch cs {
		case 0:
			basicSize = 2
		case 1:
			basicSize = 3
		}

		if pos+basicSize > len(data) {
			t.Fatalf("truncated basic header at %d", pos)
		}

		pos += basicSize

		headerSize := int(rtmpHeaderSize[fmtValue])

		if pos+headerSize > len(data) {
			t.Fatalf("truncated message header at %d", pos)
		}

		header := data[pos : pos+headerSize]
		pos += headerSize

		length := lastLength
		packetType := lastType

		if fmtValue <= RTMP_CHUNK_TYPE_1 {
			length = uint32(header[3])<<16 | uint32(header[4])<<8 | uint32(header[5])
			packetType = uint32(header[6])
		}

		lastLength = length
		lastType = packetType

		payload := make([]byte, 0, length)
		remaining := int(length)

		for remaining > 0 {
			n := remaining

			if n > 65536 {
				n = 65536
			}

			if pos+n > len(data) {
				t.Fatalf("truncated payload at %d (need %d bytes, have %d)", pos, n, len(data)-pos)
			}

			payload = append(payload, data[pos:pos+n]...)
			pos += n
			remaining -= n

			if remaining > 0 {
				// Continuation chunk. CIDs used by the server are below 64.
				if pos >= len(data) || data[pos]>>6 != RTMP_CHUNK_TYPE_3 {
					t.Fatalf("expected continuation chunk at %d", pos)
				}

				pos++
			}
		}

		packets = append(packets, parsedPacket{packetType: packetType, payload: payload})
	}

	return packets
}

// statusCodes returns the level/code pairs of every onStatus message sent to
// the client.
type statusMessage struct {
	level string
	code  string
}

func statusMessages(t *testing.T, conn *testConn) []statusMessage {
	t.Helper()

	result := make([]statusMessage, 0)

	for _, p := range parseOutgoingPackets(t, conn.bytes()) {
		if p.packetType != RTMP_TYPE_INVOKE && p.packetType != RTMP_TYPE_FLEX_MESSAGE {
			continue
		}

		payload := p.payload

		if p.packetType == RTMP_TYPE_FLEX_MESSAGE && len(payload) > 0 {
			payload = payload[1:]
		}

		cmd := decodeRTMPCommand(payload)

		if cmd.cmd != "onStatus" {
			continue
		}

		info := cmd.GetArg("info")

		result = append(result, statusMessage{
			level: info.GetProperty("level").GetString(),
			code:  info.GetProperty("code").GetString(),
		})
	}

	return result
}

func hasStatus(t *testing.T, conn *testConn, code string) bool {
	t.Helper()

	for _, m := range statusMessages(t, conn) {
		if m.code == code {
			return true
		}
	}

	return false
}

func waitFor(t *testing.T, timeout time.Duration, condition func() bool, description string) {
	t.Helper()

	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if condition() {
			return
		}

		time.Sleep(5 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for %s", description)
}

func durationPercentile(durations []time.Duration, p float64) time.Duration {
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	if len(sorted) == 0 {
		return 0
	}

	idx := int(float64(len(sorted)-1) * p)

	return sorted[idx]
}

// startCallbackTest wires the environment and the fake callback server.
func startCallbackTest(t *testing.T) (*fakeCallback, *httptest.Server) {
	t.Helper()

	fake := newFakeCallback(t)
	srv := httptest.NewServer(fake)

	t.Cleanup(srv.Close)
	t.Setenv("JWT_SECRET", testJWTSecret)
	t.Setenv("CALLBACK_URL", srv.URL)
	t.Setenv("CUSTOM_JWT_SUBJECT", "")
	t.Setenv("CALLBACK_TIMEOUT_MS", "")

	return fake, srv
}

/* ------------------------------------------------------------------ */
/* Start event: budget, latency and failure handling                   */
/* ------------------------------------------------------------------ */

func TestStartCallbackLatencyBudget(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusOK, 0, "stream-fast")

	server := newTestServer()

	const samples = 40

	durations := make([]time.Duration, 0, samples)

	for i := 0; i < samples; i++ {
		channel := fmt.Sprintf("latency-%d", i)

		s, conn := newTestSession(server, uint64(i+1), channel, "key")

		start := time.Now()
		ok := s.HandlePublish(publishCommand("key"), publishPacket())
		durations = append(durations, time.Since(start))

		if !ok {
			t.Fatalf("sample %d: publish was rejected with a fast callback", i)
		}

		if !hasStatus(t, conn, "NetStream.Publish.Start") {
			t.Fatalf("sample %d: missing NetStream.Publish.Start status", i)
		}

		s.EndPublish(true)
	}

	p95 := durationPercentile(durations, 0.95)
	p99 := durationPercentile(durations, 0.99)

	t.Logf("start decision latency: p95=%s p99=%s", p95, p99)

	if p95 > 800*time.Millisecond {
		t.Fatalf("P95 start latency %s exceeds the 800 ms budget", p95)
	}

	if p99 > 2*time.Second {
		t.Fatalf("P99 start latency %s exceeds the 2 s budget", p99)
	}
}

func TestStartCallbackTimeoutRejectsAndReleasesChannel(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusOK, 10*time.Second, "never")

	server := newTestServer()
	server.callbackTimeout = 300 * time.Millisecond

	s, conn := newTestSession(server, 1, "slow-channel", "key")

	start := time.Now()
	ok := s.HandlePublish(publishCommand("key"), publishPacket())
	elapsed := time.Since(start)

	if ok {
		t.Fatal("publish was accepted although the callback never answered")
	}

	if elapsed > 2*time.Second {
		t.Fatalf("publish decision took %s, the configured budget was 300 ms", elapsed)
	}

	if !hasStatus(t, conn, "NetStream.Publish.BadName") {
		t.Fatal("client did not receive an explicit rejection status")
	}

	if server.isPublishing("slow-channel") {
		t.Fatal("channel was left in the publishing state after a timeout")
	}

	// The channel must be usable again as soon as the callback recovers.
	fake.setStart(http.StatusOK, 0, "recovered")

	s2, conn2 := newTestSession(server, 2, "slow-channel", "key")

	if !s2.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("channel could not be published again after a callback timeout")
	}

	if !hasStatus(t, conn2, "NetStream.Publish.Start") {
		t.Fatal("retry did not receive NetStream.Publish.Start")
	}
}

func TestStartCallbackNon200RejectsAndDoesNotAffectOtherChannels(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusForbidden, 0, "")

	server := newTestServer()

	// Denied channel
	s1, conn1 := newTestSession(server, 1, "denied", "key")

	if s1.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("publish was accepted although the callback returned 403")
	}

	if !hasStatus(t, conn1, "NetStream.Publish.BadName") {
		t.Fatal("denied client did not receive an error status")
	}

	if server.isPublishing("denied") {
		t.Fatal("denied channel was left in the publishing state")
	}

	// Another channel is accepted while the callback still denies the first one
	fake.setStart(http.StatusOK, 0, "other-stream")

	s2, conn2 := newTestSession(server, 2, "other", "key")

	if !s2.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("a different channel was affected by the denial of another channel")
	}

	if !hasStatus(t, conn2, "NetStream.Publish.Start") {
		t.Fatal("accepted channel did not receive NetStream.Publish.Start")
	}

	// The denied channel can be published again once the callback accepts it
	fake.setStart(http.StatusOK, 0, "denied-stream")

	s3, conn3 := newTestSession(server, 3, "denied", "key")

	if !s3.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("denied channel could not be reused after the callback recovered")
	}

	if !hasStatus(t, conn3, "NetStream.Publish.Start") {
		t.Fatal("reused channel did not receive NetStream.Publish.Start")
	}
}

func TestStartCallbackMissingStreamIDRejects(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusOK, 0, "")

	server := newTestServer()

	s, conn := newTestSession(server, 1, "no-stream-id", "key")

	if s.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("publish was accepted without a stream-id")
	}

	if !hasStatus(t, conn, "NetStream.Publish.BadName") {
		t.Fatal("client did not receive an explicit rejection")
	}

	if server.isPublishing("no-stream-id") {
		t.Fatal("channel was left in the publishing state")
	}
}

func TestStartCallbackUnavailableThenRecovers(t *testing.T) {
	// Reserve an address, then close it, so the callback URL points to a port
	// where nothing is listening (connection refused).
	listener, err := net.Listen("tcp", "127.0.0.1:0")

	if err != nil {
		t.Fatal(err)
	}

	deadURL := "http://" + listener.Addr().String() + "/"
	t.Cleanup(func() { _ = listener.Close() })
	_ = listener.Close()

	t.Setenv("JWT_SECRET", testJWTSecret)
	t.Setenv("CALLBACK_URL", deadURL)

	server := newTestServer()
	server.callbackTimeout = 500 * time.Millisecond

	s1, conn1 := newTestSession(server, 1, "flaky", "key")

	if s1.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("publish was accepted while the callback service was down")
	}

	if !hasStatus(t, conn1, "NetStream.Publish.BadName") {
		t.Fatal("client did not receive an explicit rejection while the callback was down")
	}

	if server.isPublishing("flaky") {
		t.Fatal("channel was left in the publishing state while the callback was down")
	}

	// The callback service comes back. No restart of the server is needed.
	fake := newFakeCallback(t)
	srv := httptest.NewServer(fake)

	t.Cleanup(srv.Close)

	fake.setStart(http.StatusOK, 0, "recovered-stream")
	t.Setenv("CALLBACK_URL", srv.URL)

	s2, conn2 := newTestSession(server, 2, "flaky", "key")

	if !s2.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("publish did not recover after the callback service became available")
	}

	if !hasStatus(t, conn2, "NetStream.Publish.Start") {
		t.Fatal("recovered publish did not receive NetStream.Publish.Start")
	}

	if s2.stream_id != "recovered-stream" {
		t.Fatalf("unexpected stream ID %q", s2.stream_id)
	}
}

func TestStartCallbackBudgetIsCappedAtFiveSeconds(t *testing.T) {
	if CALLBACK_MAX_TIMEOUT_MS != 5000 {
		t.Fatalf("hard budget must be 5000 ms, got %d", CALLBACK_MAX_TIMEOUT_MS)
	}

	t.Setenv("CALLBACK_TIMEOUT_MS", "")

	if got := getCallbackTimeoutFromEnv(); got != 5*time.Second {
		t.Fatalf("default callback budget is %s, expected 5s", got)
	}

	t.Setenv("CALLBACK_TIMEOUT_MS", "60000")

	if got := getCallbackTimeoutFromEnv(); got != 5*time.Second {
		t.Fatalf("callback budget was not capped: %s", got)
	}

	t.Setenv("CALLBACK_TIMEOUT_MS", "250")

	if got := getCallbackTimeoutFromEnv(); got != 250*time.Millisecond {
		t.Fatalf("configured callback budget was ignored: %s", got)
	}
}

/* ------------------------------------------------------------------ */
/* Concurrent publish requests for the same channel                    */
/* ------------------------------------------------------------------ */

func TestConcurrentPublishSameChannelSingleWinner(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusOK, 200*time.Millisecond, "winner-stream")

	server := newTestServer()
	server.callbackTimeout = 2 * time.Second

	s1, conn1 := newTestSession(server, 1, "race", "key")
	s2, conn2 := newTestSession(server, 2, "race", "key")

	type result struct {
		accepted bool
		elapsed  time.Duration
	}

	results := make([]result, 2)
	var wg sync.WaitGroup

	run := func(idx int, s *RTMPSession) {
		defer wg.Done()

		start := time.Now()
		accepted := s.HandlePublish(publishCommand("key"), publishPacket())
		results[idx] = result{accepted: accepted, elapsed: time.Since(start)}
	}

	wg.Add(2)
	go run(0, s1)
	go run(1, s2)
	wg.Wait()

	winners := 0

	for _, r := range results {
		if r.accepted {
			winners++
		}
	}

	if winners != 1 {
		t.Fatalf("expected exactly one winner for the channel, got %d", winners)
	}

	// Both connections must receive a final, explicit status: one success and
	// one error. Neither is left waiting.
	if !hasStatus(t, conn1, "NetStream.Publish.Start") && !hasStatus(t, conn1, "NetStream.Publish.BadName") {
		t.Fatal("session 1 received neither an accept nor a reject status")
	}

	if !hasStatus(t, conn2, "NetStream.Publish.Start") && !hasStatus(t, conn2, "NetStream.Publish.BadName") {
		t.Fatal("session 2 received neither an accept nor a reject status")
	}

	publisher := server.GetPublisher("race")

	if publisher == nil {
		t.Fatal("channel has no publisher after one request was accepted")
	}

	if !publisher.isPublishing {
		t.Fatal("winning session is not marked as publishing")
	}

	// The loser must be rejected quickly: it must not wait for the winner's
	// authorization to finish.
	for i, r := range results {
		if !r.accepted && r.elapsed > 100*time.Millisecond {
			t.Fatalf("session %d waited %s before being rejected, expected an immediate rejection", i+1, r.elapsed)
		}
	}

	// Exactly one start event must have reached the callback service.
	if starts, _ := fake.counts(); starts != 1 {
		t.Fatalf("callback received %d start events, expected 1", starts)
	}
}

func TestConcurrentPublishersDifferentChannelsDoNotInterfere(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusOK, 100*time.Millisecond, "stream")

	server := newTestServer()
	server.callbackTimeout = 2 * time.Second

	sessions := make([]*RTMPSession, 8)
	for i := 0; i < len(sessions); i++ {
		sessions[i], _ = newTestSession(server, uint64(i+1), fmt.Sprintf("channel-%d", i), "key")
	}

	var wg sync.WaitGroup
	accepted := make([]bool, len(sessions))

	for i := range sessions {
		wg.Add(1)

		go func(idx int) {
			defer wg.Done()
			accepted[idx] = sessions[idx].HandlePublish(publishCommand("key"), publishPacket())
		}(i)
	}

	wg.Wait()

	for i, ok := range accepted {
		if !ok {
			t.Fatalf("publish on channel-%d was rejected", i)
		}

		if !server.isPublishing(fmt.Sprintf("channel-%d", i)) {
			t.Fatalf("channel-%d is not publishing", i)
		}
	}
}

/* ------------------------------------------------------------------ */
/* Stop event                                                          */
/* ------------------------------------------------------------------ */

func TestStopEventSentOnceAfterStreamEnds(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusOK, 0, "stream-xyz")

	server := newTestServer()

	s, conn := newTestSession(server, 1, "stop-channel", "key")

	if !s.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("publish was rejected")
	}

	if !hasStatus(t, conn, "NetStream.Publish.Start") {
		t.Fatal("missing NetStream.Publish.Start")
	}

	// No stop event while the stream is alive.
	if _, stops := fake.counts(); stops != 0 {
		t.Fatalf("stop event was sent while the stream was still publishing")
	}

	s.EndPublish(false)

	waitFor(t, 2*time.Second, func() bool {
		_, stops := fake.counts()
		return stops == 1
	}, "the stop event")

	claims := fake.lastStop()

	if claims == nil {
		t.Fatal("no stop event recorded")
	}

	if event, _ := claims["event"].(string); event != "stop" {
		t.Fatalf("unexpected event name %v", claims["event"])
	}

	if streamID, _ := claims["stream_id"].(string); streamID != "stream-xyz" {
		t.Fatalf("stop event carried stream_id %v, expected stream-xyz", claims["stream_id"])
	}

	if channel, _ := claims["channel"].(string); channel != "stop-channel" {
		t.Fatalf("stop event carried channel %v", claims["channel"])
	}

	// Calling the close paths again must not produce a second stop event.
	s.EndPublish(true)
	s.OnClose()

	time.Sleep(150 * time.Millisecond)

	if _, stops := fake.counts(); stops != 1 {
		t.Fatalf("stop event was sent %d times, expected exactly 1", stops)
	}

	if server.isPublishing("stop-channel") {
		t.Fatal("channel is still publishing after the stream ended")
	}
}

func TestStopEventOnConnectionClose(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusOK, 0, "closed-stream")

	server := newTestServer()

	s, _ := newTestSession(server, 1, "close-channel", "key")

	if !s.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("publish was rejected")
	}

	// Simulates the connection dropping: OnClose is called by the connection
	// handler once the read loop ends.
	s.OnClose()

	waitFor(t, 2*time.Second, func() bool {
		_, stops := fake.counts()
		return stops == 1
	}, "the stop event after a connection close")

	if server.isPublishing("close-channel") {
		t.Fatal("channel is still publishing after the connection closed")
	}
}

func TestStopCallbackFailureDoesNotBlockOrLeakChannel(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusOK, 0, "stuck-stream")
	fake.setStop(http.StatusInternalServerError, 10*time.Second)

	server := newTestServer()
	server.callbackTimeout = 200 * time.Millisecond

	s, _ := newTestSession(server, 1, "stuck-channel", "key")

	if !s.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("publish was rejected")
	}

	start := time.Now()
	s.EndPublish(false)
	elapsed := time.Since(start)

	if elapsed > 200*time.Millisecond {
		t.Fatalf("EndPublish blocked for %s while the stop callback was failing", elapsed)
	}

	if server.isPublishing("stuck-channel") {
		t.Fatal("channel is still publishing after EndPublish")
	}

	// A new publishing session must be able to take the channel immediately.
	s2, _ := newTestSession(server, 2, "stuck-channel", "key")

	fake.setStart(http.StatusOK, 0, "next-stream")

	if !s2.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("channel could not be reused after a failed stop callback")
	}
}

func TestStopEventNotSentWhenPublishWasRejected(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusForbidden, 0, "")

	server := newTestServer()

	s, _ := newTestSession(server, 1, "never-published", "key")

	if s.HandlePublish(publishCommand("key"), publishPacket()) {
		t.Fatal("publish was accepted although denied")
	}

	s.EndPublish(true)
	s.OnClose()

	time.Sleep(100 * time.Millisecond)

	if _, stops := fake.counts(); stops != 0 {
		t.Fatalf("stop event was sent for a stream that never started (%d)", stops)
	}
}

/* ------------------------------------------------------------------ */
/* End-to-end RTMP handshake + publish flow                            */
/* ------------------------------------------------------------------ */

// rtmpTestClient is a minimal RTMP client used to drive the real binary
// session handler (handshake, connect, createStream, publish, close) over a
// real TCP connection.
type rtmpTestClient struct {
	t    *testing.T
	conn net.Conn
}

func dialRTMP(t *testing.T, address string) *rtmpTestClient {
	t.Helper()

	conn, err := net.DialTimeout("tcp", address, 3*time.Second)

	if err != nil {
		t.Fatalf("could not connect to the RTMP server: %v", err)
	}

	t.Cleanup(func() { _ = conn.Close() })

	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	c := &rtmpTestClient{t: t, conn: conn}

	c.handshake()

	return c
}

func (c *rtmpTestClient) handshake() {
	c1 := make([]byte, RTMP_HANDSHAKE_SIZE)
	c1[0] = 0
	c1[1] = 0
	c1[2] = 0
	c1[3] = 0
	c1[4] = 1
	c1[5] = 2
	c1[6] = 3
	c1[7] = 4

	for i := 8; i < len(c1); i++ {
		c1[i] = byte(i)
	}

	if _, err := c.conn.Write([]byte{RTMP_VERSION}); err != nil {
		c.t.Fatalf("handshake write failed: %v", err)
	}

	if _, err := c.conn.Write(c1); err != nil {
		c.t.Fatalf("handshake write failed: %v", err)
	}

	s0s1s2 := make([]byte, 1+2*RTMP_HANDSHAKE_SIZE)

	if _, err := io.ReadFull(c.conn, s0s1s2); err != nil {
		c.t.Fatalf("handshake read failed: %v", err)
	}

	if _, err := c.conn.Write(c1); err != nil {
		c.t.Fatalf("handshake write failed: %v", err)
	}
}

// writeChunk serializes a single format-0 chunk with the given chunk size.
func (c *rtmpTestClient) writeChunk(cid uint32, packetType uint32, streamID uint32, payload []byte) {
	packet := createBlankRTMPPacket()
	packet.header.fmt = RTMP_CHUNK_TYPE_0
	packet.header.cid = cid
	packet.header.packet_type = packetType
	packet.header.stream_id = streamID
	packet.header.length = uint32(len(payload))
	packet.payload = payload

	if _, err := c.conn.Write(packet.CreateChunks(128)); err != nil {
		c.t.Fatalf("could not write chunk: %v", err)
	}
}

func (c *rtmpTestClient) sendCommand(cid uint32, streamID uint32, cmd RTMPCommand) {
	c.writeChunk(cid, RTMP_TYPE_INVOKE, streamID, cmd.Encode())
}

// readStatusMessages reads RTMP messages until a timeout expires, decoding
// every onStatus message found. It returns early once one of the given
// terminal status codes is observed, so the test does not have to wait for the
// read deadline.
func (c *rtmpTestClient) readStatusMessages(timeout time.Duration, terminalCodes ...string) []statusMessage {
	c.t.Helper()

	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))

	results := make([]statusMessage, 0)
	buffer := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)

	isTerminal := func(code string) bool {
		for _, t := range terminalCodes {
			if t == code {
				return true
			}
		}
		return false
	}

	for {
		n, err := c.conn.Read(tmp)

		if n > 0 {
			buffer = append(buffer, tmp[:n]...)

			// Try to decode everything we have so far; ignore incomplete tails.
			if packets, ok := tryParseOutgoingPackets(buffer); ok {
				buffer = buffer[:0]

				for _, p := range packets {
					if p.packetType != RTMP_TYPE_INVOKE && p.packetType != RTMP_TYPE_FLEX_MESSAGE {
						continue
					}

					payload := p.payload

					if p.packetType == RTMP_TYPE_FLEX_MESSAGE && len(payload) > 0 {
						payload = payload[1:]
					}

					if len(payload) == 0 {
						continue
					}

					cmd := decodeRTMPCommand(payload)

					if cmd.cmd == "onStatus" {
						info := cmd.GetArg("info")
						m := statusMessage{
							level: info.GetProperty("level").GetString(),
							code:  info.GetProperty("code").GetString(),
						}
						results = append(results, m)

						if isTerminal(m.code) {
							return results
						}
					}
				}
			}
		}

		if err != nil {
			return results
		}
	}
}

// tryParseOutgoingPackets is a non-fatal variant of parseOutgoingPackets.
func tryParseOutgoingPackets(data []byte) ([]parsedPacket, bool) {
	defer func() {
		_ = recover()
	}()

	packets := make([]parsedPacket, 0)
	pos := 0

	var lastLength uint32
	var lastType uint32

	for pos < len(data) {
		b0 := data[pos]
		fmtValue := uint32(b0 >> 6)
		cs := b0 & 0x3f

		basicSize := 1

		switch cs {
		case 0:
			basicSize = 2
		case 1:
			basicSize = 3
		}

		if pos+basicSize > len(data) {
			return packets, false
		}

		pos += basicSize

		headerSize := int(rtmpHeaderSize[fmtValue])

		if pos+headerSize > len(data) {
			return packets, false
		}

		header := data[pos : pos+headerSize]
		pos += headerSize

		length := lastLength
		packetType := lastType

		if fmtValue <= RTMP_CHUNK_TYPE_1 {
			length = uint32(header[3])<<16 | uint32(header[4])<<8 | uint32(header[5])
			packetType = uint32(header[6])
		}

		lastLength = length
		lastType = packetType

		remaining := int(length)
		payload := make([]byte, 0, length)

		for remaining > 0 {
			n := remaining

			if n > 128 {
				n = 128
			}

			if pos+n > len(data) {
				return packets, false
			}

			payload = append(payload, data[pos:pos+n]...)
			pos += n
			remaining -= n

			if remaining > 0 {
				if pos >= len(data) {
					return packets, false
				}

				if data[pos]&0x3f == 0 || data[pos]&0x3f == 1 {
					// Not a continuation chunk; bail out rather than misparse.
					return packets, false
				}

				pos++
			}
		}

		packets = append(packets, parsedPacket{packetType: packetType, payload: payload})
	}

	return packets, true
}

func TestEndToEndPublishOverRTMP(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusOK, 0, "e2e-stream")

	server := newTestServer()

	listener, err := net.Listen("tcp", "127.0.0.1:0")

	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = listener.Close() })

	var wg sync.WaitGroup
	wg.Add(1)

	go server.AcceptConnections(listener, &wg)

	client := dialRTMP(t, listener.Addr().String())

	connect := RTMPCommand{cmd: "connect", arguments: make(map[string]*AMF0Value)}

	transId := createAMF0Value(AMF0_TYPE_NUMBER)
	transId.SetIntegerVal(1)
	connect.arguments["transId"] = &transId

	cmdObj := createAMF0Value(AMF0_TYPE_OBJECT)
	app := createAMF0Value(AMF0_TYPE_STRING)
	app.str_val = "e2e-channel"
	cmdObj.obj_val["app"] = &app
	connect.arguments["cmdObj"] = &cmdObj

	client.sendCommand(RTMP_CHANNEL_INVOKE, 0, connect)

	client.sendCommand(RTMP_CHANNEL_INVOKE, 0, RTMPCommand{cmd: "createStream", arguments: map[string]*AMF0Value{
		"transId": func() *AMF0Value {
			v := createAMF0Value(AMF0_TYPE_NUMBER)
			v.SetIntegerVal(2)
			return &v
		}(),
	}})

	publish := RTMPCommand{cmd: "publish", arguments: make(map[string]*AMF0Value)}

	streamName := createAMF0Value(AMF0_TYPE_STRING)
	streamName.str_val = "e2e-key"
	publish.arguments["streamName"] = &streamName

	client.sendCommand(RTMP_CHANNEL_INVOKE, 1, publish)

	messages := client.readStatusMessages(3*time.Second, "NetStream.Publish.Start", "NetStream.Publish.BadName")

	accepted := false

	for _, m := range messages {
		if m.code == "NetStream.Publish.Start" {
			accepted = true
		}
	}

	if !accepted {
		t.Fatalf("did not receive NetStream.Publish.Start; got %v", messages)
	}

	waitFor(t, time.Second, func() bool { return server.isPublishing("e2e-channel") }, "the channel to be publishing")

	// Closing the TCP connection must end the stream and emit exactly one stop
	// event.
	_ = client.conn.Close()

	waitFor(t, 3*time.Second, func() bool {
		_, stops := fake.counts()
		return stops == 1
	}, "the stop event after closing the RTMP connection")

	waitFor(t, 3*time.Second, func() bool { return !server.isPublishing("e2e-channel") }, "the channel to be released")

	_ = listener.Close()
	wg.Wait()
}

func TestEndToEndPublishRejectedOverRTMP(t *testing.T) {
	fake, _ := startCallbackTest(t)
	fake.setStart(http.StatusForbidden, 0, "")

	server := newTestServer()

	listener, err := net.Listen("tcp", "127.0.0.1:0")

	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = listener.Close() })

	var wg sync.WaitGroup
	wg.Add(1)

	go server.AcceptConnections(listener, &wg)

	client := dialRTMP(t, listener.Addr().String())

	connect := RTMPCommand{cmd: "connect", arguments: make(map[string]*AMF0Value)}

	transId := createAMF0Value(AMF0_TYPE_NUMBER)
	transId.SetIntegerVal(1)
	connect.arguments["transId"] = &transId

	cmdObj := createAMF0Value(AMF0_TYPE_OBJECT)
	app := createAMF0Value(AMF0_TYPE_STRING)
	app.str_val = "denied-channel"
	cmdObj.obj_val["app"] = &app
	connect.arguments["cmdObj"] = &cmdObj

	client.sendCommand(RTMP_CHANNEL_INVOKE, 0, connect)
	client.sendCommand(RTMP_CHANNEL_INVOKE, 1, RTMPCommand{cmd: "publish", arguments: map[string]*AMF0Value{
		"streamName": func() *AMF0Value {
			v := createAMF0Value(AMF0_TYPE_STRING)
			v.str_val = "denied-key"
			return &v
		}(),
	}})

	messages := client.readStatusMessages(3*time.Second, "NetStream.Publish.Start", "NetStream.Publish.BadName")

	rejected := false

	for _, m := range messages {
		if m.code == "NetStream.Publish.BadName" {
			rejected = true
		}

		if m.code == "NetStream.Publish.Start" {
			t.Fatal("server accepted a publish the callback denied")
		}
	}

	if !rejected {
		t.Fatalf("did not receive an explicit rejection; got %v", messages)
	}

	if server.isPublishing("denied-channel") {
		t.Fatal("denied channel was left in the publishing state")
	}

	if starts, _ := fake.counts(); starts != 1 {
		t.Fatalf("callback received %d start events, expected 1", starts)
	}

	_ = listener.Close()
	_ = client.conn.Close()
	wg.Wait()
}
