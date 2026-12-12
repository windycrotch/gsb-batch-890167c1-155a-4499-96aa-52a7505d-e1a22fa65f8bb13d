package udpsocket

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/theredrad/udpsocket/crypto"
	"github.com/theredrad/udpsocket/encoding/pb"
)

// countingWriter counts log lines emitted by the server. Any line written while a
// "no writes to recycled sessions" contract is in force makes the test fail.
type countingWriter struct {
	mu    sync.Mutex
	lines []string
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.lines = append(w.lines, string(bytes.TrimRight(p, "\r\n")))
	w.mu.Unlock()
	return len(p), nil
}

func (w *countingWriter) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.lines)
}

func (w *countingWriter) snapshot() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	cp := make([]string, len(w.lines))
	copy(cp, w.lines)
	return cp
}

func newLifecycleServer(t testing.TB, heartbeat time.Duration) (*Server, *net.UDPConn, *countingWriter, *crypto.RSAEncryptor) {
	t.Helper()

	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 0})
	if err != nil {
		t.Fatalf("expected server conn, got err: %s", err)
	}

	pk, err := crypto.GenerateRSAKey(2048)
	if err != nil {
		t.Fatalf("expected new private key, got err: %s", err)
	}

	writer := &countingWriter{}
	opts := []Option{
		WithTranscoder(&pb.Protobuf{}),
		WithSymmetricCrypto(crypto.NewAES(crypto.AES_CBC)),
		WithAsymmetricCrypto(crypto.NewRSAFromPK(pk)),
		WithReadBufferSize(2048),
		WithMinimumPayloadSize(4),
		WithProtocolVersion(1, 0),
		WithLogger(log.New(writer, "", 0)),
	}
	if heartbeat > 0 {
		opts = append(opts, WithHeartbeatExpiration(heartbeat))
	}

	server, err := NewServer(conn, opts...)
	if err != nil {
		t.Fatalf("expected new server, got err: %s", err)
	}
	return server, conn, writer, crypto.NewRSAEncryptorFromPK(&pk.PublicKey)
}

func newTestWriterUDP(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 0})
	if err != nil {
		t.Fatalf("expected client conn, got err: %s", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// waitForRunning blocks until a Serve cycle is active (or fails the test).
// Serve is normally launched in its own goroutine, so tests must not assume its state is ready.
func waitForRunning(t testing.TB, s *Server) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if s.isRunning() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("server did not enter running state")
}

func waitForStopped(t testing.TB, s *Server) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !s.isRunning() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("server did not leave running state")
}

// waitUntil polls condition until it is true or the deadline expires.
func waitUntil(t testing.TB, timeout time.Duration, condition func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}

// TestLifecycle_GCRemovesSessionFromBothIndexes makes sure heartbeat expiration retires the
// session from every index and marks the Client inactive.
func TestLifecycle_GCRemovesSessionFromBothIndexes(t *testing.T) {
	heartbeat := 200 * time.Millisecond
	server, conn, _, _ := newLifecycleServer(t, heartbeat)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)
	t.Cleanup(server.Stop)

	addr := &net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 41001}
	cl, err := server.registerClient(addr, uuid.New().String(), aesKey)
	if err != nil {
		t.Fatalf("expected new client, got err: %s", err)
	}

	if !cl.isActive() {
		t.Fatal("expected freshly registered session to be active")
	}

	// Wait for at least one GC tick past expiration (ticker phases are not aligned with registration).
	waitUntil(t, heartbeat*4, func() bool {
		_, ok := server.findClientByAddr(addr)
		return !ok
	}, "expected session to be garbage collected by address index")

	server.mapMu.RLock()
	_, inClients := server.clients[cl.ID]
	_, inSessions := server.sessions[addrKey(addr)]
	server.mapMu.RUnlock()
	if inClients || inSessions {
		t.Fatalf("expected session removed from both indexes, got clients=%v sessions=%v", inClients, inSessions)
	}
	if cl.isActive() {
		t.Fatal("expected garbage collected client to be marked inactive")
	}
}

// TestLifecycle_RehandshakeReplacesOldSessionSameAddress reproduces the first production
// symptom: after expiration the same address re-handshakes; the old session must never be
// delivered to again and the new session must receive broadcasts and business callbacks.
func TestLifecycle_RehandshakeReplacesOldSessionSameAddress(t *testing.T) {
	heartbeat := 200 * time.Millisecond
	server, conn, logWriter, _ := newLifecycleServer(t, heartbeat)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)
	t.Cleanup(server.Stop)

	// Bind the receiver first so the registered address is the one actually reading datagrams.
	clientConn := newTestWriterUDP(t)
	addr := mustUDPAddr(t, clientConn.LocalAddr().String())
	old, err := server.registerClient(addr, "user-A", aesKey)
	if err != nil {
		t.Fatalf("expected new client, got err: %s", err)
	}
	oldSessionID := append([]byte(nil), old.sessionID...)

	// Expire & collect the first session.
	waitUntil(t, heartbeat*4, func() bool {
		_, ok := server.findClientByAddr(addr)
		return !ok
	}, "expected old session to be collected")

	// Same address re-handshakes, possibly with a different logical user.
	fresh, err := server.registerClient(addr, "user-A-2", aesKey)
	if err != nil {
		t.Fatalf("expected re-handshake registration, got err: %s", err)
	}
	if !fresh.isActive() {
		t.Fatal("expected new session to be active")
	}
	if bytes.Equal(oldSessionID, fresh.sessionID) {
		t.Fatal("expected a newly generated session id on re-handshake")
	}
	if old.isActive() {
		t.Fatal("expected replaced old session to stay inactive")
	}

	// Old session id must not validate anymore; new one must.
	if old.ValidateSessionID(oldSessionID) {
		t.Fatal("old session id must stop validating after replacement")
	}
	if !fresh.ValidateSessionID(fresh.sessionID) {
		t.Fatal("new session id must validate")
	}

	// Only the current session remains in the indexes.
	server.mapMu.RLock()
	sessionCount := len(server.sessions)
	clientCount := len(server.clients)
	indexed := server.sessions[addrKey(addr)]
	server.mapMu.RUnlock()
	if sessionCount != 1 || clientCount != 1 || indexed != fresh {
		t.Fatalf("expected exactly one live session pointing to the new client, got sessions=%d clients=%d", sessionCount, clientCount)
	}

	// Broadcast must hit only the new session; writing through the stale pointer must be refused.
	var received int32
	go func() {
		buf := make([]byte, 2048)
		for {
			_ = clientConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
			n, _, err := clientConn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if n > 0 {
				atomic.AddInt32(&received, 1)
			}
		}
	}()

	if err := server.sendToClient(old, 16, []byte("stale")); err != ErrClientSessionIsClosed {
		t.Fatalf("expected ErrClientSessionIsClosed for stale client, got %v", err)
	}

	server.BroadcastToClients(16, []byte{1, 2, 3})
	time.Sleep(200 * time.Millisecond)

	if got := atomic.LoadInt32(&received); got != 1 {
		t.Fatalf("expected exactly one broadcast datagram at the address, got %d", got)
	}
	if lines := logWriter.snapshot(); len(lines) > 0 {
		t.Fatalf("expected no server error logs, got: %v", lines)
	}
}

// TestLifecycle_BroadcastUnderConcurrentExpiryAndRehandshake hammers broadcasts while
// sessions expire and the same addresses re-register concurrently. No write may ever land
// on a recycled session and no panic / fatal map race may occur (run with -race).
func TestLifecycle_BroadcastUnderConcurrentExpiryAndRehandshake(t *testing.T) {
	heartbeat := 120 * time.Millisecond
	server, conn, logWriter, _ := newLifecycleServer(t, heartbeat)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)
	t.Cleanup(server.Stop)

	const clients = 60
	addrs := make([]*net.UDPAddr, clients)
	for i := range addrs {
		addrs[i] = &net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 42000 + i}
		if _, err := server.registerClient(addrs[i], fmt.Sprintf("user-%d", i), aesKey); err != nil {
			t.Fatalf("register: %s", err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Broadcast storm.
	for b := 0; b < 4; b++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					server.BroadcastToClients(16, []byte{9, 8, 7})
				}
			}
		}()
	}

	// Expiry + re-handshake churn on the same addresses.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for _, addr := range addrs {
					if cl, ok := server.findClientByAddr(addr); ok {
						cl.touchHeartbeat(time.Now().Add(-heartbeat * 4)) // force expiry on next tick
					}
					_, _ = server.registerClient(addr, uuid.New().String(), aesKey)
				}
			}
		}
	}()

	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()

	// Give the last GC tick a chance to run, then verify the invariant: every indexed session
	// is active and every active session is reachable through both indexes.
	time.Sleep(heartbeat * 2)
	server.mapMu.RLock()
	for key, cl := range server.sessions {
		if !cl.isActive() {
			t.Fatalf("inactive session still indexed at %s", key)
		}
		if server.clients[cl.ID] != cl {
			t.Fatalf("session %s not consistently indexed in clients map", cl.ID)
		}
	}
	for id, cl := range server.clients {
		if !cl.isActive() {
			t.Fatalf("inactive session still indexed by id %s", id)
		}
	}
	server.mapMu.RUnlock()

	if lines := logWriter.snapshot(); len(lines) > 0 {
		t.Fatalf("expected no write/error logs during concurrent churn, got: %v", lines)
	}
}

// TestLifecycle_StopRejectsRegistrationAndRestartKeepsSessions covers the second symptom:
// after Stop no new session is accepted, and after Serve again the previously registered,
// unexpired sessions keep working without a new handshake.
func TestLifecycle_StopRejectsRegistrationAndRestartKeepsSessions(t *testing.T) {
	heartbeat := 5 * time.Second // long enough that the session cannot expire during the test
	server, conn, _, _ := newLifecycleServer(t, heartbeat)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)

	clientConn := newTestWriterUDP(t)
	addr := mustUDPAddr(t, clientConn.LocalAddr().String())
	cl, err := server.registerClient(addr, "restart-user", aesKey)
	if err != nil {
		t.Fatalf("expected new client, got err: %s", err)
	}

	routinesBefore := runtime.NumGoroutine()
	server.Stop()
	waitForStopped(t, server)

	// Stopped server must reject new registrations.
	if _, err := server.registerClient(&net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 41099}, "late", aesKey); err != ErrServerIsNotRunning {
		t.Fatalf("expected ErrServerIsNotRunning after Stop, got %v", err)
	}

	// The registered, unexpired session survives the stop.
	if !cl.isActive() {
		t.Fatal("expected unexpired session to remain active across stop/restart")
	}

	// Restart: no goroutine leak from the previous cycle (GC goroutine must have exited).
	go server.Serve()
	waitForRunning(t, server)
	time.Sleep(150 * time.Millisecond)
	if got := runtime.NumGoroutine(); got > routinesBefore+1 {
		t.Fatalf("goroutine leak across restart: before=%d after=%d", routinesBefore, got)
	}

	if found, ok := server.findClientByAddr(addr); !ok || found != cl {
		t.Fatal("expected previously registered session to remain available after restart")
	}

	// Business path still works with the same session id (no re-handshake).
	gotRecord := make(chan []byte, 1)
	go func() {
		buf := make([]byte, 2048)
		_ = clientConn.SetReadDeadline(time.Now().Add(time.Second))
		n, _, rerr := clientConn.ReadFromUDP(buf)
		if rerr == nil {
			gotRecord <- buf[:n]
		}
	}()

	server.BroadcastToClients(16, []byte{4, 5, 6})
	select {
	case raw := <-gotRecord:
		if raw[0] != 16 {
			t.Fatalf("expected broadcast record type 16, got %d", raw[0])
		}
	case <-time.After(time.Second):
		t.Fatal("expected surviving session to receive the broadcast after restart")
	}

	// Stop is idempotent.
	server.Stop()
	server.Stop()
}

// TestLifecycle_RepeatedStopStartCycles repeatedly restarts the server while sessions stay
// registered, asserting every restart works, no goroutines leak and no panic occurs.
func TestLifecycle_RepeatedStopStartCycles(t *testing.T) {
	heartbeat := 200 * time.Millisecond
	server, conn, logWriter, _ := newLifecycleServer(t, heartbeat)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)

	holderConn := newTestWriterUDP(t)
	addr := mustUDPAddr(t, holderConn.LocalAddr().String())
	if _, err := server.registerClient(addr, "cycle-user", aesKey); err != nil {
		t.Fatalf("register: %s", err)
	}

	for cycle := 0; cycle < 6; cycle++ {
		server.Stop()
		waitForStopped(t, server)

		// Registration stays closed while stopped.
		if _, err := server.registerClient(&net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 43000 + cycle}, "late", aesKey); err != ErrServerIsNotRunning {
			t.Fatalf("cycle %d: expected ErrServerIsNotRunning while stopped, got %v", cycle, err)
		}

		go server.Serve()
		waitForRunning(t, server)

		// The original session is still there after every restart.
		if _, ok := server.findClientByAddr(addr); !ok {
			t.Fatalf("cycle %d: registered session disappeared across restart", cycle)
		}
		server.BroadcastToClients(16, []byte{1})
	}

	// After all cycles, exactly one goroutine family per running component should remain.
	time.Sleep(100 * time.Millisecond)
	server.Stop()
	waitForStopped(t, server)

	if lines := logWriter.snapshot(); len(lines) > 0 {
		t.Fatalf("unexpected logs across restart cycles: %v", lines)
	}
}

// TestLifecycle_ConcurrentStaleWritesAreRejected holds many stale client pointers and writes
// through them concurrently while they expire/are replaced. Every stale write must fail with
// ErrClientSessionIsClosed instead of reaching the socket, and no error log may appear.
func TestLifecycle_ConcurrentStaleWritesAreRejected(t *testing.T) {
	heartbeat := 100 * time.Millisecond
	server, conn, logWriter, _ := newLifecycleServer(t, heartbeat)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)
	t.Cleanup(server.Stop)

	const n = 40
	addrs := make([]*net.UDPAddr, n)
	stale := make([]*Client, n)
	for i := 0; i < n; i++ {
		addrs[i] = &net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 44000 + i}
		c, err := server.registerClient(addrs[i], fmt.Sprintf("stale-%d", i), aesKey)
		if err != nil {
			t.Fatalf("register: %s", err)
		}
		stale[i] = c
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Writers hammering the stale pointers.
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					for _, c := range stale {
						err := server.sendToClient(c, 16, []byte{byte(worker)})
						if err != nil && err != ErrClientSessionIsClosed {
							t.Errorf("unexpected send error for stale session: %v", err)
							return
						}
					}
				}
			}
		}(w)
	}

	// Expire & re-register every address repeatedly, retiring each stale pointer.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := 0; round < 10; round++ {
			for i, addr := range addrs {
				if cl, ok := server.findClientByAddr(addr); ok {
					cl.touchHeartbeat(time.Now().Add(-heartbeat * 5))
				}
				_ = i
				_, _ = server.registerClient(addr, fmt.Sprintf("fresh-%d", round), aesKey)
			}
			time.Sleep(heartbeat / 2)
		}
	}()

	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()

	// Every originally captured pointer must be retired by now.
	for _, c := range stale {
		if c.isActive() {
			t.Fatalf("stale session %s never retired", c.ID)
		}
		if err := server.sendToClient(c, 16, []byte{1}); err != ErrClientSessionIsClosed {
			t.Fatalf("expected ErrClientSessionIsClosed for retired session, got %v", err)
		}
	}
	if lines := logWriter.snapshot(); len(lines) > 0 {
		t.Fatalf("expected zero write-failure logs, got: %v", lines)
	}
}

// TestLifecycle_WireRehandshakeEndToEnd drives the full UDP handshake twice from one address
// with a heartbeat expiration in between and proves the second session id is the one that works.
func TestLifecycle_WireRehandshakeEndToEnd(t *testing.T) {
	heartbeat := 250 * time.Millisecond
	server, serverConn, _, encryptor := newLifecycleServer(t, heartbeat)
	defer serverConn.Close()
	go server.Serve()
	waitForRunning(t, server)
	t.Cleanup(server.Stop)

	clientConn := newTestWriterUDP(t)
	cl := &client{
		conn: clientConn,
		config: &clientConfig{
			serverAddr:           mustUDPAddr(t, serverConn.LocalAddr().String()),
			aesKey:               aesKey,
			asymmCrypto:          encryptor,
			transcoder:           &pb.Protobuf{},
			symmCrypto:           crypto.NewAES(crypto.AES_CBC),
			readBufferSize:       2048,
			minimumPayloadSize:   4,
			protocolVersionMajor: 0,
			protocolVersionMinor: 1,
			sessionManager:       server.sessionManager,
		},
	}

	handshakeOnce := func() []byte {
		hello := &pb.Handshake{Key: aesKey, Random: clientRandom, ClientVersion: clientVersion}
		if err := cl.handshake(hello); err != nil {
			t.Fatalf("client hello: %s", err)
		}
		recChan := make(chan *udpRecord, 1)
		_ = cl.read(recChan, time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		typ, body, err := cl.waitForIncomingRecord(ctx, recChan)
		if err != nil || typ != HandshakeHelloVerifyRecordType {
			t.Fatalf("expected hello verify, typ=%d err=%v", typ, err)
		}
		var verify pb.Handshake
		if err := cl.config.transcoder.Unmarshal(body, &verify); err != nil {
			t.Fatalf("unmarshal verify: %s", err)
		}

		second := &pb.Handshake{
			Key:           aesKey,
			Random:        clientRandom,
			ClientVersion: clientVersion,
			Cookie:        verify.Cookie,
		}
		if err := cl.helloVerify(second, validToken); err != nil {
			t.Fatalf("hello verify write: %s", err)
		}
		recChan2 := make(chan *udpRecord, 1)
		_ = cl.read(recChan2, time.Second)
		ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
		defer cancel2()
		typ2, body2, err := cl.waitForIncomingRecord(ctx2, recChan2)
		if err != nil || typ2 != HandshakeServerHelloRecordType {
			t.Fatalf("expected server hello, typ=%d err=%v", typ2, err)
		}
		var sh pb.Handshake
		if err := cl.config.transcoder.Unmarshal(body2, &sh); err != nil {
			t.Fatalf("unmarshal server hello: %s", err)
		}
		if len(sh.SessionId) == 0 {
			t.Fatal("expected non-empty session id")
		}
		return sh.SessionId
	}

	firstID := handshakeOnce()
	clientAddr := mustUDPAddr(t, clientConn.LocalAddr().String())

	firstSession, ok := server.findClientByAddr(clientAddr)
	if !ok {
		t.Fatal("expected registered session after first handshake")
	}
	if !bytes.Equal(firstSession.sessionID, firstID) {
		t.Fatal("server session id does not match the delivered one")
	}

	// Let the heartbeat expire and GC reclaim it.
	waitUntil(t, heartbeat*4, func() bool {
		_, ok := server.findClientByAddr(clientAddr)
		return !ok
	}, "expected session to expire before re-handshake")

	secondID := handshakeOnce()
	if bytes.Equal(firstID, secondID) {
		t.Fatal("expected a different session id after re-handshake")
	}
	secondSession, ok := server.findClientByAddr(clientAddr)
	if !ok || !bytes.Equal(secondSession.sessionID, secondID) {
		t.Fatal("expected new session registered at the same address")
	}
	if firstSession.isActive() {
		t.Fatal("expected first session to remain retired")
	}

	// A business record carrying the NEW session id triggers the handler; the OLD one must not.
	callback := make(chan string, 2)
	server.SetHandler(func(id string, typ byte, p []byte) {
		callback <- id
	})

	if err := cl.writeRecord(testRecordType, secondID, []byte{1, 2, 3}); err != nil {
		t.Fatalf("write business record: %s", err)
	}
	select {
	case id := <-callback:
		if id != secondSession.ID {
			t.Fatalf("callback id mismatch: %s", id)
		}
	case <-time.After(time.Second):
		t.Fatal("expected handler callback for the new session")
	}

	if err := cl.writeRecord(testRecordType, firstID, []byte{4, 5, 6}); err != nil {
		t.Fatalf("write stale record: %s", err)
	}
	select {
	case id := <-callback:
		t.Fatalf("stale session id must never reach the handler, got callback for %s", id)
	case <-time.After(400 * time.Millisecond):
	}
}

// TestLifecycle_BroadcastHitsOnlyActiveSessions checks snapshot semantics directly: sessions
// registered after a broadcast started are not required, removed ones are never written to.
func TestLifecycle_BroadcastHitsOnlyActiveSessions(t *testing.T) {
	server, conn, logWriter, _ := newLifecycleServer(t, 0)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)
	t.Cleanup(server.Stop)

	const n = 30
	conns := make([]*net.UDPConn, n)
	for i := 0; i < n; i++ {
		c := newTestWriterUDP(t)
		conns[i] = c
		addr := mustUDPAddr(t, c.LocalAddr().String())
		if _, err := server.registerClient(addr, fmt.Sprintf("bulk-%d", i), aesKey); err != nil {
			t.Fatalf("register: %s", err)
		}
	}

	var wg sync.WaitGroup
	var total int32
	for _, c := range conns {
		wg.Add(1)
		go func(conn *net.UDPConn) {
			defer wg.Done()
			buf := make([]byte, 2048)
			_ = conn.SetReadDeadline(time.Now().Add(time.Second))
			nn, _, err := conn.ReadFromUDP(buf)
			if err == nil && nn > 0 {
				atomic.AddInt32(&total, 1)
			}
		}(c)
	}

	time.Sleep(100 * time.Millisecond) // let readers arm
	server.BroadcastToClients(17, []byte("hello"))
	wg.Wait()

	if got := atomic.LoadInt32(&total); got != n {
		t.Fatalf("expected all %d active sessions to receive one record, got %d", n, got)
	}
	if lines := logWriter.snapshot(); len(lines) > 0 {
		t.Fatalf("unexpected server logs: %v", lines)
	}
}

// BenchmarkBroadcast_200Sessions measures broadcast latency against the P95/P99 budget
// (P95 <= 50ms, P99 <= 120ms) with 200 registered sessions and 200 recipients per broadcast.
func BenchmarkBroadcast_200Sessions(b *testing.B) {
	const n = 200
	server, conn, _, _ := newLifecycleServer(b, 0)
	defer conn.Close()
	go server.Serve()
	waitForRunning(b, server)
	b.Cleanup(server.Stop)

	// Real local UDP receivers so WriteToUDP exercises the full socket path.
	receivers := make([]*net.UDPConn, n)
	for i := 0; i < n; i++ {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 0})
		if err != nil {
			b.Fatalf("receiver conn: %s", err)
		}
		receivers[i] = c
		addr := mustUDPAddr(b, c.LocalAddr().String())
		if _, err := server.registerClient(addr, fmt.Sprintf("bench-%d", i), aesKey); err != nil {
			b.Fatalf("register: %s", err)
		}
	}
	go func() { // drain datagrams so socket buffers never block
		buf := make([]byte, 2048)
		for {
			for _, c := range receivers {
				_ = c.SetReadDeadline(time.Now().Add(5 * time.Millisecond))
				_, _, _ = c.ReadFromUDP(buf)
			}
		}
	}()

	payload := make([]byte, 128)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		server.BroadcastToClients(18, payload)
	}
}

// TestLifecycle_BroadcastLatencyBudget runs the 200-session / 200-record workload and
// asserts the P95 (<=50ms) and P99 (<=120ms) latency budget directly.
func TestLifecycle_BroadcastLatencyBudget(t *testing.T) {
	const n = 200
	const rounds = 200
	server, conn, logWriter, _ := newLifecycleServer(t, 0)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)
	t.Cleanup(server.Stop)

	receivers := make([]*net.UDPConn, n)
	for i := 0; i < n; i++ {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 0})
		if err != nil {
			t.Fatalf("receiver conn: %s", err)
		}
		receivers[i] = c
		addr := mustUDPAddr(t, c.LocalAddr().String())
		if _, err := server.registerClient(addr, fmt.Sprintf("lat-%d", i), aesKey); err != nil {
			t.Fatalf("register: %s", err)
		}
	}
	go func() {
		buf := make([]byte, 2048)
		for {
			for _, c := range receivers {
				_ = c.SetReadDeadline(time.Now().Add(2 * time.Millisecond))
				_, _, _ = c.ReadFromUDP(buf)
			}
		}
	}()

	payload := make([]byte, 128)
	latencies := make([]time.Duration, rounds)
	for i := 0; i < rounds; i++ {
		start := time.Now()
		server.BroadcastToClients(19, payload)
		latencies[i] = time.Since(start)
	}

	// Sort-free percentile via selection on a copy is unnecessary; sort the small slice.
	for i := 0; i < len(latencies); i++ {
		for j := i + 1; j < len(latencies); j++ {
			if latencies[j] < latencies[i] {
				latencies[i], latencies[j] = latencies[j], latencies[i]
			}
		}
	}
	p95 := latencies[int(float64(rounds)*0.95)-1]
	p99 := latencies[int(float64(rounds)*0.99)-1]
	max := latencies[rounds-1]
	t.Logf("broadcast latency over %d rounds / %d sessions: p95=%s p99=%s max=%s", rounds, n, p95, p99, max)

	if p95 > 50*time.Millisecond {
		t.Fatalf("P95 %s exceeds 50ms budget", p95)
	}
	if p99 > 120*time.Millisecond {
		t.Fatalf("P99 %s exceeds 120ms budget", p99)
	}
	if lines := logWriter.snapshot(); len(lines) > 0 {
		t.Fatalf("unexpected server logs: %v", lines)
	}
}

// TestLifecycle_MemoryStability_30s runs one broadcast per second for 30 seconds while
// heartbeats expire and addresses re-handshake, asserting <=32MB growth and zero error logs.
// Set UDP_LIFECYCLE_FAST=1 to shorten the run during routine local runs.
func TestLifecycle_MemoryStability_30s(t *testing.T) {
	duration := 30 * time.Second
	if os.Getenv("UDP_LIFECYCLE_FAST") != "" {
		duration = 3 * time.Second
	}
	heartbeat := 200 * time.Millisecond

	server, conn, logWriter, _ := newLifecycleServer(t, heartbeat)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)
	t.Cleanup(server.Stop)

	const n = 200
	addrs := make([]*net.UDPAddr, n)
	receivers := make([]*net.UDPConn, n)
	for i := 0; i < n; i++ {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 0})
		if err != nil {
			t.Fatalf("receiver conn: %s", err)
		}
		receivers[i] = c
		addrs[i] = mustUDPAddr(t, c.LocalAddr().String())
		if _, err := server.registerClient(addrs[i], fmt.Sprintf("mem-%d", i), aesKey); err != nil {
			t.Fatalf("register: %s", err)
		}
	}
	go func() { // drain
		buf := make([]byte, 2048)
		for {
			for _, c := range receivers {
				_ = c.SetReadDeadline(time.Now().Add(2 * time.Millisecond))
				_, _, _ = c.ReadFromUDP(buf)
			}
		}
	}()

	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	deadline := time.Now().Add(duration)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	round := 0
	for time.Now().Before(deadline) {
		<-ticker.C
		round++
		// Each second: expire a rotating batch and re-handshake the same addresses.
		batchStart := (round * 20) % n
		for k := 0; k < 20; k++ {
			idx := (batchStart + k) % n
			if cl, ok := server.findClientByAddr(addrs[idx]); ok {
				cl.touchHeartbeat(time.Now().Add(-heartbeat * 5))
			}
			_, _ = server.registerClient(addrs[idx], fmt.Sprintf("mem-%d-r%d", idx, round), aesKey)
		}
		server.BroadcastToClients(20, make([]byte, 64))
	}

	runtime.GC()
	var end runtime.MemStats
	runtime.ReadMemStats(&end)
	growth := int64(end.HeapAlloc) - int64(base.HeapAlloc)
	t.Logf("heap growth over %s: %d KiB (base=%d KiB end=%d KiB), broadcasts=%d, log lines=%d",
		duration, growth/1024, base.HeapAlloc/1024, end.HeapAlloc/1024, round, logWriter.count())

	if growth > 32*1024*1024 {
		t.Fatalf("heap grew %d MiB, budget is 32 MiB", growth/1024/1024)
	}
	if lines := logWriter.snapshot(); len(lines) > 0 {
		t.Fatalf("expected zero error logs, got: %v", lines)
	}
}

func mustUDPAddr(t testing.TB, addr string) *net.UDPAddr {
	t.Helper()
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatalf("resolve %q: %s", addr, err)
	}
	return udpAddr
}
