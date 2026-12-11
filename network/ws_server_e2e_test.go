package network

import (
	"bytes"
	"github.com/gorilla/websocket"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// e2eAgent mimics how the connector tracks a live connection: the registry
// counter increments at NewAgent time and OnClose is the single cleanup point.
type e2eAgent struct {
	conn    *WSConn
	counter *int32
	onClose int32
}

func (a *e2eAgent) Run() {
	buf := bytes.NewBuffer(make([]byte, 0, 1024))
	for {
		buf.Reset()
		if err := a.conn.ReadMsg(buf); err != nil {
			return
		}
	}
}

func (a *e2eAgent) OnClose() {
	// Mirrors SessionMap.DelSession: exactly one decrement per connection.
	if atomic.CompareAndSwapInt32(&a.onClose, 0, 1) {
		atomic.AddInt32(a.counter, -1)
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func TestWSServerLifecycleAndBoundedShutdown(t *testing.T) {
	addr := freePort(t)
	var (
		mu      sync.Mutex
		agents  = map[*e2eAgent]struct{}{}
		counter int32
	)
	// HTTPTimeout is kept long (30s) so the http.Server read/write deadlines
	// never fire during the test and idle sockets behave like plain loopback
	// websockets (verified stable independently).
	server := &WSServer{
		Addr:        addr,
		MaxConnNum:  500,
		MaxMsgLen:   4096,
		HTTPTimeout: 30 * time.Second,
		NewAgent: func(conn *WSConn) Agent {
			a := &e2eAgent{conn: conn, counter: &counter}
			mu.Lock()
			agents[a] = struct{}{}
			mu.Unlock()
			atomic.AddInt32(&counter, 1)
			return a
		},
	}
	server.Start()
	time.Sleep(100 * time.Millisecond)

	dial := func() *websocket.Conn {
		c, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/", nil)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		return c
	}

	// waitFor polls until the counter reaches an exact value. Valid because,
	// within the test window, no socket dies except ones the test closes
	// itself, so each target count is deterministic.
	waitFor := func(want int32, what string) {
		t.Helper()
		dl := time.Now().Add(3 * time.Second)
		for time.Now().Before(dl) {
			if atomic.LoadInt32(&counter) == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("%s: counter = %d, want %d", what, atomic.LoadInt32(&counter), want)
	}

	const n = 100
	residents := make([]*websocket.Conn, n)
	for i := 0; i < n; i++ {
		residents[i] = dial()
	}
	waitFor(n, "after initial connect")

	// Churn: strictly one transient connection at a time, fully opened and
	// fully closed before the next, so the resident count stays the baseline.
	for cycle := 0; cycle < 20; cycle++ {
		tr := dial()
		waitFor(n+1, "transient opened")
		tr.Close()
		waitFor(n, "transient closed")
	}
	if got := atomic.LoadInt32(&counter); got != n {
		t.Fatalf("counter after churn = %d, want stable %d", got, n)
	}

	// Drop half the residents: bookkeeping tracks reality exactly.
	for i := 0; i < n/2; i++ {
		residents[i].Close()
	}
	waitFor(n/2, "after resident disconnects")

	// Shutdown must close everything inside the 3s budget.
	start := time.Now()
	server.Close()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("shutdown took %v, exceeds 3s budget", elapsed)
	}

	// Every agent observes exactly one OnClose (idempotent cleanup), and the
	// counter reaches zero with no residue.
	dl := time.Now().Add(2 * time.Second)
	for time.Now().Before(dl) && atomic.LoadInt32(&counter) != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := atomic.LoadInt32(&counter); got != 0 {
		t.Fatalf("counter after shutdown = %d, want 0", got)
	}
	mu.Lock()
	for a := range agents {
		if got := atomic.LoadInt32(&a.onClose); got != 1 {
			mu.Unlock()
			t.Fatalf("agent OnClose count = %d, want exactly 1", got)
		}
	}
	mu.Unlock()

	// After shutdown, new connections must be refused.
	if c, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/", nil); err == nil {
		c.Close()
		t.Fatal("new connection accepted after shutdown")
	}
}

type idleAgent struct {
	conn *WSConn
}

func (a *idleAgent) Run() {
	buf := bytes.NewBuffer(make([]byte, 0, 256))
	for {
		buf.Reset()
		if err := a.conn.ReadMsg(buf); err != nil {
			return
		}
	}
}
func (a *idleAgent) OnClose() {}

func TestWSServerIdempotentClose(t *testing.T) {
	addr := freePort(t)
	server := &WSServer{
		Addr:        addr,
		MaxConnNum:  10,
		MaxMsgLen:   4096,
		HTTPTimeout: 30 * time.Second,
		NewAgent: func(conn *WSConn) Agent {
			return &idleAgent{conn: conn}
		},
	}
	server.Start()
	time.Sleep(100 * time.Millisecond)

	c, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/", nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	_ = c

	done := make(chan struct{})
	go func() {
		server.Close()
		server.Close() // must be a no-op, not a panic or hang
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("double Close did not return in time")
	}
}
