package server

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	w "v/pkg/webrtc"

	"github.com/fasthttp/websocket"
)

// watchClose runs the single reader for a websocket, discarding data frames and
// reporting the terminal close code (or -1/-2 for abnormal/timeout).
func watchClose(c *websocket.Conn) <-chan int {
	ch := make(chan int, 1)
	go func() {
		for {
			_, _, err := c.ReadMessage()
			if err != nil {
				if ce, ok := err.(*websocket.CloseError); ok {
					ch <- ce.Code
					return
				}
				ch <- -1
				return
			}
		}
	}()
	return ch
}

func waitCloseCode(t *testing.T, ch <-chan int, want int, timeout time.Duration) {
	t.Helper()
	select {
	case code := <-ch:
		if code != want {
			t.Fatalf("close code = %d, want %d", code, want)
		}
	case <-time.After(timeout):
		t.Fatalf("did not receive close code %d within %v", want, timeout)
	}
}

// TestGracefulShutdownNotifiesMembers verifies that Shutdown stops accepting
// new connections, closes every connected member with an explicit 1001 close
// notice, drains leases/maps and returns within the 5s budget.
func TestGracefulShutdownNotifiesMembers(t *testing.T) {
	w.ResetForTest()
	t.Cleanup(w.ResetForTest)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()

	srv := New("127.0.0.1:0", "", "")
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenOn(ln) }()

	httpBase := "http://" + addr
	wsBase := "ws://" + addr

	// Wait for readiness.
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(8 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		resp, err := client.Get(httpBase + "/")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !ready {
		t.Fatal("server did not become ready")
	}

	uuid := "shutdown-" + strings.ReplaceAll(time.Now().Format("150405.000000"), ".", "")
	resp, err := client.Get(httpBase + "/room/" + uuid)
	if err != nil {
		t.Fatalf("create room: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	dial := func(path string) *websocket.Conn {
		d := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
		c, r, derr := d.Dial(wsBase+path, nil)
		if derr != nil {
			if r != nil {
				b, _ := io.ReadAll(r.Body)
				t.Fatalf("dial %s: %v (%s)", path, derr, string(b))
			}
			t.Fatalf("dial %s: %v", path, derr)
		}
		return c
	}

	chat1 := dial("/room/" + uuid + "/chat/websocket")
	chat2 := dial("/room/" + uuid + "/chat/websocket")
	viewer := dial("/room/" + uuid + "/viewer/websocket")
	sig := dial("/room/" + uuid + "/websocket")

	// One reader per connection drains data frames and captures the close.
	closeChat1 := watchClose(chat1)
	closeChat2 := watchClose(chat2)
	closeViewer := watchClose(viewer)
	closeSig := watchClose(sig)

	waitFor := func(cond func() bool, timeout time.Duration, msg string) {
		t.Helper()
		d := time.Now().Add(timeout)
		for time.Now().Before(d) {
			if cond() {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal(msg)
	}
	waitFor(func() bool { return w.TotalLeases() >= 4 }, 5*time.Second, "connections did not register")

	// Perform the coordinated shutdown with the production 5s budget.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown returned error: %v", err)
	}
	elapsed := time.Since(start)
	t.Logf("graceful shutdown took %v", elapsed)
	if elapsed > 5*time.Second {
		t.Fatalf("shutdown took %v, exceeding the 5s budget", elapsed)
	}

	// Every connected member must have received an explicit 1001 notice.
	waitCloseCode(t, closeChat1, websocket.CloseGoingAway, 3*time.Second)
	waitCloseCode(t, closeChat2, websocket.CloseGoingAway, 3*time.Second)
	waitCloseCode(t, closeViewer, websocket.CloseGoingAway, 3*time.Second)
	waitCloseCode(t, closeSig, websocket.CloseGoingAway, 3*time.Second)

	// Registry must be empty and the shutdown flag latched.
	if w.RoomCount() != 0 || w.StreamCount() != 0 {
		t.Fatalf("maps not cleared: rooms=%d streams=%d", w.RoomCount(), w.StreamCount())
	}
	if w.TotalLeases() != 0 {
		t.Fatalf("leases remain: %d", w.TotalLeases())
	}
	if !w.ShuttingDown() {
		t.Fatal("shuttingDown flag not set")
	}

	// New connections must be refused after shutdown (listener closed).
	d := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	if c, r, err := d.Dial(wsBase+"/room/"+uuid+"/chat/websocket", nil); err == nil {
		_ = c.Close()
		if r != nil {
			_ = r.Body.Close()
		}
		t.Fatal("new websocket connection accepted after shutdown")
	}

	// Listen must have returned.
	select {
	case err := <-serveErr:
		if err != nil && !strings.Contains(err.Error(), "closed") {
			t.Logf("ListenOn returned: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serving did not return after shutdown")
	}
}
