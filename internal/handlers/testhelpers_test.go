package handlers

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	w "v/pkg/webrtc"

	"github.com/fasthttp/websocket"
	"github.com/gofiber/fiber/v2"
)

// handlerTestServer runs the real fiber app on a random loopback port.
type handlerTestServer struct {
	app      *fiber.App
	listener net.Listener
	wsBase   string
	httpBase string
}

var handlerDialer = websocket.Dialer{HandshakeTimeout: 5 * time.Second}

func startHandlerTestServer(t *testing.T) *handlerTestServer {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve listener: %v", err)
	}
	app := NewQuietApp()
	serveErr := make(chan error, 1)
	go func() { serveErr <- app.Listener(ln) }()

	ts := &handlerTestServer{
		app:      app,
		listener: ln,
		wsBase:   "ws://" + ln.Addr().String(),
		httpBase: "http://" + ln.Addr().String(),
	}

	// Wait until the HTTP stack serves (templates are resolved from the repo
	// root via the upward search).
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(8 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		resp, err := client.Get(ts.httpBase + "/")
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
		t.Fatal("test server did not become ready")
	}

	t.Cleanup(func() {
		done := make(chan struct{})
		go func() {
			_ = app.Shutdown()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
		select {
		case err := <-serveErr:
			if err != nil {
				t.Logf("app.Listener returned: %v", err)
			}
		default:
		}
	})
	return ts
}

func (ts *handlerTestServer) wsURL(path string) string   { return ts.wsBase + path }
func (ts *handlerTestServer) httpURL(path string) string { return ts.httpBase + path }

// dialHandlerWS dials a websocket endpoint and closes it at cleanup.
func dialHandlerWS(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	c, resp, err := handlerDialer.Dial(url, nil)
	if err != nil {
		if resp != nil {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("dial %s failed: %v (response: %s)", url, err, string(body))
		}
		t.Fatalf("dial %s failed: %v", url, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// textRecorder is a simple ordered-frame recorder with a buffered channel.
type textRecorder struct {
	conn *websocket.Conn
	ch   chan string
}

func newTextRecorder(c *websocket.Conn) *textRecorder {
	r := &textRecorder{conn: c, ch: make(chan string, 1024)}
	go func() {
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			select {
			case r.ch <- string(data):
			default:
			}
		}
	}()
	return r
}

// drainText waits for at least want frames or fails.
func (r *textRecorder) drainText(t *testing.T, want int, timeout time.Duration) []string {
	t.Helper()
	out := make([]string, 0, want)
	deadline := time.Now().Add(timeout)
	for len(out) < want && time.Now().Before(deadline) {
		select {
		case msg := <-r.ch:
			out = append(out, msg)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if len(out) < want {
		t.Fatalf("text recorder got %d/%d frames", len(out), want)
	}
	return out
}

// countReader reads count frames and keeps the latest parsed integer.
type countReader struct {
	conn    *websocket.Conn
	latest  chan int
	lastErr error
	errCh   chan error
}

func newCountReader(c *websocket.Conn) *countReader {
	r := &countReader{latest: make(chan int, 64), errCh: make(chan error, 1)}
	go func() {
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				r.lastErr = err
				select {
				case r.errCh <- err:
				default:
				}
				return
			}
			var n int
			if _, err := fmt.Sscanf(string(data), "%d", &n); err == nil {
				select {
				case r.latest <- n:
				default:
					// Keep only the newest value: drain one stale slot.
					select {
					case <-r.latest:
					default:
					}
					select {
					case r.latest <- n:
					default:
					}
				}
			}
		}
	}()
	return r
}

// waitForCount polls the latest count value until want is observed or the
// deadline expires. It returns the observed sequence of values.
func (r *countReader) waitForCount(t *testing.T, want int, timeout time.Duration) []int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	seen := []int{}
	for time.Now().Before(deadline) {
		select {
		case n := <-r.latest:
			seen = append(seen, n)
			if n == want {
				return seen
			}
		case err := <-r.errCh:
			t.Fatalf("count websocket closed early: %v (seen=%v)", err, seen)
		case <-time.After(10 * time.Millisecond):
			// Also re-check via a non-blocking drain of any buffered value.
			select {
			case n := <-r.latest:
				seen = append(seen, n)
				if n == want {
					return seen
				}
			default:
			}
		}
	}
	t.Fatalf("count never reached %d within %v; seen=%v lastErr=%v", want, timeout, seen, r.lastErr)
	return nil
}

// resetLifecycle isolates a test from the global room registry.
func resetLifecycle(t *testing.T, idle time.Duration) {
	t.Helper()
	old := w.IdleTimeout
	w.IdleTimeout = idle
	w.ResetForTest()
	t.Cleanup(func() {
		w.ResetForTest()
		w.IdleTimeout = old
	})
}
