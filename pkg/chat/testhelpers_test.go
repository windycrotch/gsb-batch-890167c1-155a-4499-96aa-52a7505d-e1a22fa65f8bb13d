package chat

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
)

// wsURL converts an httptest http(s) URL into a ws(s) URL for the given path.
func wsURL(srv *httptest.Server, path string) string {
	u := srv.URL + path
	u = strings.Replace(u, "https://", "wss://", 1)
	u = strings.Replace(u, "http://", "ws://", 1)
	return u
}

// newTestHub creates a hub whose cleanup sends a shutdown notice.
func newTestHub(t *testing.T) *Hub {
	t.Helper()
	h := NewHub()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		h.ShutdownNotice(ctx, websocket.CloseGoingAway, "test cleanup")
	})
	return h
}

// startChatServer starts a real net/http + websocket server wired to h via the
// production PeerChatConn entrypoint.
func startChatServer(t *testing.T, h *Hub) *httptest.Server {
	t.Helper()
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	mux := http.NewServeMux()
	mux.HandleFunc("/chat", func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		PeerChatConn(c, h)
	})
	return newTestServer(t, mux)
}

// newTestServer starts an httptest server with the given handler and closes it
// at test cleanup.
func newTestServer(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

var testDialer = websocket.Dialer{HandshakeTimeout: 5 * time.Second}

// dialChat opens a websocket client to url. The connection is closed at test
// cleanup; tests may close it earlier (double close is harmless).
func dialChat(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	c, resp, err := testDialer.Dial(url, http.Header{})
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

// msgRecorder reads every text frame from a websocket into an ordered slice.
type msgRecorder struct {
	conn  *websocket.Conn
	mu    sync.Mutex
	msgs  []string
	err   error
	errCh chan error
}

func newRecorder(c *websocket.Conn) *msgRecorder {
	r := &msgRecorder{errCh: make(chan error, 1)}
	go func() {
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				r.mu.Lock()
				r.err = err
				r.mu.Unlock()
				select {
				case r.errCh <- err:
				default:
				}
				return
			}
			r.mu.Lock()
			r.msgs = append(r.msgs, string(data))
			r.mu.Unlock()
		}
	}()
	return r
}

func (r *msgRecorder) Messages() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.msgs))
	copy(out, r.msgs)
	return out
}

func (r *msgRecorder) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.msgs)
}

// waitCount blocks until the recorder has at least want messages or the
// deadline passes; it fails the test on timeout or early connection error.
func (r *msgRecorder) waitCount(t *testing.T, want int, timeout time.Duration) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if r.Count() >= want {
			return r.Messages()
		}
		select {
		case err := <-r.errCh:
			t.Fatalf("recorder connection ended after %d messages: %v", r.Count(), err)
		default:
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d messages (got %d): %v", want, r.Count(), r.Messages())
	return nil
}

// waitHubCount polls h.ClientCount until it equals want.
func waitHubCount(t *testing.T, h *Hub, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last int
	for time.Now().Before(deadline) {
		last = h.ClientCount()
		if last == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("hub client count = %d, want %d", last, want)
}

// stackFrameCount returns how many goroutine stacks contain needle.
func stackFrameCount(needle string) int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), needle)
}

// waitStackGone polls until no goroutine stack contains needle.
func waitStackGone(t *testing.T, needle string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if stackFrameCount(needle) == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	t.Fatalf("goroutines matching %q still present:\n%s", needle, string(buf[:n]))
}
