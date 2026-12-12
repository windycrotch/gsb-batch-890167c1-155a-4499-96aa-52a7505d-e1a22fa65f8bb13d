package handlers

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
)

// TestViewerCountConverges verifies through the real panel websocket: the
// pushed count equals the number of live signaling connections and reflects
// both joins and disconnects within 2s.
func TestViewerCountConverges(t *testing.T) {
	resetLifecycle(t, 30*time.Second)
	ts := startHandlerTestServer(t)

	uuid := "viewer-count-" + strings.ReplaceAll(time.Now().Format("150405.000000"), ".", "")
	resp, err := http.Get(ts.httpURL("/room/" + uuid))
	if err != nil {
		t.Fatalf("room page: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	viewer := newCountReader(dialHandlerWS(t, ts.wsURL("/room/"+uuid+"/viewer/websocket")))
	viewer.waitForCount(t, 0, 3*time.Second)

	const n = 5
	sigs := make([]*websocket.Conn, n)
	for i := 0; i < n; i++ {
		sigs[i] = dialHandlerWS(t, ts.wsURL("/room/"+uuid+"/websocket"))
		newTextRecorder(sigs[i]) // drain signaling offers/candidates
	}

	// Joins must be reflected within the 2s requirement.
	viewer.waitForCount(t, n, 2*time.Second)

	// Disconnect all members; the panel must converge back to 0 within 2s.
	for _, c := range sigs {
		_ = c.Close()
	}
	viewer.waitForCount(t, 0, 2*time.Second)
}
