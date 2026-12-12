package handlers

import (
	"fmt"
	"time"

	w "v/pkg/webrtc"

	"github.com/gofiber/websocket/v2"
)

// viewerPushInterval is the fallback refresh interval. Membership changes are
// pushed immediately via Peers subscriptions; the ticker guarantees
// convergence even if a notification is dropped because the panel loop was
// busy writing the previous value. Together with immediate add/remove
// accounting, a disconnect is reflected well within the 2s budget.
const viewerPushInterval = 500 * time.Millisecond

// viewerWriteWait bounds a single count frame write so a stalled panel client
// cannot pin the push loop.
const viewerWriteWait = 2 * time.Second

// runViewerCount streams the authoritative signaling-connection count for p to
// a viewer-panel websocket. It also registers the connection in viewers so
// graceful shutdown can deliver an explicit close frame.
func runViewerCount(c *websocket.Conn, p *w.Peers, viewers *w.ConnSet) {
	unregisterView := viewers.Add(c)
	defer unregisterView()

	id, counts := p.SubscribeCount(1)
	defer p.UnsubscribeCount(id)

	// The panel is server→client only, but a reader goroutine is required to
	// notice client disconnects promptly and to unblock when shutdown closes
	// the socket.
	readerDone := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer close(done)
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}()
	// On exit: close the socket first (unblocking the reader), then wait for the
	// reader to finish. fasthttp recycles its hijacked connection wrapper as
	// soon as the handler returns, so no goroutine may touch c afterwards.
	defer func() {
		_ = c.Close()
		<-readerDone
	}()

	ticker := time.NewTicker(viewerPushInterval)
	defer ticker.Stop()

	push := func(n int) bool {
		_ = c.SetWriteDeadline(time.Now().Add(viewerWriteWait))
		if err := c.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf("%d", n))); err != nil {
			return false
		}
		return true
	}

	// Send the current count immediately on connect.
	if !push(p.Count()) {
		return
	}

	for {
		select {
		case <-done:
			return
		case n, ok := <-counts:
			if !ok {
				return
			}
			if !push(n) {
				return
			}
		case <-ticker.C:
			if !push(p.Count()) {
				return
			}
		}
	}
}

// rejectDuringShutdown sends an explicit going-away close frame to a connection
// that arrived after shutdown began and then closes it.
func rejectDuringShutdown(c *websocket.Conn) {
	_ = c.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(w.CloseGoingAway, w.ShutdownReason),
		time.Now().Add(time.Second),
	)
	_ = c.Close()
}
