package chat

import (
	"context"
	"sync"
	"time"

	"github.com/fasthttp/websocket"
)

const (
	// SendBufferSize is the per-client outbound queue. A full queue means the
	// consumer is too slow; the client is evicted instead of blocking the
	// broadcast or any other member.
	SendBufferSize = 256

	// ShutdownCloseWait bounds the time spent writing the close notice to a
	// single client during graceful shutdown.
	ShutdownCloseWait = 2 * time.Second
)

// Hub is the authoritative registry of chat clients for one room.
//
// All registry state is guarded by mu. Broadcast snapshots the client set and
// enqueues each message with a non-blocking send, so one slow consumer can
// never block delivery to the rest of the room. Client send channels are
// closed exactly once (via Client.shutdown, serialized by Client.sendMu), so
// concurrent unregister/broadcast/shutdown can never panic with a send on a
// closed channel or close a channel twice.
type Hub struct {
	mu      sync.RWMutex
	clients map[*Client]struct{}

	done     chan struct{}
	closeOne sync.Once
}

// NewHub creates an empty hub. Call Run (or Close) to manage its lifetime;
// the mutex-based API does not require a dedicated event-loop goroutine, but
// Run is kept for the original wiring (`go hub.Run()`).
func NewHub() *Hub {
	return &Hub{
		clients: make(map[*Client]struct{}),
		done:    make(chan struct{}),
	}
}

// Run blocks until the hub is closed.
func (h *Hub) Run() {
	<-h.done
}

// Close marks the hub as stopped and wakes Run. It is idempotent.
func (h *Hub) Close() {
	h.closeOne.Do(func() { close(h.done) })
}

// Stopped reports whether Close has been called.
func (h *Hub) Stopped() bool {
	select {
	case <-h.done:
		return true
	default:
		return false
	}
}

// Register adds a client. It returns false when the hub is already stopped
// (room reclaimed or process shutting down); the caller must reject the
// connection with an explicit close notice.
func (h *Hub) Register(c *Client) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.Stopped() {
		return false
	}
	h.clients[c] = struct{}{}
	return true
}

// Unregister removes a client and releases its send channel. It is safe to
// call concurrently with Broadcast and multiple times for the same client.
func (h *Hub) Unregister(c *Client) {
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
	c.shutdown()
}

// ClientCount returns the number of currently registered clients.
func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// Clients returns a snapshot of the registered clients.
func (h *Hub) Clients() []*Client {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]*Client, 0, len(h.clients))
	for c := range h.clients {
		out = append(out, c)
	}
	return out
}

// Broadcast delivers one message to every client that is currently registered
// and has room in its outbound queue.
//
// Delivery is a single frame per call (no newline coalescing), so each
// broadcast corresponds to exactly one websocket text frame per recipient.
// A client whose queue is full is treated as a slow consumer: it is evicted
// and its connection closed, while all other clients receive the message.
func (h *Hub) Broadcast(message []byte) {
	clients := h.Clients()
	for _, c := range clients {
		if c.enqueue(message) {
			continue
		}
		// The client may have been unregistered and shut down concurrently
		// with this snapshot; its own teardown already closed the socket.
		if c.isClosed() {
			continue
		}
		// Queue full: genuine slow consumer — evict it without blocking
		// delivery to any other client.
		h.evictSlowConsumer(c)
	}
}

func (h *Hub) evictSlowConsumer(c *Client) {
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()

	// Stop the write pump and tear down the socket. The read pump will observe
	// the closed connection and call Unregister, which is a no-op for the map
	// and an idempotent shutdown for the client.
	c.shutdown()
	if c.Conn != nil {
		_ = c.Conn.Close()
	}
}

// ShutdownNotice sends an explicit websocket close frame to every connected
// client, closes their outbound channels and waits briefly for writer pumps
// to exit. It is used during graceful process shutdown so members receive a
// clear close notification instead of a silent TCP reset.
func (h *Hub) ShutdownNotice(ctx context.Context, closeCode int, reason string) {
	h.Close()

	clients := h.Clients()
	closePayload := websocket.FormatCloseMessage(closeCode, reason)
	deadline := time.Now().Add(ShutdownCloseWait)
	for _, c := range clients {
		if c.Conn != nil {
			// WriteControl serializes with the write pump via the conn's own
			// write mutex and is safe to invoke concurrently with data writes.
			_ = c.Conn.WriteControl(websocket.CloseMessage, closePayload, deadline)
		}
		c.shutdown()
		if c.Conn != nil {
			_ = c.Conn.Close()
		}
	}

	// Give writer pumps a moment to observe the closed Send channel / socket.
	// Each client exposes its own writeDone channel, captured under the
	// registry lock when the client was registered, so this wait can never
	// race with a concurrently starting writePump (unlike a sync.WaitGroup).
	for _, c := range clients {
		if c.writeDone == nil {
			continue
		}
		select {
		case <-c.writeDone:
		case <-ctx.Done():
			return
		case <-time.After(ShutdownCloseWait):
			return
		}
	}
}
