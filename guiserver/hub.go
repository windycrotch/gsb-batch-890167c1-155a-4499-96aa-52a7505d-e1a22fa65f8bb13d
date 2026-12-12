package guiserver

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// wsClient is one connected browser/page. Each connection has its own outbound
// queue and writer goroutine so that a slow or failed connection can never
// block the session runner or any other connection.
type wsClient struct {
	conn *websocket.Conn
	send chan []byte
	done chan struct{}

	closeOnce sync.Once
}

func newWSClient(conn *websocket.Conn, queueSize int) *wsClient {
	return &wsClient{
		conn: conn,
		send: make(chan []byte, queueSize),
		done: make(chan struct{}),
	}
}

// close tears down the client. It is idempotent and safe to call from any
// goroutine; closing done unblocks an attach replay send or a pump select.
func (c *wsClient) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		_ = c.conn.Close()
	})
}

// publish serializes a message, appends it to the session event log and fans
// it out to every connected client. The whole operation is serialized by
// Manager.mu together with attach(), so a newly connected client's replay is
// gap-free and ordered before any live event.
func (m *Manager) publish(s *Session, msg *Message) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Sequence assignment and serialization happen under the same lock as
	// fan-out/attach so wire order equals publication order.
	s.nextSeq++
	msg.Seq = s.nextSeq
	payload, err := json.Marshal(msg)
	if err != nil {
		// All message fields are JSON-safe; this is unreachable in practice.
		return
	}
	s.events = append(s.events, payload)

	for c := range m.clients {
		select {
		case c.send <- payload:
		default:
			// The per-connection queue is full (a stalled/dead peer). Drop
			// this client rather than blocking all publishers and the other
			// connections. Its next connection replays the full session.
			c.close()
		}
	}
}

// attach registers a client and replays the current session's complete event
// log into its queue before any live event can be delivered. Replay bytes are
// enqueued in order into the client's FIFO channel, so the client observes
// replay followed by live events with no reordering or gap.
func (m *Manager) attach(c *wsClient) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var replay [][]byte
	if s := m.current; s != nil {
		replay = append([][]byte(nil), s.events...)
	}

	m.clients[c] = struct{}{}
	for _, payload := range replay {
		select {
		case c.send <- payload:
		case <-c.done:
			// The client went away while replaying; pump cleanup removes it.
			return
		}
	}
}

// removeClient unregisters a client after its pumps have exited.
func (m *Manager) removeClient(c *wsClient) {
	m.mu.Lock()
	delete(m.clients, c)
	m.mu.Unlock()
}

// clientCount returns the number of currently registered connections.
func (m *Manager) clientCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.clients)
}

// ClientCount returns the number of currently registered WebSocket
// connections (used by tests and operational monitoring).
func (m *Manager) ClientCount() int { return m.clientCount() }

// writePump drains the outbound queue and writes frames to the WebSocket.
// A write error or write deadline terminates the connection and triggers
// cleanup; it never affects other clients.
func (c *wsClient) writePump(m *Manager) {
	defer c.cleanup(m)

	for {
		select {
		case payload, ok := <-c.send:
			if !ok {
				return
			}
			_ = c.conn.SetWriteDeadline(time.Now().Add(m.WriteTimeout()))
			if err := c.conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		case <-c.done:
			return
		}
	}
}

// readPump reads from the connection solely to detect peer closure and to let
// the websocket library answer control frames. Incoming application messages
// are not part of this protocol.
func (c *wsClient) readPump(m *Manager) {
	defer c.cleanup(m)

	c.conn.SetReadLimit(1 << 20)
	for {
		if _, _, err := c.conn.ReadMessage(); err != nil {
			return
		}
	}
}

// cleanup is invoked once by either pump and performs idempotent teardown.
func (c *wsClient) cleanup(m *Manager) {
	c.close()
	m.removeClient(c)
}
