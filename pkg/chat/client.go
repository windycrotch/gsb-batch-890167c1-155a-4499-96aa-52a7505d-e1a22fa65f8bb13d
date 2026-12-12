package chat

import (
	"bytes"
	"log"
	"sync"
	"time"

	"github.com/fasthttp/websocket"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = (pongWait * 9) / 10
	maxMessageSize = 512
)

var (
	newline = []byte{'\n'}
	space   = []byte{' '}
)

// Client is one chat websocket connection.
//
// Send is the per-client outbound queue consumed by writePump. All sends to
// Send go through enqueue, which is serialized with shutdown by sendMu, so the
// channel is never sent to after it has been closed.
type Client struct {
	Hub  *Hub
	Conn *websocket.Conn
	Send chan []byte

	sendMu sync.Mutex
	closed bool

	writeDone chan struct{}
}

// enqueue hands a message to the write pump without blocking. It returns
// false when the client is no longer accepting messages: either it has been
// shut down concurrently (closed==true) or its queue is full (slow consumer).
// Use isClosed to distinguish the two before evicting.
func (c *Client) enqueue(message []byte) bool {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.closed {
		return false
	}
	select {
	case c.Send <- message:
		return true
	default:
		return false
	}
}

// isClosed reports whether shutdown has run for this client.
func (c *Client) isClosed() bool {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	return c.closed
}

// shutdown closes Send exactly once and wakes the write pump.
func (c *Client) shutdown() {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	close(c.Send)
}

func (c *Client) readPump() {
	defer func() {
		c.Hub.Unregister(c)
		// Closing the socket unblocks a writer that may be stalled in a
		// ping/data write, so PeerChatConn can return promptly.
		_ = c.Conn.Close()
	}()

	c.Conn.SetReadLimit(maxMessageSize)
	_ = c.Conn.SetReadDeadline(time.Now().Add(pongWait))
	c.Conn.SetPongHandler(func(string) error {
		return c.Conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		_, message, err := c.Conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure, websocket.CloseNormalClosure) {
				log.Printf("chat read error: %v", err)
			}
			return
		}
		message = bytes.TrimSpace(bytes.ReplaceAll(message, newline, space))
		// Broadcast is non-blocking with respect to this reader: it only
		// enqueues to client channels and never waits on a slow consumer.
		c.Hub.Broadcast(message)
	}
}

func (c *Client) writePump() {
	if c.writeDone != nil {
		defer close(c.writeDone)
	}

	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		_ = c.Conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.Send:
			if !ok {
				// Hub shut the client down; exit without writing.
				return
			}
			_ = c.Conn.SetWriteDeadline(time.Now().Add(writeWait))
			// One websocket frame per broadcast message. The previous
			// newline-coalescing writer could split/merge messages and made
			// frame-counting clients see lost or duplicated chat entries.
			if err := c.Conn.WriteMessage(websocket.TextMessage, message); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.Conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// PeerChatConn wires an upgraded chat websocket connection into hub and blocks
// until the connection ends. It owns the read loop in the calling goroutine and
// runs the write pump in a dedicated goroutine.
func PeerChatConn(c *websocket.Conn, hub *Hub) {
	client := &Client{
		Hub:       hub,
		Conn:      c,
		Send:      make(chan []byte, SendBufferSize),
		writeDone: make(chan struct{}),
	}

	if !hub.Register(client) {
		// The room/hub is already gone (reclaim or shutdown): deliver an
		// explicit close notice instead of silently dropping the socket.
		_ = c.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "room is closed"),
			time.Now().Add(writeWait),
		)
		_ = c.Close()
		return
	}

	go client.writePump()
	client.readPump()
	// Do not return until the writer has stopped writing to c: fasthttp recycles
	// its hijacked connection wrapper as soon as the handler returns.
	<-client.writeDone
}
