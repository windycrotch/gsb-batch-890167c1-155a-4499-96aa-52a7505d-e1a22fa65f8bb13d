package cmd

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// conn is one websocket connection. Only the writer goroutine touches the
// socket, so a slow client cannot block the queue worker or another client's
// status query; messages are dropped and the connection closed if its buffer
// fills up.
type conn struct {
	ws      *websocket.Conn
	session *session

	out  chan []byte
	done chan struct{}
	once sync.Once
}

const (
	sendQueue = 256
	// pongWait bounds how long a stale connection lingers before the read
	// loop notices it is gone. The writer pings well inside it, so an idle
	// page that is still there never times out.
	pongWait   = 60 * time.Second
	pingPeriod = pongWait / 2
)

func newConn(ws *websocket.Conn) *conn {
	c := &conn{
		ws:   ws,
		out:  make(chan []byte, sendQueue),
		done: make(chan struct{}),
	}
	go c.writeLoop()
	return c
}

// send queues a message for this connection. It never blocks: callers hold
// the server lock, and a client that cannot keep up is disconnected instead.
func (c *conn) send(b []byte) {
	select {
	case <-c.done:
		return
	default:
	}
	select {
	case c.out <- b:
	default:
		// The client stopped reading; drop it rather than stall the server.
		c.close()
	}
}

func (c *conn) writeLoop() {
	ping := time.NewTicker(pingPeriod)
	defer ping.Stop()

	for {
		select {
		case b := <-c.out:
			c.ws.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := c.ws.WriteMessage(websocket.TextMessage, b); err != nil {
				c.close()
				return
			}
		case <-ping.C:
			c.ws.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := c.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.close()
				return
			}
		case <-c.done:
			return
		}
	}
}

// close closes the connection once. Safe from any goroutine.
func (c *conn) close() {
	c.once.Do(func() {
		close(c.done)
		if c.ws != nil {
			c.ws.Close()
		}
	})
}

// sendJSON encodes v and queues it for this connection.
func (c *conn) sendJSON(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	c.send(b)
}
