package network

import (
	"bytes"
	"github.com/gorilla/websocket"
	"net"
	"sync"
	"sync/atomic"
)

type WebsocketConnSet map[*websocket.Conn]struct{}

type WSConn struct {
	sync.Mutex
	conn   *websocket.Conn
	closed int32
}

func newWSConn(conn *websocket.Conn, pendingWriteNum int, maxMsgLen uint32) *WSConn {
	wsConn := new(WSConn)
	wsConn.conn = conn

	return wsConn
}

// Close is idempotent: repeated calls from kick, disconnect and shutdown
// paths never double-close the underlying socket.
func (wsConn *WSConn) Close() {
	if !atomic.CompareAndSwapInt32(&wsConn.closed, 0, 1) {
		return
	}
	wsConn.Lock()
	defer wsConn.Unlock()
	if tc, ok := wsConn.conn.UnderlyingConn().(*net.TCPConn); ok {
		tc.SetLinger(0)
	}
	wsConn.conn.Close()
}

func (wsConn *WSConn) LocalAddr() net.Addr {
	return wsConn.conn.LocalAddr()
}

func (wsConn *WSConn) RemoteAddr() net.Addr {
	return wsConn.conn.RemoteAddr()
}

func (wsConn *WSConn) Read(buffer []byte) (int, error) {
	return 0, nil
}

// goroutine not safe
func (wsConn *WSConn) ReadMsg(buf *bytes.Buffer) error {
	//_, b, err := wsConn.conn.ReadMessage()
	messageType, r, err := wsConn.conn.NextReader()
	_ = messageType
	if err != nil {
		return err
	}
	_, err = buf.ReadFrom(r)
	return err
}

func (wsConn *WSConn) WriteMessage(buf []byte) error {
	if atomic.LoadInt32(&wsConn.closed) == 1 {
		return errConnClosed
	}
	return wsConn.conn.WriteMessage(websocket.BinaryMessage, buf)
}
