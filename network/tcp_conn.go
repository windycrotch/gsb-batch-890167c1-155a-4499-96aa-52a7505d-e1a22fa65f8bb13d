package network

import (
	"bytes"
	"io"
	"net"
	"sync"
	"sync/atomic"
)

type ConnSet map[net.Conn]struct{}

type TCPConn struct {
	sync.Mutex
	conn   net.Conn
	closed int32
}

func newTCPConn(conn net.Conn) *TCPConn {
	tcpConn := new(TCPConn)
	tcpConn.conn = conn

	return tcpConn
}

// Close is idempotent.
func (tcpConn *TCPConn) Close() {
	if !atomic.CompareAndSwapInt32(&tcpConn.closed, 0, 1) {
		return
	}
	tcpConn.Lock()
	defer tcpConn.Unlock()
	if tc, ok := tcpConn.conn.(*net.TCPConn); ok {
		tc.SetLinger(0)
	}
	tcpConn.conn.Close()
}

func (tcpConn *TCPConn) LocalAddr() net.Addr {
	return tcpConn.conn.LocalAddr()
}

func (tcpConn *TCPConn) RemoteAddr() net.Addr {
	return tcpConn.conn.RemoteAddr()
}

// Read buffer length data
func (tcpConn *TCPConn) Read(buffer []byte) (int, error) {
	return io.ReadFull(tcpConn.conn, buffer)
}

func (tcpConn *TCPConn) ReadMsg(buf *bytes.Buffer) error {
	return nil
}

func (tcpConn *TCPConn) WriteMessage(buf []byte) error {
	if atomic.LoadInt32(&tcpConn.closed) == 1 {
		return errConnClosed
	}
	_, err := tcpConn.conn.Write(buf)
	return err
}
