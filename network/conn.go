package network

import (
	"bytes"
	"errors"
	"net"
)

// errConnClosed is returned by writes attempted after a connection was closed.
var errConnClosed = errors.New("connection closed")

type Conn interface {
	Read(buffer []byte) (int, error)
	ReadMsg(buf *bytes.Buffer) error
	WriteMessage(buf []byte) error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	Close()
}
