package main

import (
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/widelands/widelands-metaserver/wlms/packet"
	. "gopkg.in/check.v1"
)

// fakeConnState holds the mutable, shared state of a FakeConn. Keeping it
// behind a pointer lets FakeConn remain a small value type (the existing
// tests pass copies around) while every copy observes the same pipes and
// close flag, and makes concurrent use from the per-connection goroutines
// race-free.
type fakeConnState struct {
	sendReader *io.PipeReader // server reads what the test writes
	sendWriter *io.PipeWriter
	recvReader *io.PipeReader // test reads what the server writes
	recvWriter *io.PipeWriter

	closeMu   sync.Mutex
	gotClosed atomic.Bool
}

type FakeConn struct {
	*fakeConnState
	Packets chan *packet.Packet
}

func NewFakeConn(c *C) FakeConn {
	sr, sw := io.Pipe()
	rr, rw := io.Pipe()
	f := FakeConn{
		fakeConnState: &fakeConnState{
			sendReader: sr,
			sendWriter: sw,
			recvReader: rr,
			recvWriter: rw,
		},
		Packets: make(chan *packet.Packet, 128),
	}
	go f.readPackets()
	return f
}

func (f FakeConn) readPackets() {
	for {
		pkg, err := packet.Read(f.recvReader)
		if err != nil {
			return
		}
		select {
		case f.Packets <- pkg:
		default:
			// Never block the server when a test stops draining.
		}
	}
}

func (f FakeConn) ServerWriter() io.Writer { return f.sendWriter }
func (f FakeConn) ServerReader() io.Reader { return f.recvReader }

func (f FakeConn) GotClosed() bool { return f.gotClosed.Load() }

// Read is the server-side read: bytes the test wrote via ServerWriter.
func (f FakeConn) Read(b []byte) (int, error) {
	return f.sendReader.Read(b)
}

// Write is the server-side write: bytes the test reads via ServerReader.
func (f FakeConn) Write(b []byte) (int, error) {
	return f.recvWriter.Write(b)
}

func (f FakeConn) Close() error {
	f.closeMu.Lock()
	defer f.closeMu.Unlock()
	if f.gotClosed.Swap(true) {
		return nil
	}
	f.sendReader.Close()
	f.sendWriter.Close()
	f.recvReader.Close()
	f.recvWriter.Close()
	return nil
}

func (f FakeConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(192, 168, 0, 0), Port: 1234}
}
