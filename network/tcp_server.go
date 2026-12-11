package network

import (
	"github.com/kudoochui/kudos/log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type TCPServer struct {
	Addr       string
	MaxConnNum int
	NewAgent   func(*TCPConn) Agent
	ln         net.Listener
	conns      ConnSet
	mutexConns sync.Mutex
	wgLn       sync.WaitGroup
	wgConns    sync.WaitGroup
	closed     int32
}

func (server *TCPServer) Start() {
	server.init()
	go server.run()
}

func (server *TCPServer) init() {
	ln, err := net.Listen("tcp", server.Addr)
	if err != nil {
		log.Error("%v", err)
	}

	if server.MaxConnNum <= 0 {
		server.MaxConnNum = 10000
		log.Warning("invalid MaxConnNum, reset to %v", server.MaxConnNum)
	}
	if server.NewAgent == nil {
		log.Error("NewAgent must not be nil")
	}

	server.ln = ln
	server.conns = make(ConnSet)
}

func (server *TCPServer) run() {
	server.wgLn.Add(1)
	defer server.wgLn.Done()

	var tempDelay time.Duration
	for {
		conn, err := server.ln.Accept()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				if tempDelay == 0 {
					tempDelay = 5 * time.Millisecond
				} else {
					tempDelay *= 2
				}
				if max := 1 * time.Second; tempDelay > max {
					tempDelay = max
				}
				log.Warning("accept error: %v; retrying in %v", err, tempDelay)
				time.Sleep(tempDelay)
				continue
			}
			return
		}
		tempDelay = 0

		server.mutexConns.Lock()
		// conns is nil-ed out by Close; refuse any late accept.
		if server.conns == nil {
			server.mutexConns.Unlock()
			conn.Close()
			return
		}
		if len(server.conns) >= server.MaxConnNum {
			server.mutexConns.Unlock()
			conn.Close()
			log.Debug("too many connections")
			continue
		}
		server.conns[conn] = struct{}{}
		server.mutexConns.Unlock()

		server.wgConns.Add(1)

		tcpConn := newTCPConn(conn)
		agent := server.NewAgent(tcpConn)
		go func() {
			agent.Run()

			// cleanup
			tcpConn.Close()
			server.mutexConns.Lock()
			if server.conns != nil {
				delete(server.conns, conn)
			}
			server.mutexConns.Unlock()
			agent.OnClose()

			server.wgConns.Done()
		}()
	}
}

// Close stops accepting, closes all connections and waits bounded time for
// cleanup so the connector shutdown always finishes inside the 3s budget.
func (server *TCPServer) Close() {
	server.CloseWithTimeout(defaultShutdownTimeout)
}

func (server *TCPServer) CloseWithTimeout(timeout time.Duration) {
	if !atomic.CompareAndSwapInt32(&server.closed, 0, 1) {
		return
	}
	// 1. Stop accepting.
	server.ln.Close()
	server.wgLn.Wait()

	// 2. Force-close every live connection.
	server.mutexConns.Lock()
	for conn := range server.conns {
		conn.Close()
	}
	conns := server.conns
	server.conns = nil
	server.mutexConns.Unlock()

	// 3. Bounded wait for per-connection cleanup.
	done := make(chan struct{})
	go func() {
		server.wgConns.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		log.Warning("tcp shutdown timed out after %v with %d connections still draining", timeout, len(conns))
	}
}
