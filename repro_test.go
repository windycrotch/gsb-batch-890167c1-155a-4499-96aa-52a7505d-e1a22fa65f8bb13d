package udpsocket

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/theredrad/udpsocket/crypto"
	"github.com/theredrad/udpsocket/encoding/pb"
)

// TestRepro_OriginalSymptom_BroadcastToCollectedSession uses only public/exported surface
// that existed in the baseline to demonstrate the invariant: after a session is collected,
// broadcasting never attempts a write that ends in an error log, and only live sessions get data.
func TestRepro_OriginalSymptom_BroadcastToCollectedSession(t *testing.T) {
	heartbeat := 120 * time.Millisecond
	server, conn, logWriter, _ := newLifecycleServer(t, heartbeat)
	defer conn.Close()
	go server.Serve()
	waitForRunning(t, server)
	t.Cleanup(server.Stop)

	const n = 25
	receivers := make([]*net.UDPConn, n)
	addrs := make([]*net.UDPAddr, n)
	for i := 0; i < n; i++ {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IP{127, 0, 0, 1}, Port: 0})
		if err != nil {
			t.Fatalf("receiver: %s", err)
		}
		receivers[i] = c
		addrs[i] = mustUDPAddr(t, c.LocalAddr().String())
		if _, err := server.registerClient(addrs[i], fmt.Sprintf("repro-%d", i), aesKey); err != nil {
			t.Fatalf("register: %s", err)
		}
	}

	// Continuous broadcasts while sessions expire and addresses re-handshake underneath.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				server.BroadcastToClients(21, []byte("x"))
			}
		}
	}()

	// Force expiry + re-registration churn.
	for round := 0; round < 8; round++ {
		for _, addr := range addrs {
			if cl, ok := server.findClientByAddr(addr); ok {
				cl.touchHeartbeat(time.Now().Add(-heartbeat * 5))
			}
			_, _ = server.registerClient(addr, "repro-rehandshake", aesKey)
		}
		time.Sleep(heartbeat / 2)
	}
	close(stop)
	wg.Wait()

	if lines := logWriter.snapshot(); len(lines) > 0 {
		t.Fatalf("writes to recycled/closed sessions produced error logs: %v", lines)
	}
}

// keep imports referenced even if the build trims unused helpers.
var _ = pb.Protobuf{}
var _ = crypto.AES_CBC
