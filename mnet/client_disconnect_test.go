package mnet

import (
	"testing"
	"time"

	"github.com/Hucaru/Valhalla/mpacket"
)

// TestClientDisconnectEventDeliveredExactlyOnce verifies that repeated
// SocketClose callbacks (read error + alive watchdog + explicit close) produce
// exactly one MEClientDisconnect event. Duplicate events would settle the same
// account twice and race with an in-flight channel migration.
func TestClientDisconnectEventDeliveredExactlyOnce(t *testing.T) {
	eRecv := make(chan *Event, 4)
	c := &client{}
	c.eRecv = eRecv
	c.eSend = make(chan mpacket.Packet, 1)

	c.SocketClose(0)
	c.SocketClose(0)
	c.SocketClose(0)

	select {
	case ev := <-eRecv:
		if ev.Type != MEClientDisconnect {
			t.Fatalf("expected MEClientDisconnect(%d), got %d", MEClientDisconnect, ev.Type)
		}
		if ev.Conn != c {
			t.Fatalf("event conn = %T, want *client", ev.Conn)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the single disconnect event")
	}

	// Give any erroneous duplicate send a chance to surface.
	select {
	case ev := <-eRecv:
		t.Fatalf("duplicate disconnect event delivered: type=%d", ev.Type)
	case <-time.After(50 * time.Millisecond):
	}

	if !c.closed {
		t.Fatal("expected Cleanup to mark the client closed")
	}
}
