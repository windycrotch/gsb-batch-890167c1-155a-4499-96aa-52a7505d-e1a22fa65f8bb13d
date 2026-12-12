package world

import (
	"sync"
	"testing"

	"github.com/Hucaru/Valhalla/common/opcode"
	"github.com/Hucaru/Valhalla/internal"
	"github.com/Hucaru/Valhalla/mnet"
	"github.com/Hucaru/Valhalla/mpacket"
)

type stubWorldConn struct {
	name    string
	mu      sync.Mutex
	packets int
}

func (s *stubWorldConn) String() string        { return s.name }
func (s *stubWorldConn) Send(p mpacket.Packet) { s.mu.Lock(); s.packets++; s.mu.Unlock() }
func (s *stubWorldConn) Cleanup()              {}
func (s *stubWorldConn) Close() error          { return nil }
func (s *stubWorldConn) packetCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.packets
}

var _ mnet.Server = (*stubWorldConn)(nil)

// readerAfterOpcode builds a handler reader positioned after the internal
// opcode byte, matching HandleServerPacket's dispatch.
func readerAfterOpcode(op byte, write func(p *mpacket.Packet)) mpacket.Reader {
	p := mpacket.NewPacket()
	p.WriteByte(op)
	write(&p)
	r := mpacket.NewReader(&p, 0)
	r.ReadByte() // consume opcode
	return r
}

func connectPacket(playerID int32, name string, channelID byte, changeChannel bool) mpacket.Reader {
	return readerAfterOpcode(opcode.ChannelPlayerConnect, func(p *mpacket.Packet) {
		p.WriteInt32(playerID)
		p.WriteString(name)
		p.WriteByte(channelID)
		p.WriteBool(changeChannel)
		p.WriteInt32(0) // mapID
		p.WriteInt32(0) // guildID
	})
}

func disconnectPacket(playerID int32, name string, guildID int32) mpacket.Reader {
	return readerAfterOpcode(opcode.ChannePlayerDisconnect, func(p *mpacket.Packet) {
		p.WriteInt32(playerID)
		p.WriteString(name)
		p.WriteInt32(guildID)
	})
}

// TestWorldDropsStaleDisconnectAfterMigration verifies the world side of the
// convergence invariant: after a migration the destination channel's connect
// re-owns the character, and the old channel's late disconnect is dropped
// before it can be forwarded as an offline event.
func TestWorldDropsStaleDisconnectAfterMigration(t *testing.T) {
	oldCh := &stubWorldConn{name: "channel-0"}
	newCh := &stubWorldConn{name: "channel-1"}
	cashCh := &stubWorldConn{name: "cashshop"}

	srv := &Server{
		Info: internal.World{
			Channels: []internal.Channel{{Conn: oldCh}, {Conn: newCh}},
			CashShop: internal.CashShop{Conn: cashCh},
		},
		online: make(map[int32]worldPresence),
	}

	// Player connects on channel 0.
	srv.handlePlayerConnect(oldCh, connectPacket(9001, "Mover", 0, false))
	if got := srv.online[9001]; got != (worldPresence{channelID: 0}) {
		t.Fatalf("presence after first connect = %+v", got)
	}
	oldAfterConnect := oldCh.packetCount()
	newAfterConnect := newCh.packetCount()
	if oldAfterConnect == 0 || newAfterConnect == 0 {
		t.Fatal("connect should be broadcast to all channels")
	}

	// Migration to channel 1: connect with changeChannel=true re-owns.
	srv.handlePlayerConnect(newCh, connectPacket(9001, "Mover", 1, true))
	if got := srv.online[9001]; got != (worldPresence{channelID: 1}) {
		t.Fatalf("presence after migration connect = %+v", got)
	}
	oldBeforeStale := oldCh.packetCount()
	newBeforeStale := newCh.packetCount()

	// Stale disconnect from the OLD channel must be dropped wholesale.
	srv.handlePlayerDisconnect(oldCh, disconnectPacket(9001, "Mover", 0))
	if oldCh.packetCount() != oldBeforeStale || newCh.packetCount() != newBeforeStale {
		t.Fatalf("stale disconnect was forwarded: old %d->%d new %d->%d",
			oldBeforeStale, oldCh.packetCount(), newBeforeStale, newCh.packetCount())
	}
	if got, ok := srv.online[9001]; !ok || got.channelID != 1 {
		t.Fatalf("stale disconnect mutated world presence: %+v ok=%v", got, ok)
	}

	// The current owner's disconnect is accepted and broadcast.
	oldBeforeGood := oldCh.packetCount()
	srv.handlePlayerDisconnect(newCh, disconnectPacket(9001, "Mover", 0))
	if oldCh.packetCount() <= oldBeforeGood {
		t.Fatal("authoritative disconnect was not forwarded to channels")
	}
	if _, ok := srv.online[9001]; ok {
		t.Fatal("presence should be deleted after authoritative disconnect")
	}
}

// TestWorldCashShopOwnerArbitration checks the cash-shop owner (channel id
// 0xFF) is respected for disconnect arbitration.
func TestWorldCashShopOwnerArbitration(t *testing.T) {
	ch0 := &stubWorldConn{name: "channel-0"}
	cash := &stubWorldConn{name: "cashshop"}
	srv := &Server{
		Info: internal.World{
			Channels: []internal.Channel{{Conn: ch0}},
			CashShop: internal.CashShop{Conn: cash},
		},
		online: make(map[int32]worldPresence),
	}

	srv.handlePlayerConnect(cash, connectPacket(9002, "Shopkeeper", 0xFF, false))
	if got := srv.online[9002]; !got.cashShop || got.channelID != -1 {
		t.Fatalf("cashshop presence = %+v", got)
	}

	before := ch0.packetCount()
	// A stale channel-0 disconnect for a character owned by the cash shop drops.
	srv.handlePlayerDisconnect(ch0, disconnectPacket(9002, "Shopkeeper", 0))
	if ch0.packetCount() != before {
		t.Fatal("channel disconnect for cashshop-owned character was forwarded")
	}

	// Cash shop's own disconnect is accepted.
	cashBefore := ch0.packetCount()
	srv.handlePlayerDisconnect(cash, disconnectPacket(9002, "Shopkeeper", 0))
	if ch0.packetCount() <= cashBefore {
		t.Fatal("cashshop disconnect was not forwarded")
	}
}

// TestWorldDisconnectFailOpenWithoutRegistry ensures a world restart (empty
// registry) does not suppress legitimate disconnect notifications.
func TestWorldDisconnectFailOpenWithoutRegistry(t *testing.T) {
	ch0 := &stubWorldConn{name: "channel-0"}
	srv := &Server{
		Info:   internal.World{Channels: []internal.Channel{{Conn: ch0}}},
		online: make(map[int32]worldPresence),
	}
	before := ch0.packetCount()
	srv.handlePlayerDisconnect(ch0, disconnectPacket(9003, "Fresh", 0))
	if ch0.packetCount() <= before {
		t.Fatal("disconnect with unknown registry should fail open and forward")
	}
}
