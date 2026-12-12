package world

import (
	"log"

	"github.com/Hucaru/Valhalla/common"
	"github.com/Hucaru/Valhalla/common/opcode"
	"github.com/Hucaru/Valhalla/internal"
	"github.com/Hucaru/Valhalla/mnet"
	"github.com/Hucaru/Valhalla/mpacket"
)

// Server data
type Server struct {
	Info             internal.World
	login            mnet.Server
	nextPartyID      int32
	reusablePartyIDs []int32
	parties          map[int32]*internal.Party
	messengerRooms   map[int32]*messengerRoom

	// online is the world's authoritative view of which server currently owns
	// each character's session. It is owned by the single processEvent loop.
	// A disconnect notification from a channel that no longer owns the
	// character (e.g. the old channel during a migration) is dropped instead
	// of being forwarded as an offline event that would clobber the new
	// channel's online state.
	online map[int32]worldPresence
}

// worldPresence records the owning server of an online character.
type worldPresence struct {
	channelID int32 // channel index; -1 when the owner is the cash shop
	cashShop  bool
}

// Initialise internal state
func (server *Server) Initialise(dbConfig common.DBConfig) {
	err := common.ConnectToDB(dbConfig)

	if err != nil {
		log.Fatal(err)
	}

	server.parties = make(map[int32]*internal.Party)
	server.messengerRooms = make(map[int32]*messengerRoom)
	server.online = make(map[int32]worldPresence)
}

// senderOwner resolves the channel/cash-shop identity of an inter-server
// connection. The boolean is false when the connection is not a registered
// game server (e.g. the login connection).
func (server *Server) senderOwner(conn mnet.Server) (presence worldPresence, ok bool) {
	if server.Info.CashShop.Conn != nil && server.Info.CashShop.Conn == conn {
		return worldPresence{channelID: -1, cashShop: true}, true
	}
	for i, ch := range server.Info.Channels {
		if ch.Conn != nil && ch.Conn == conn {
			return worldPresence{channelID: int32(i)}, true
		}
	}
	return worldPresence{}, false
}

// presenceMatchesSender reports whether the tracked owner is the same server
// that sent the disconnect notification. A missing registry entry (e.g. the
// world restarted) fails open to preserve the historical behavior.
func (server *Server) presenceMatchesSender(playerID int32, conn mnet.Server) bool {
	owner, known := server.senderOwner(conn)
	if !known {
		return true
	}
	current, tracked := server.online[playerID]
	if !tracked {
		return true
	}
	return current == owner
}

// RegisterWithLogin server
func (server *Server) RegisterWithLogin(conn mnet.Server) {
	server.login = conn
	server.registerWithLogin()
}

func (server *Server) registerWithLogin() {
	p := mpacket.CreateInternal(opcode.WorldNew)
	p.WriteString(server.Info.Name)
	server.login.Send(p)
}

// ServerDisconnected handler
func (server *Server) ServerDisconnected(conn mnet.Server) {
	for i, v := range server.Info.Channels {
		if v.Conn == conn {
			server.Info.Channels[i].Conn = nil
			server.Info.Channels[i].MaxPop = 0
			server.Info.Channels[i].Pop = 0
			server.Info.Channels[i].Port = 0
			log.Println("Lost channel", i)
			server.sendChannelInfo()
			break
		}
	}

	server.login.Send(server.Info.GenerateInfoPacket())
}

func (server Server) channelBroadcast(p mpacket.Packet) {
	for _, v := range server.Info.Channels {
		if v.Conn != nil {
			v.Conn.Send(p)
		}
	}
}

func (server Server) forwardPacketToChannels(conn mnet.Server, reader mpacket.Reader) {
	p := mpacket.NewPacket()
	p.WriteByte(0)
	p.WriteByte(0)
	p.WriteBytes(reader.GetBuffer())
	server.channelBroadcast(p)
}

func (server Server) forwardPacketToCashShop(conn mnet.Server, reader mpacket.Reader) {
	p := mpacket.NewPacket()
	p.WriteByte(0)
	p.WriteByte(0)
	p.WriteBytes(reader.GetBuffer())

	server.Info.CashShop.Conn.Send(p)
}
