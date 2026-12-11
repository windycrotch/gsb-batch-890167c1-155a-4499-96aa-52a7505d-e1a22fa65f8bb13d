package connector

import (
	"github.com/kudoochui/kudos/rpc"
	"net"
)

// Agent lifecycle states.
const (
	// StateHandshake: accepted, application handshake not finished yet.
	StateHandshake int32 = 0
	// StateActive: handshake done, business traffic allowed.
	StateActive int32 = 1
	// StateClosed: kicked / superseded / disconnected. No traffic allowed.
	StateClosed int32 = 2
)

type Agent interface {
	Write(data *[]byte)
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	Close()
	UserData() interface{}
	SetUserData(data interface{})
	GetSession() *rpc.Session
	PushMessage(uint32, []byte)
	KickMessage(string)

	// MarkActive moves the agent from the handshake phase to the active phase.
	MarkActive()
	// IsActive reports whether business messages may be processed.
	IsActive() bool
	// IsClosed reports whether the agent has been kicked, superseded or
	// disconnected. Closed agents never accept or emit business messages.
	IsClosed() bool
}

type Connector interface {
	GetSessionMap() *SessionMap
}

type Connection interface {
	OnDisconnect(session *rpc.Session)
}
