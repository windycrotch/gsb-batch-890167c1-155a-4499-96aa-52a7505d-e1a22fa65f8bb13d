package pomelo

import (
	"github.com/kudoochui/kudos/component/connector"
	"github.com/kudoochui/kudos/log"
	"github.com/kudoochui/kudos/network"
	"github.com/kudoochui/kudos/protocol"
	"github.com/kudoochui/kudos/protocol/pomelo/message"
	"github.com/kudoochui/kudos/protocol/pomelo/pkg"
	"github.com/kudoochui/kudos/rpc"
	"github.com/kudoochui/kudos/rpcx/client"
	"github.com/kudoochui/kudos/service/codecService"
	"net"
	"reflect"
	"sync/atomic"
)

type agent struct {
	connector.AgentState
	conn         network.Conn
	connector    *Connector
	session      *rpc.Session
	userData     interface{}
	agentHandler *agentHandler
	chanRet      chan *client.Call
	writeChan    chan *[]byte
	done         chan struct{}
	cleaned      int32
}

func NewAgent(conn network.Conn, connector *Connector) *agent {
	a := &agent{
		conn:      conn,
		connector: connector,
		session:   rpc.NewSession(connector.nodeId),
		userData:  nil,
		chanRet:   make(chan *client.Call, 100),
		writeChan: make(chan *[]byte, 100),
		done:      make(chan struct{}),
	}
	a.agentHandler = NewAgentHandler(a)
	return a
}

func (a *agent) Run() {
	go func() {
		defer a.conn.Close()
		for {
			select {
			case <-a.done:
				return
			case ri := <-a.chanRet:
				if ri == nil {
					continue
				}
				if ri.Error != nil {
					log.Error("failed to call: %v", ri.Error)
					continue
				}
				// A response must never reach a closed/superseded connection.
				if a.IsClosed() {
					continue
				}
				args := ri.Args.(*rpc.Args)
				if a.connector.handlerFilter != nil {
					a.connector.handlerFilter.After(ri.ServicePath+"."+ri.ServiceMethod, ri)
				}
				a.WriteResponse(args.MsgId, ri.Reply)
			case b := <-a.writeChan:
				err := a.conn.WriteMessage(*b)
				protocol.FreePoolBuffer(b)
				if err != nil {
					log.Debug("ws WriteMessage: %s", err.Error())
					return
				}
			}
		}
	}()

	for {
		buffer := protocol.GetPoolMsg()
		err := a.conn.ReadMsg(buffer)
		if err != nil {
			log.Debug("read message: %v", err)
			protocol.FreePoolMsg(buffer)
			break
		}

		a.agentHandler.Handle(buffer)
		buffer.Reset()
		protocol.FreePoolMsg(buffer)
	}
	// Signal the writer goroutine to exit. writeChan is deliberately never
	// closed: a concurrent Write selects on it and a closed channel would make
	// the send case panic. The channel is GC-ed together with the agent.
	close(a.done)
}

func (a *agent) OnClose() {
	// Registry cleanup is idempotent and independent from who won the
	// open->closed state transition: whether the socket died on its own or an
	// explicit kick flipped the state first, exactly one cleanup runs and the
	// counter always reaches the true value.
	if !atomic.CompareAndSwapInt32(&a.cleaned, 0, 1) {
		return
	}
	a.TryClose()
	if a.agentHandler.timerHandler != nil {
		a.connector.timers.ClearTimeout(a.agentHandler.timerHandler)
	}
	if a.connector.connection != nil {
		a.connector.connection.OnDisconnect(a.session)
	}
	a.connector.sessions.DelSession(a)
	a.conn.Close()
}

func (a *agent) WriteResponse(msgId int, msg interface{}) {
	if a.IsClosed() {
		return
	}
	_codec := codecService.GetCodecService()
	if _codec != nil {
		data, err := _codec.Marshal(msg)
		if err != nil {
			log.Error("marshal message %v error: %v", reflect.TypeOf(msg), err)
			return
		}
		buffer := message.Encode(msgId, message.TYPE_RESPONSE, 0, data)
		err = a.conn.WriteMessage(*pkg.Encode(pkg.TYPE_DATA, buffer))
		protocol.FreePoolBuffer(&buffer)
		if err != nil {
			log.Debug("write message %v error: %v", reflect.TypeOf(msg), err)
		}
	}
}

// Write enqueues a pooled buffer for the writer goroutine. It never blocks:
// once the agent is closed, or its queue is full, the buffer is released
// instead of holding up RPC/kick callers (which keeps kick latency bounded).
func (a *agent) Write(data *[]byte) {
	if data == nil {
		return
	}
	if a.IsClosed() {
		protocol.FreePoolBuffer(data)
		return
	}
	select {
	case <-a.done:
		protocol.FreePoolBuffer(data)
	case a.writeChan <- data:
	default:
		// Slow/dead peer: drop rather than block the whole connector.
		log.Debug("write queue full, dropping message for sid %d", a.session.GetSessionId())
		protocol.FreePoolBuffer(data)
	}
}

func (a *agent) LocalAddr() net.Addr {
	return a.conn.LocalAddr()
}

func (a *agent) RemoteAddr() net.Addr {
	return a.conn.RemoteAddr()
}

// Close is idempotent and takes effect immediately: the state flips before the
// socket is touched, so every subsequent read/write is rejected at once.
func (a *agent) Close() {
	if !a.TryClose() {
		return
	}
	a.conn.Close()
}

func (a *agent) UserData() interface{} {
	return a.userData
}

func (a *agent) SetUserData(data interface{}) {
	a.userData = data
}

func (a *agent) GetSession() *rpc.Session {
	return a.session
}

func (a *agent) PushMessage(routeId uint32, data []byte) {
	if a.IsClosed() || !a.IsActive() {
		return
	}
	buffer := message.Encode(0, message.TYPE_PUSH, uint16(routeId), data)
	a.Write(pkg.Encode(pkg.TYPE_DATA, buffer))
}

// KickMessage is allowed even before the active state and bypasses the
// active-only push gate; the closed check inside Write still applies.
func (a *agent) KickMessage(reason string) {
	if a.IsClosed() {
		return
	}
	_codec := codecService.GetCodecService()
	if _codec == nil {
		return
	}
	ret := map[string]string{
		"reason": reason,
	}
	buffer, err := _codec.Marshal(ret)
	if err != nil {
		log.Error("marshal kick message error: %v", err)
		return
	}
	a.Write(pkg.Encode(pkg.TYPE_KICK, buffer))
}
