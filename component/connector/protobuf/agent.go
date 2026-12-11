package protobuf

import (
	"encoding/binary"
	"github.com/kudoochui/kudos/component/connector"
	"github.com/kudoochui/kudos/log"
	"github.com/kudoochui/kudos/network"
	"github.com/kudoochui/kudos/protocol"
	"github.com/kudoochui/kudos/protocol/protobuf/pkg"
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
					log.Debug("WriteMessage: %s", err.Error())
					return
				}
			}
		}
	}()

	switch a.conn.(type) {
	case *network.WSConn:
		for {
			buffer := protocol.GetPoolMsg()
			err := a.conn.ReadMsg(buffer)
			if err != nil {
				log.Debug("read message: %v", err)
				protocol.FreePoolMsg(buffer)
				break
			}

			_, pkgType, body := pkg.Decode(buffer.Bytes())
			a.agentHandler.Handle(pkgType, body)
			buffer.Reset()
			protocol.FreePoolMsg(buffer)
		}
	case *network.TCPConn:
		for {
			headBuffer := protocol.GetUint32PoolData()

			// read len
			if _, err := a.conn.Read(*headBuffer); err != nil {
				protocol.PutUint32PoolData(headBuffer)
				break
			}

			// parse len
			var msgLen uint32
			if pkg.GetByteOrder() {
				msgLen = binary.LittleEndian.Uint32(*headBuffer)
			} else {
				msgLen = binary.BigEndian.Uint32(*headBuffer)
			}

			// data
			payloadBuffer := protocol.GetPoolBuffer(int(msgLen))
			protocol.PutUint32PoolData(headBuffer)
			if _, err := a.conn.Read(*payloadBuffer); err != nil {
				protocol.FreePoolBuffer(payloadBuffer)
				break
			}

			//pkgType, body := pkg.Decode(*payloadBuffer)
			var pkgType uint32
			if pkg.GetByteOrder() {
				pkgType = binary.LittleEndian.Uint32((*payloadBuffer)[:pkg.PKG_TYPE_BYTES])
			} else {
				pkgType = binary.BigEndian.Uint32((*payloadBuffer)[:pkg.PKG_TYPE_BYTES])
			}
			body := (*payloadBuffer)[pkg.PKG_TYPE_BYTES:]
			a.agentHandler.Handle(pkgType, body)
			protocol.FreePoolBuffer(payloadBuffer)
		}
	}

	// Signal the writer goroutine to exit. writeChan is never closed: a
	// concurrent Write selects on it and a closed channel would make the send
	// case panic; the channel is reclaimed together with the agent.
	close(a.done)
}

func (a *agent) OnClose() {
	// Registry cleanup is idempotent and decoupled from the lifecycle state
	// transition, so an explicit kick followed by the read-loop teardown still
	// removes the session exactly once and zeroes the counter.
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
		buffer := pkg.Encode(uint32(msgId), data)
		err = a.conn.WriteMessage(*buffer)
		protocol.FreePoolBuffer(buffer)
		if err != nil {
			log.Debug("write message %v error: %v", reflect.TypeOf(msg), err)
		}
	}
}

// Write never blocks: closed agents and saturated queues release the pooled
// buffer instead of stalling RPC/kick callers.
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

// Close is idempotent; the state flip is visible to every read/write path
// before the socket call returns.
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
	buffer := pkg.Encode(routeId, data)
	a.Write(buffer)
}

func (a *agent) KickMessage(reason string) {
	if a.IsClosed() {
		return
	}
	_codec := codecService.GetCodecService()
	if _codec == nil {
		return
	}
	ret := &pkg.RespResult{Code: int32(pkg.EErrorCode_ERROR_KICK_BY_SERVER), Msg: reason}
	buffer, err := _codec.Marshal(ret)
	if err != nil {
		log.Error("marshal kick message error: %v", err)
		return
	}
	a.Write(pkg.Encode(uint32(pkg.EMsgType_TYPE_KICK_BY_SERVER), buffer))
}
