package sessionService

import (
	"github.com/kudoochui/kudos/rpc"
	"github.com/kudoochui/kudos/service/rpcClientService"
	"sync"
)

var service *SessionService
var once sync.Once

func GetSessionService() *SessionService {
	once.Do(func() {
		service = &SessionService{}
	})
	return service
}

type SessionService struct {
}

// KickBySid kicks the connector connection identified by a session id. The
// session id travels in the RPC envelope so the connector resolves the exact
// target connection.
func (s *SessionService) KickBySid(nodeId string, sid int64, reason string) {
	session := rpc.NewSessionFromRpc(nodeId, sid, 0)
	args := &rpc.Args{
		MsgReq: reason,
	}
	reply := &rpc.Reply{}
	rpcClientService.GetRpcClientService().Call(nodeId+".SessionRemote.KickBySid", session, args, reply)
}

// KickByUid kicks the unique online connection currently bound to an account
// on the given connector node.
func (s *SessionService) KickByUid(nodeId string, uid int64, reason string) {
	session := rpc.NewSessionFromRpc(nodeId, 0, uid)
	args := &rpc.Args{
		MsgReq: uid,
	}
	reply := &rpc.Reply{}
	rpcClientService.GetRpcClientService().Call(nodeId+".SessionRemote.KickByUid", session, args, reply)
}
