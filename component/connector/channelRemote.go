package connector

import (
	"context"
	"github.com/kudoochui/kudos/rpc"
	msgService "github.com/kudoochui/kudos/service/msgService"
)

type ChannelRemote struct {
	connector Connector
}

func NewChannelRemote(conn Connector) *ChannelRemote {
	return &ChannelRemote{connector: conn}
}

// PushMessage delivers a server push to one specific session. It re-resolves
// the owner at send time and drops the frame when the target has been closed
// or superseded by a newer connection, so pushes can never leak onto an old
// connection of the same account.
func (c *ChannelRemote) PushMessage(ctx context.Context, session *rpc.Session, args *rpc.ArgsGroup, reply *rpc.ReplyGroup) error {
	sessionId := session.GetSessionId()
	sm := c.connector.GetSessionMap()
	a, err := sm.GetAgent(sessionId)
	if err != nil {
		return nil
	}
	if a.IsClosed() || !a.IsActive() {
		return nil
	}
	routeId := msgService.GetMsgService().GetRouteId(args.Route)
	a.PushMessage(routeId, args.Payload)
	return nil
}
