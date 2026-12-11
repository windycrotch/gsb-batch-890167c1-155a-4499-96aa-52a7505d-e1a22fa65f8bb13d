package connector

import (
	"context"
	"github.com/kudoochui/kudos/log"
	"github.com/kudoochui/kudos/rpc"
)

type SessionRemote struct {
	connector Connector
}

func NewSessionRemote(c Connector) *SessionRemote {
	return &SessionRemote{
		connector: c,
	}
}

// Bind attaches the account (userId) to the calling connection and makes it
// the unique online connection for that account. Any previously bound
// connection is superseded atomically and closed immediately, so it can no
// longer receive pushes or resurrect itself.
func (s *SessionRemote) Bind(ctx context.Context, session *rpc.Session, args *rpc.Args, reply *rpc.Reply) error {
	sessionId := session.GetSessionId()
	userId, ok := args.MsgReq.(int64)
	if !ok {
		log.Error("Bind invalid userId payload: %v", args.MsgReq)
		return nil
	}
	sm := s.connector.GetSessionMap()
	agent, err := sm.GetAgent(sessionId)
	if err != nil {
		log.Error("Bind can't find session: %d", sessionId)
		return nil
	}

	displaced := sm.Bind(agent, userId)
	if displaced != nil {
		log.Debug("session %d supersedes old connection of user %d", sessionId, userId)
		// State flips inside Close before the socket call; the old agent stops
		// emitting/receiving business traffic at once.
		displaced.KickMessage("replaced by new connection")
		displaced.Close()
	}
	log.Debug("Bind success: %d -> sid %d", userId, sessionId)
	return nil
}

// UnBind releases account ownership for the calling connection only while it
// is still the current owner.
func (s *SessionRemote) UnBind(ctx context.Context, session *rpc.Session, args *rpc.Args, reply *rpc.Reply) error {
	sessionId := session.GetSessionId()
	agent, err := s.connector.GetSessionMap().GetAgent(sessionId)
	if err != nil {
		log.Error("UnBind can't find session: %d", sessionId)
		return nil
	}
	s.connector.GetSessionMap().UnBind(agent)
	log.Debug("UnBind success: sid %d", sessionId)
	return nil
}

func (s *SessionRemote) Push(ctx context.Context, session *rpc.Session, args *rpc.Args, reply *rpc.Reply) error {
	sessionId := session.GetSessionId()
	agent, err := s.connector.GetSessionMap().GetAgent(sessionId)
	if err != nil {
		log.Error("Push can't find session: %d", sessionId)
		return nil
	}
	settings := args.MsgReq.(map[string]interface{})
	agent.GetSession().SyncSettings(settings)
	log.Debug("Push success: %v", settings)
	return nil
}

// KickBySid flips the target connection into the closed state first, so it can
// neither send nor receive business messages from that instant (well within
// 1s), delivers the kick frame on a best-effort basis, and then closes the
// socket. It is idempotent and safe to race with reconnects: only the agent
// currently owning the session id is affected.
func (s *SessionRemote) KickBySid(ctx context.Context, session *rpc.Session, args *rpc.Args, reply *rpc.Reply) error {
	sessionId := session.GetSessionId()
	agent, err := s.connector.GetSessionMap().GetAgent(sessionId)
	if err != nil {
		log.Debug("KickBySid session already gone: %d", sessionId)
		return err
	}
	reason, _ := args.MsgReq.(string)

	// Close() flips the lifecycle state synchronously; every read/write path
	// checks that state, so traffic stops immediately even though the OS-level
	// socket teardown completes a little later.
	agent.KickMessage(reason)
	agent.Close()
	return nil
}

// KickByUid kicks the unique connection currently bound to an account. It
// resolves ownership through the userId index, so a kick issued against an
// account always lands on its latest online connection.
func (s *SessionRemote) KickByUid(ctx context.Context, session *rpc.Session, args *rpc.Args, reply *rpc.Reply) error {
	userId, ok := args.MsgReq.(int64)
	if !ok {
		log.Error("KickByUid invalid userId payload: %v", args.MsgReq)
		return nil
	}
	agent, err := s.connector.GetSessionMap().GetAgentByUserId(userId)
	if err != nil {
		log.Debug("KickByUid user not online: %d", userId)
		return err
	}
	agent.KickMessage("kicked by server")
	agent.Close()
	return nil
}

func (s *SessionRemote) GetSessionCount(ctx context.Context, session *rpc.Session, args *rpc.Args, reply *rpc.Reply) error {
	count := s.connector.GetSessionMap().GetSessionCount()
	reply.MsgResp = count
	return nil
}
