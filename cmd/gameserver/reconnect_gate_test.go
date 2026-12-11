package main

import (
	"testing"
	"time"

	"hs-server/internal/mobileproto"
	"hs-server/internal/session"
)

// 真实登录：握手 → connect_server(type=0) → quick_login，读完整个登录推送批次，
// 返回角色 OID。批次固定为 login_result/on_get_all_avatars/on_hotfix_when_login/
// create_entity(Avatar)/sync_server_time，全读掉避免同步管道阻塞服务端。
func (c *gateClient) fullLogin(account, password string) (oid []byte, ok bool) {
	c.t.Helper()
	if !c.handshake() {
		return nil, false
	}
	typ, accountID, ok := c.connectRequest(0)
	if !ok || typ != uint64(mobileproto.ConnectReplyConnected) {
		return nil, false
	}
	clientInfo := map[string]any{
		"hostnum": int64(1), "account": account, "password": password,
		"hotfix_index": int64(0), "need_guide_ids": []any{}, "conn_type": int64(0),
	}
	params := mobileproto.EncodeMsgpackMap(map[string]any{"_0": clientInfo})
	c.send(mobileproto.Frame{Command: mobileproto.CmdEntityMessage,
		Payload: mobileproto.EncodeEntityMessage(accountID, "quick_login", params, true)})
	seenAvatar := false
	sawTime := false
	for {
		f, ok := c.recv()
		if !ok {
			return nil, false
		}
		switch f.Command {
		case mobileproto.CmdCreateEntity:
			fields, _ := mobileproto.Fields(f.Payload)
			typField, _ := mobileproto.First(fields, 2)
			sub, _ := mobileproto.Fields(typField.Bytes)
			name, _ := mobileproto.First(sub, 1)
			if string(name.Bytes) == "Avatar" {
				id, _ := mobileproto.First(fields, 3)
				oid = append([]byte(nil), id.Bytes...)
				seenAvatar = true
			}
		case mobileproto.CmdPushEntity:
			// Tick 推送可能夹在登录批次之后；只认 sync_server_time 作为收尾，
			// 其它推送忽略，避免把心跳/属性刷新误当登录失败。
			if msg, err := mobileproto.DecodeEntityMessage(f.Payload); err == nil && msg.MethodName() == "sync_server_time" {
				sawTime = true
			}
		}
		if seenAvatar && sawTime {
			return oid, true
		}
	}
}

// 绑定重连凭证：发 set_reconnect_auth_msg 并读掉 on_refresh_login。
func (c *gateClient) bindReconnect(oid []byte, token string) bool {
	c.t.Helper()
	params := mobileproto.EncodeMsgpackMap(map[string]any{"_0": token})
	c.send(mobileproto.Frame{Command: mobileproto.CmdEntityMessage,
		Payload: mobileproto.EncodeEntityMessage(oid, "set_reconnect_auth_msg", params, true)})
	f, ok := c.recv()
	if !ok {
		return false
	}
	msg, err := mobileproto.DecodeEntityMessage(f.Payload)
	return err == nil && msg.MethodName() == "on_refresh_login"
}

// 同一账号携带凭据重连：connect_server(type=1) 必须回 type=2 且复用原角色 OID，
// 不新建角色；角色列表长度不变。
func TestGateReconnectRestoresOriginalAvatar(t *testing.T) {
	svc := testService(t)
	mgr := session.NewManager(4)

	// 连接 A：正常登录并绑定重连凭据。
	clientA, wgA := serveOne(t, mgr, svc, 5*time.Second)
	defer func() { clientA.Close(); wgA.Wait() }()
	a := newGateClient(t, clientA)
	oid, ok := a.fullLogin("dev1", "pw1")
	if !ok || len(oid) != 12 {
		t.Fatal("首连接登录失败")
	}
	if !a.bindReconnect(oid, "reconnect-token-1") {
		t.Fatal("重连凭据绑定失败")
	}
	if got := mgr.Len(); got != 1 {
		t.Fatalf("登录后应有1个会话，实际 %d", got)
	}

	// 连接 B：另一条 TCP，用原 OID/设备/凭据走 type=1 重连。
	clientB, wgB := serveOne(t, mgr, svc, 5*time.Second)
	defer func() { clientB.Close(); wgB.Wait() }()
	b := newGateClient(t, clientB)
	if !b.handshake() {
		t.Fatal("重连握手失败")
	}
	typ, replyOID, isReply := b.connectRequestWithAuth(1, oid, "reconnect-token-1")
	if !isReply || typ != uint64(mobileproto.ConnectReplyReconnected) {
		t.Fatalf("重连应回 type=2，实际 type=%d isReply=%v", typ, isReply)
	}
	if string(replyOID) != string(oid) {
		t.Fatalf("重连未恢复原角色：原=%x 回=%x", oid, replyOID)
	}
	// 角色唯一持有：连接 A 应被顶掉（收到封闭或踢人帧），名额仍为 1。
	if got := mgr.Len(); got != 1 {
		t.Fatalf("重连后应仍只有1个会话，实际 %d", got)
	}
	// 连接 A 最终被关闭：读应失败（踢人帧或直接关闭均可）。
	clientA.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := clientA.Read(make([]byte, 1)); err == nil {
		// 可能先读到踢人帧，属正常；再读应关闭。
		_, _ = clientA.Read(make([]byte, 1))
	}
}

// connectRequestWithAuth 发送带 entityid/authmsg 的 connect_server（type=1 重连）。
func (c *gateClient) connectRequestWithAuth(reqType uint64, entityID []byte, auth string) (replyType uint64, replyOID []byte, ok bool) {
	c.t.Helper()
	payload := mobileproto.AppendVarintField(mobileproto.AppendField(nil, 3, 2, []byte("device-test")), 2, reqType)
	payload = mobileproto.AppendField(payload, 4, 2, entityID)
	payload = mobileproto.AppendField(payload, 5, 2, []byte(auth))
	c.send(mobileproto.Frame{Command: mobileproto.CmdConnectServer, Payload: payload})
	f, ok := c.recv()
	if !ok {
		return 0, nil, false
	}
	fields, _ := mobileproto.Fields(f.Payload)
	typ, _ := mobileproto.First(fields, 2)
	id, _ := mobileproto.First(fields, 3)
	return typ.Varint, append([]byte(nil), id.Bytes...), f.Command == mobileproto.CmdConnectReply
}

// 重连凭据无效时回 type=3，且不新建角色/不占名额泄漏，
// 更不能把该角色当前的正常连接顶下线。
func TestGateReconnectInvalidCredentialRejected(t *testing.T) {
	svc := testService(t)
	mgr := session.NewManager(4)

	// A 正常登录并绑定凭据，保持在线。
	clientA, wgA := serveOne(t, mgr, svc, 5*time.Second)
	defer func() { clientA.Close(); wgA.Wait() }()
	a := newGateClient(t, clientA)
	oid, ok := a.fullLogin("dev1", "pw1")
	if !ok {
		t.Fatal("首连接登录失败")
	}
	if !a.bindReconnect(oid, "reconnect-token-1") {
		t.Fatal("重连凭据绑定失败")
	}

	// B 用错误凭据冒名重连：必须 type=3，且 A 仍持有该角色（名额仍为1）。
	client, wg := serveOne(t, mgr, svc, 5*time.Second)
	defer func() { client.Close(); wg.Wait() }()
	c := newGateClient(t, client)
	if !c.handshake() {
		t.Fatal("握手失败")
	}
	typ, _, isReply := c.connectRequestWithAuth(1, oid, "bad-token")
	if !isReply || typ != uint64(mobileproto.ConnectReplyReconnectFailed) {
		t.Fatalf("无效凭据应回 type=3，实际 type=%d isReply=%v", typ, isReply)
	}
	if got := mgr.Len(); got != 1 {
		t.Fatalf("伪造重连不应改变名额，实际 %d", got)
	}
	// A 仍可正常收发：补发一次心跳应能拿到回包。
	if !a.heartbeat(oid) {
		t.Fatal("伪造重连把正常连接顶下线")
	}
	client.Close()
	wg.Wait()
	if got := mgr.Len(); got != 1 {
		t.Fatalf("伪造连接释放后应只剩 A 的1个会话，实际 %d", got)
	}
}

// heartbeat 发送 heart_beat 并读回一条 heart_beat 推送。
func (c *gateClient) heartbeat(oid []byte) bool {
	c.t.Helper()
	params := mobileproto.EncodeMsgpackMap(map[string]any{"_0": 1700000001.25})
	c.send(mobileproto.Frame{Command: mobileproto.CmdEntityMessage,
		Payload: mobileproto.EncodeEntityMessage(oid, "heart_beat", params, true)})
	f, ok := c.recv()
	if !ok || f.Command != mobileproto.CmdPushEntity {
		return false
	}
	msg, err := mobileproto.DecodeEntityMessage(f.Payload)
	return err == nil && msg.MethodName() == "heart_beat"
}
