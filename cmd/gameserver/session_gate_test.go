package main

import (
	"encoding/json"
	"net"
	"sync"
	"testing"
	"time"

	"hs-server/internal/game"
	"hs-server/internal/mobileproto"
	"hs-server/internal/session"
)

// gateClient 复刻最小客户端握手：seed → session_key → connect_server → quick_login，
// 用来在进程内驱动真实 serveWithIdleTimeout。
type gateClient struct {
	t    *testing.T
	conn net.Conn
	r, w *rc4
}

func newGateClient(t *testing.T, conn net.Conn) *gateClient {
	return &gateClient{t: t, conn: conn}
}

func (c *gateClient) send(f mobileproto.Frame) {
	c.t.Helper()
	wire, err := mobileproto.Encode(f, 1<<20)
	if err != nil {
		c.t.Fatal(err)
	}
	if c.w != nil {
		enc := make([]byte, len(wire))
		c.w.xor(enc, wire)
		wire = enc
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.conn.Write(wire); err != nil {
		c.t.Fatalf("写入失败：%v", err)
	}
}

// recv 读一个完整帧；连接关闭或超时返回 ok=false。
func (c *gateClient) recv() (mobileproto.Frame, bool) {
	c.t.Helper()
	header := make([]byte, 6)
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := readFull(c.conn, header); err != nil {
		return mobileproto.Frame{}, false
	}
	if c.r != nil {
		clear := make([]byte, len(header))
		c.r.xor(clear, header)
		header = clear
	}
	total := int(header[0]) | int(header[1])<<8 | int(header[2])<<16 | int(header[3])<<24
	if total < 2 {
		return mobileproto.Frame{}, false
	}
	payload := make([]byte, total-2)
	if _, err := readFull(c.conn, payload); err != nil {
		return mobileproto.Frame{}, false
	}
	if c.r != nil {
		clear := make([]byte, len(payload))
		c.r.xor(clear, payload)
		payload = clear
	}
	return mobileproto.Frame{Command: uint16(header[4]) | uint16(header[5])<<8, Payload: payload}, true
}

func readFull(conn net.Conn, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := conn.Read(buf[n:])
		if err != nil {
			return n, err
		}
		n += m
	}
	return n, nil
}

// handshake 完成 seed/session_key 并开启双向 RC4。
func (c *gateClient) handshake() bool {
	c.t.Helper()
	c.send(mobileproto.Frame{Command: mobileproto.CmdSeedRequest})
	if f, ok := c.recv(); !ok || f.Command != mobileproto.CmdSeedReply {
		return false
	}
	var sk []byte
	sk = mobileproto.AppendField(sk, 2, 2, []byte("0123456789abcdefghij"))
	encStr := mobileproto.AppendField(nil, 1, 2, sk)
	c.send(mobileproto.Frame{Command: mobileproto.CmdSessionKey, Payload: encStr})
	// session_key 明文发出；此后 rx 期待密文（含 ok）、tx 加密。
	key := []byte("0123456789abcdefghij")
	c.r, c.w = newRC4(key), newRC4(key)
	if f, ok := c.recv(); !ok || f.Command != mobileproto.CmdSessionKeyOK {
		return false
	}
	return true
}

// connectRequest 发送 connect_server(type)，返回 connect_reply 的 type 与 Account 实体 ID。
// 进入成功时服务端会连发 create_entity(Account)，这里一并读掉，避免同步管道阻塞。
func (c *gateClient) connectRequest(reqType uint64) (replyType uint64, accountID []byte, ok bool) {
	c.t.Helper()
	payload := mobileproto.AppendVarintField(mobileproto.AppendField(nil, 3, 2, []byte("device-test")), 2, reqType)
	c.send(mobileproto.Frame{Command: mobileproto.CmdConnectServer, Payload: payload})
	f, ok := c.recv()
	if !ok {
		return 0, nil, false
	}
	fields, _ := mobileproto.Fields(f.Payload)
	typ, _ := mobileproto.First(fields, 2)
	id, _ := mobileproto.First(fields, 3)
	if typ.Varint == uint64(mobileproto.ConnectReplyConnected) {
		// 消费紧随其后的 create_entity(Account)。
		if _, ok := c.recv(); !ok {
			return typ.Varint, nil, false
		}
	}
	return typ.Varint, append([]byte(nil), id.Bytes...), f.Command == mobileproto.CmdConnectReply
}

// login 用下发 Account 实体 ID 发 quick_login，读推送直到 create_entity(Avatar)，
// 返回角色 OID；若先收到 login_result 失败则返回其错误码。
func (c *gateClient) login(accountID []byte, account, password string) (oid []byte, retCode int, ok bool) {
	c.t.Helper()
	clientInfo := map[string]any{
		"hostnum": int64(1), "account": account, "password": password,
		"hotfix_index": int64(0), "need_guide_ids": []any{}, "conn_type": int64(0),
	}
	params := mobileproto.EncodeMsgpackMap(map[string]any{"_0": clientInfo})
	c.send(mobileproto.Frame{Command: mobileproto.CmdEntityMessage,
		Payload: mobileproto.EncodeEntityMessage(accountID, "quick_login", params, true)})
	for {
		f, ok := c.recv()
		if !ok {
			return nil, 0, false
		}
		switch f.Command {
		case mobileproto.CmdCreateEntity:
			fields, _ := mobileproto.Fields(f.Payload)
			typ, _ := mobileproto.First(fields, 2)
			sub, _ := mobileproto.Fields(typ.Bytes)
			name, _ := mobileproto.First(sub, 1)
			if string(name.Bytes) == "Avatar" {
				id, _ := mobileproto.First(fields, 3)
				return append([]byte(nil), id.Bytes...), 0, true
			}
		case mobileproto.CmdPushEntity:
			if code, name := pushReturnCode(c.t, f); name == "login_result" {
				return nil, code, false
			}
		}
	}
}

func pushReturnCode(t *testing.T, f mobileproto.Frame) (int, string) {
	t.Helper()
	msg, err := mobileproto.DecodeEntityMessage(f.Payload)
	if err != nil {
		return 0, ""
	}
	if msg.MethodName() != "login_result" {
		return 0, msg.MethodName()
	}
	raw, err := mobileproto.DecodeMsgpackToJSON(msg.Parameters)
	if err != nil {
		return 0, "login_result"
	}
	var args map[string]json.RawMessage
	if json.Unmarshal(raw, &args) != nil {
		return 0, "login_result"
	}
	var code int
	_ = json.Unmarshal(args["_0"], &code)
	return code, "login_result"
}

// serveOne 用 net.Pipe 承载一条真实 serveWithIdleTimeout。
func serveOne(t *testing.T, mgr *session.Manager, svc *game.Service, idle time.Duration) (net.Conn, *sync.WaitGroup) {
	t.Helper()
	server, client := net.Pipe()
	wg := &sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		serveWithIdleTimeout(server, mgr, svc, nil, 1<<20, idle)
	}()
	return client, wg
}

// 容量已满：新连接必须收到 connect_reply(5)+原因，而不是静默断开。
func TestGateRejectsWhenCapacityFullWithExplicitReply(t *testing.T) {
	svc := testService(t)
	mgr := session.NewManager(1)
	if _, err := mgr.Acquire("occupied", ""); err != nil {
		t.Fatal(err)
	}
	client, wg := serveOne(t, mgr, svc, 5*time.Second)
	defer func() { client.Close(); wg.Wait() }()
	gc := newGateClient(t, client)
	if !gc.handshake() {
		t.Fatal("握手失败")
	}
	typ, _, isReply := gc.connectRequest(0)
	if !isReply {
		t.Fatal("容量满时未收到 connect_reply，属静默断开")
	}
	if typ != uint64(mobileproto.ConnectReplyServerFull) {
		t.Fatalf("拒绝类型应为 %d，实际 %d", mobileproto.ConnectReplyServerFull, typ)
	}
	// 拒绝帧已带原因字段；随后连接应被关闭。
	if _, ok := gc.recv(); ok {
		t.Fatal("拒绝后连接仍可继续收发")
	}
}

// 空闲超时结束时名额释放，后续连接能正常进入。
func TestGateIdleTimeoutReleasesSlot(t *testing.T) {
	svc := testService(t)
	mgr := session.NewManager(1)
	first, wgFirst := serveOne(t, mgr, svc, 200*time.Millisecond)
	gc1 := newGateClient(t, first)
	if !gc1.handshake() {
		t.Fatal("首连接握手失败")
	}
	if typ, _, ok := gc1.connectRequest(0); !ok || typ != uint64(mobileproto.ConnectReplyConnected) {
		t.Fatalf("首连接应进入，实际 type=%d ok=%v", typ, ok)
	}
	// 不续期，等待空闲回收。
	deadline := time.After(3 * time.Second)
	for mgr.Len() != 0 {
		select {
		case <-deadline:
			t.Fatalf("空闲超时后名额未释放：len=%d", mgr.Len())
		case <-time.After(20 * time.Millisecond):
		}
	}
	first.Close()
	wgFirst.Wait()

	second, wgSecond := serveOne(t, mgr, svc, 3*time.Second)
	defer func() { second.Close(); wgSecond.Wait() }()
	gc2 := newGateClient(t, second)
	if !gc2.handshake() {
		t.Fatal("回收后新连接握手失败")
	}
	if typ, _, ok := gc2.connectRequest(0); !ok || typ != uint64(mobileproto.ConnectReplyConnected) {
		t.Fatalf("回收后应可进入，实际 type=%d ok=%v", typ, ok)
	}
}

// 客户端主动断开后名额立即释放。
func TestGateClientDisconnectReleasesSlot(t *testing.T) {
	svc := testService(t)
	mgr := session.NewManager(1)
	client, wg := serveOne(t, mgr, svc, 5*time.Second)
	gc := newGateClient(t, client)
	if !gc.handshake() {
		t.Fatal("握手失败")
	}
	if typ, _, ok := gc.connectRequest(0); !ok || typ != uint64(mobileproto.ConnectReplyConnected) {
		t.Fatalf("应可进入，实际 type=%d ok=%v", typ, ok)
	}
	client.Close()
	wg.Wait()
	if mgr.Len() != 0 {
		t.Fatalf("客户端断开后名额未释放：%d", mgr.Len())
	}
}

// 写失败（对端关闭导致写出错）也必须回收名额：用小写缓冲与关闭读端模拟。
func TestGateWriteFailureReleasesSlot(t *testing.T) {
	svc := testService(t)
	mgr := session.NewManager(1)
	server, client := net.Pipe()
	wg := &sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		serveWithIdleTimeout(server, mgr, svc, nil, 1<<20, 5*time.Second)
	}()
	gc := newGateClient(t, client)
	if !gc.handshake() {
		t.Fatal("握手失败")
	}
	// 触发一次服务端向已关闭对端的写入：先发 connect_server 占名额，再阻断读取。
	go func() {
		// 读掉 connect_reply 后立刻关闭，使服务端后续写（Tick/响应）失败。
		gc.recv()
	}()
	gc.send(mobileproto.Frame{Command: mobileproto.CmdConnectServer, Payload: mobileproto.AppendVarintField(nil, 2, 0)})
	time.Sleep(50 * time.Millisecond)
	client.Close()
	wg.Wait()
	if mgr.Len() != 0 {
		t.Fatalf("写失败后名额未释放：%d", mgr.Len())
	}
}
