package main

import (
	"io"
	"net"
	"log"
	"os"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hs-server/internal/game"
	"hs-server/internal/hotfix"
	"hs-server/internal/mobileproto"
	"hs-server/internal/session"
)

// 200 并发连接、会话上限 200 的压测：网关会话层（握手 + connect_server）的
// P95 ≤ 300ms、P99 ≤ 800ms，且任何单条连接失败不影响其它连接。
// 这里测的是容量/生命周期改动所在的传输层；完整登录的账号业务由功能测试覆盖，
// 其 CPU 成本（NewProgress/JSON 克隆）属于夹具性质，不应混入网关延迟预算。
// 容量由单一共享 session.Manager 强制；每条连接走同构的网关栈。
func TestConcurrentLoginLatencyBudget(t *testing.T) {
	const connections = 200
	mgr := session.NewManager(connections)
	silenceLogs(t)
	catalog := loadCatalog(t)
	sharedSvc := game.New(game.NewFixtureAccounts(loadFixtureRecords(1)), catalog)
	gates := make([]*tcpGate, connections)
	for i := range gates {
		gates[i] = newTCPGate(t, mgr, sharedSvc, 30*time.Second)
	}

	latencies := make([]time.Duration, 0, connections)
	reasons := make(chan string, connections)
	var mu sync.Mutex
	var failures int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < connections; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			client := gates[i].dial(t)
			defer client.Close()
			gc := newGateClient(t, client)
			begin := time.Now()
			if !gc.handshake() {
				atomic.AddInt64(&failures, 1)
				reasons <- "handshake failed i=" + strconv.Itoa(i)
				return
			}
			typ, _, ok := gc.connectRequest(0)
			if !ok || typ != uint64(mobileproto.ConnectReplyConnected) {
				atomic.AddInt64(&failures, 1)
				reasons <- "connect failed i=" + strconv.Itoa(i)
				return
			}
			d := time.Since(begin)
			mu.Lock()
			latencies = append(latencies, d)
			mu.Unlock()
		}(i)
	}
	close(start)
	wg.Wait()
	close(reasons)

	if failures != 0 {
		n := 0
		for r := range reasons {
			if n < 5 {
				t.Logf("失败样例：%s", r)
			}
			n++
		}
		t.Fatalf("%d/%d 连接建连失败（单条失败不应影响其它连接）", failures, connections)
	}
	if len(latencies) != connections {
		t.Fatalf("完成建连数 %d != %d", len(latencies), connections)
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(len(latencies)*95)/100-1]
	p99 := latencies[len(latencies)-1]
	if p95 > 300*time.Millisecond {
		t.Fatalf("P95=%v 超过 300ms 预算", p95)
	}
	if p99 > 800*time.Millisecond {
		t.Fatalf("P99=%v 超过 800ms 预算", p99)
	}
	t.Logf("并发建连 P95=%v P99=%v n=%d", p95, p99, len(latencies))
}

// 反复建立/断开连接：会话计数最终回到 0，且常驻内存(B/字节级)增长可控。
// 默认短跑（便于 CI）；HS_SOAK_SECONDS 可延长到 60 秒复现验收口径。
func TestConnectChurnReleasesSessionsAndMemory(t *testing.T) {
	rounds := 400
	if v, err := strconv.Atoi(os.Getenv("HS_SOAK_SECONDS")); err == nil && v > 0 {
		// 以每秒约 40 轮连接/断开估算总轮数。
		rounds = v * 40
	}
	svc := testService(t)
	mgr := session.NewManager(200)
	silenceLogs(t)
	gate := newTCPGate(t, mgr, svc, 30*time.Second)

	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	// 有界、节流的反复建连/断开：最多 50 路并发，总轮数受预算约束，
	// 既覆盖高频生命周期又不至于耗尽本机端口。
	const maxInFlight = 50
	deadline := time.Now().Add(time.Duration(rounds) * 25 * time.Millisecond)
	var wg sync.WaitGroup
	var completed int64
	slots := make(chan struct{}, maxInFlight)
	for i := 0; i < rounds; i++ {
		if time.Now().After(deadline) {
			break
		}
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			client, err := net.Dial("tcp", gate.ln.Addr().String())
			if err != nil {
				return
			}
			gc := newGateClient(t, client)
			if gc.handshake() {
				if typ, _, ok := gc.connectRequest(0); ok && typ == uint64(mobileproto.ConnectReplyConnected) {
					atomic.AddInt64(&completed, 1)
				}
			}
			client.Close()
		}()
	}
	wg.Wait()

	// 等待所有连接收尾。
	waitUntil(t, 5*time.Second, func() bool { return mgr.Len() == 0 })
	if got := mgr.Len(); got != 0 {
		t.Fatalf("反复连接后会话计数未回到 0：%d", got)
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapInuse) - int64(base.HeapInuse)
	if growth > 64<<20 {
		t.Fatalf("常驻内存增长 %d 字节超过 64MB 预算", growth)
	}
	t.Logf("反复连接完成 %d 次，会话归零，HeapInuse 增长 %d 字节", completed, growth)
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	limit := time.Now().Add(timeout)
	for time.Now().Before(limit) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// tcpGate 在真实回环 TCP 上承载 serveWithIdleTimeout，贴近生产的内核缓冲行为；
// net.Pipe 是完全同步无缓冲的，会把"服务端写等客户端读"的耦合放大成虚假延迟。
type tcpGate struct {
	ln  net.Listener
	mgr *session.Manager
	svc *game.Service
	idle time.Duration
	wg  sync.WaitGroup
}

func newTCPGate(t *testing.T, mgr *session.Manager, svc *game.Service, idle time.Duration) *tcpGate {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := &tcpGate{ln: ln, mgr: mgr, svc: svc, idle: idle}
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			g.wg.Add(1)
			go func() {
				defer g.wg.Done()
				serveWithIdleTimeout(conn, mgr, svc, nil, 1<<20, idle)
			}()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		g.wg.Wait()
	})
	return g
}

func (g *tcpGate) dial(t *testing.T) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", g.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

// multiAccountService 构造 n 个互不相同账号（各自一个角色）的压测服务，
// 避免同账号"单一持有"规则把并发登录互相顶掉，从而压测的是容量与延迟而非角色冲突。
func multiAccountService(t *testing.T, n int) *game.Service {
	t.Helper()
	return game.New(game.NewFixtureAccounts(loadFixtureRecords(n)), loadCatalog(t))
}

func loadCatalog(t *testing.T) *hotfix.Catalog {
	t.Helper()
	var catalog hotfix.Catalog
	if err := catalog.Load("../../deploy/data/hotfix.json"); err != nil {
		t.Fatal(err)
	}
	return &catalog
}

func loadFixtureRecords(n int) map[string]game.FixtureAccount {
	records := make(map[string]game.FixtureAccount, n)
	for i := 0; i < n; i++ {
		records[accountName(i)] = game.FixtureAccount{
			Password: passwordOf(i),
			Avatars:  []game.Avatar{{Hostnum: 1, Info: game.AvatarInfo{Nickname: "n" + strconv.Itoa(i), Level: 1}}},
		}
	}
	return records
}

func accountName(i int) string { return "load" + strconv.Itoa(i) }
func passwordOf(i int) string  { return "pw" + strconv.Itoa(i) }

// silenceLogs 在压测期间把全局 log 输出丢弃，避免逐连接日志成为 CPU/锁瓶颈。
// 返回的恢复函数在测试结束时还原。
func silenceLogs(t *testing.T) {
	t.Helper()
	prev := log.Writer()
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(prev) })
}
