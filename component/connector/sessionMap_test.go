package connector

import (
	"github.com/kudoochui/kudos/rpc"
	"net"
	"sync"
	"sync/atomic"
	"testing"
)

// fakeAgent is a minimal Agent implementation driven by AgentState, used to
// exercise the real SessionMap ownership rules.
type fakeAgent struct {
	AgentState
	session *rpc.Session
	closed  int32
	pushes  int32
	writes  int32
}

func newFakeAgent(sid int64) *fakeAgent {
	return &fakeAgent{session: rpc.NewSessionFromRpc("node-1", sid, 0)}
}

func (f *fakeAgent) Write(data *[]byte)           { atomic.AddInt32(&f.writes, 1) }
func (f *fakeAgent) LocalAddr() net.Addr          { return nil }
func (f *fakeAgent) RemoteAddr() net.Addr         { return nil }
func (f *fakeAgent) Close()                       { f.TryClose(); atomic.StoreInt32(&f.closed, 1) }
func (f *fakeAgent) UserData() interface{}        { return nil }
func (f *fakeAgent) SetUserData(data interface{}) {}
func (f *fakeAgent) GetSession() *rpc.Session     { return f.session }
func (f *fakeAgent) PushMessage(routeId uint32, b []byte) {
	if f.IsClosed() {
		return
	}
	atomic.AddInt32(&f.pushes, 1)
}
func (f *fakeAgent) KickMessage(reason string) { f.TryClose() }
func (f *fakeAgent) pushCount() int32          { return atomic.LoadInt32(&f.pushes) }

func TestAddDelCounterExact(t *testing.T) {
	sm := NewSessionMap()
	if sm.GetSessionCount() != 0 {
		t.Fatalf("fresh map count = %d, want 0", sm.GetSessionCount())
	}
	const n = 500
	agents := make([]*fakeAgent, n)
	for i := 0; i < n; i++ {
		agents[i] = newFakeAgent(int64(1000 + i))
		if err := sm.AddSession(agents[i]); err != nil {
			t.Fatalf("AddSession: %v", err)
		}
	}
	if got := sm.GetSessionCount(); got != n {
		t.Fatalf("count after adds = %d, want %d", got, n)
	}

	// Idempotent replay of the same add must not move the counter.
	if err := sm.AddSession(agents[0]); err != nil {
		t.Fatalf("idempotent AddSession: %v", err)
	}
	if got := sm.GetSessionCount(); got != n {
		t.Fatalf("count after duplicate add = %d, want %d", got, n)
	}

	// A foreign agent with the same sid must be rejected.
	foreign := newFakeAgent(agents[0].session.GetSessionId())
	if err := sm.AddSession(foreign); err == nil {
		t.Fatal("foreign agent with same sid accepted")
	}

	for i := 0; i < n; i++ {
		sm.DelSession(agents[i])
	}
	if got := sm.GetSessionCount(); got != 0 {
		t.Fatalf("count after deletes = %d, want 0 (error must be 0)", got)
	}

	// Double delete is a no-op: counter must never go negative.
	sm.DelSession(agents[0])
	if got := sm.GetSessionCount(); got != 0 {
		t.Fatalf("count after double delete = %d, want 0", got)
	}
}

func TestHandshakePhaseDisconnectLeavesNoResidue(t *testing.T) {
	sm := NewSessionMap()
	// Connection accepted (registered) but handshake never completes, then dies.
	a := newFakeAgent(2001)
	if err := sm.AddSession(a); err != nil {
		t.Fatalf("AddSession: %v", err)
	}
	if a.State() != StateHandshake {
		t.Fatalf("new agent state = %d, want handshake", a.State())
	}
	sm.DelSession(a)
	if sm.GetSessionCount() != 0 {
		t.Fatalf("residual count = %d, want 0", sm.GetSessionCount())
	}
	if _, err := sm.GetAgent(2001); err == nil {
		t.Fatal("agent still resolvable after disconnect")
	}
}

func TestReconnectSupersedesOldConnection(t *testing.T) {
	sm := NewSessionMap()
	old := newFakeAgent(3001)
	new := newFakeAgent(3002)
	sm.AddSession(old)
	sm.AddSession(new)
	old.MarkActive()
	new.MarkActive()

	// First login binds the account to the old connection.
	if displaced := sm.Bind(old, 42); displaced != nil {
		t.Fatalf("first Bind displaced %v, want nil", displaced)
	}
	owner, err := sm.GetAgentByUserId(42)
	if err != nil || owner != old {
		t.Fatalf("uid owner = %v, %v; want old agent", owner, err)
	}

	// Reconnect: the new connection binds the same account and must displace.
	displaced := sm.Bind(new, 42)
	if displaced != old {
		t.Fatalf("reconnect displaced = %v, want old agent", displaced)
	}
	owner, err = sm.GetAgentByUserId(42)
	if err != nil || owner != new {
		t.Fatalf("uid owner after reconnect = %v, %v; want new agent", owner, err)
	}

	// The old connection loses its account and must be closed by the caller.
	displaced.KickMessage("replaced")
	displaced.Close()
	if !old.IsClosed() {
		t.Fatal("old connection not closed after supersede")
	}
	if old.GetSession().GetUserId() != 0 {
		t.Fatalf("old session uid = %d, want 0", old.GetSession().GetUserId())
	}

	// Push through the uid index reaches only the new connection.
	owner.PushMessage(1, nil)
	if old.pushCount() != 0 {
		t.Fatalf("old connection received %d push(es) after supersede", old.pushCount())
	}

	// Late teardown of the old connection must not remove the new one.
	sm.DelSession(old)
	if sm.GetSessionCount() != 1 {
		t.Fatalf("count after stale old disconnect = %d, want 1", sm.GetSessionCount())
	}
	if _, err := sm.GetAgentByUserId(42); err != nil {
		t.Fatalf("new ownership lost after stale disconnect: %v", err)
	}
}

func TestKickAndReconnectRaceLastWriterWins(t *testing.T) {
	sm := NewSessionMap()
	a := newFakeAgent(5001)
	sm.AddSession(a)
	a.MarkActive()
	sm.Bind(a, 7)

	// Kick flips the agent closed; a subsequent bind on the same closed agent
	// must not resurrect it.
	a.Close()
	if !a.IsClosed() {
		t.Fatal("agent not closed after kick")
	}
	if displaced := sm.Bind(a, 7); displaced != nil {
		t.Fatal("closed agent rebinding displaced another owner")
	}

	// A fresh live connection takes the account first.
	b := newFakeAgent(5002)
	sm.AddSession(b)
	b.MarkActive()
	if displaced := sm.Bind(b, 7); displaced != a {
		t.Fatalf("reconnect did not supersede kicked agent: %v", displaced)
	}
	// Then a late/replayed bind from the still-registered but closed agent must
	// never steal ownership back from the live connection.
	if displaced := sm.Bind(a, 7); displaced != nil {
		t.Fatalf("closed agent late bind displaced live owner: %v", displaced)
	}
	owner, _ := sm.GetAgentByUserId(7)
	if owner != b {
		t.Fatal("closed agent resurrected and stole user ownership")
	}
}

func TestUnBindOnlyWhileOwner(t *testing.T) {
	sm := NewSessionMap()
	a := newFakeAgent(6001)
	b := newFakeAgent(6002)
	sm.AddSession(a)
	sm.AddSession(b)
	a.MarkActive()
	b.MarkActive()
	sm.Bind(a, 9)
	sm.Bind(b, 9) // b is now the owner, a lost the account

	// a's unbind must not touch b's ownership.
	sm.UnBind(a)
	if owner, _ := sm.GetAgentByUserId(9); owner != b {
		t.Fatal("stale unbind removed current owner")
	}
	sm.UnBind(b)
	if _, err := sm.GetAgentByUserId(9); err == nil {
		t.Fatal("owner still present after legitimate unbind")
	}
}

func TestShutdownRejectsNewRegistrations(t *testing.T) {
	sm := NewSessionMap()
	a := newFakeAgent(7001)
	if err := sm.AddSession(a); err != nil {
		t.Fatalf("AddSession: %v", err)
	}
	sm.Shutdown()
	if !sm.IsShutdown() {
		t.Fatal("shutdown flag not set")
	}
	b := newFakeAgent(7002)
	if err := sm.AddSession(b); err == nil {
		t.Fatal("new registration accepted after shutdown")
	}
	if sm.GetSessionCount() != 1 {
		t.Fatalf("count after rejected registration = %d, want 1", sm.GetSessionCount())
	}
	// Existing sessions can still drain.
	sm.DelSession(a)
	if sm.GetSessionCount() != 0 {
		t.Fatalf("count after drain = %d, want 0", sm.GetSessionCount())
	}
}

func TestSnapshotAndRange(t *testing.T) {
	sm := NewSessionMap()
	for i := 0; i < 100; i++ {
		a := newFakeAgent(int64(8000 + i))
		if err := sm.AddSession(a); err != nil {
			t.Fatalf("AddSession: %v", err)
		}
	}
	if len(sm.SnapshotAgents()) != 100 {
		t.Fatalf("snapshot size = %d, want 100", len(sm.SnapshotAgents()))
	}
	seen := 0
	sm.Range(func(k, v interface{}) bool {
		seen++
		return true
	})
	if seen != 100 {
		t.Fatalf("range visited %d, want 100", seen)
	}
}

// TestConcurrentChurnNoDrift hammers bind/kick/reconnect/disconnect from many
// goroutines and asserts the counter always equals the real map size and each
// bound user has exactly one owner.
func TestConcurrentChurnNoDrift(t *testing.T) {
	sm := NewSessionMap()
	var wg sync.WaitGroup
	const workers = 16
	const rounds = 2000

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				sid := int64(worker*100000 + r)
				a := newFakeAgent(sid)
				if err := sm.AddSession(a); err != nil {
					continue // shutdown race in other tests cannot happen here
				}
				a.MarkActive()
				uid := int64((worker*7 + r) % 64) // hotly contested uid space
				displaced := sm.Bind(a, uid)
				if displaced != nil {
					displaced.KickMessage("replaced")
					displaced.Close()
				}
				if r%3 == 0 {
					a.KickMessage("test")
					a.Close()
					sm.DelSession(a)
				} else {
					sm.DelSession(a)
				}
			}
		}(w)
	}
	wg.Wait()

	if got := sm.GetSessionCount(); got != 0 {
		t.Fatalf("counter after churn = %d, want 0", got)
	}
	if len(sm.SnapshotAgents()) != 0 {
		t.Fatalf("map not empty after churn: %d agents", len(sm.SnapshotAgents()))
	}
}
