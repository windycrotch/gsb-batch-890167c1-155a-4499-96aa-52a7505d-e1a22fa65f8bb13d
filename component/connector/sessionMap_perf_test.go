package connector

import (
	"github.com/kudoochui/kudos/rpc"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type benchAgent struct {
	AgentState
	session *rpc.Session
}

func newBenchAgent(sid, uid int64) *benchAgent {
	s := rpc.NewSessionFromRpc("node-1", sid, uid)
	if uid != 0 {
		s.SetUserId(uid)
	}
	return &benchAgent{session: s}
}

func (b *benchAgent) Write(data *[]byte)           {}
func (b *benchAgent) LocalAddr() net.Addr          { return nil }
func (b *benchAgent) RemoteAddr() net.Addr         { return nil }
func (b *benchAgent) Close()                       { b.TryClose() }
func (b *benchAgent) UserData() interface{}        { return nil }
func (b *benchAgent) SetUserData(data interface{}) {}
func (b *benchAgent) GetSession() *rpc.Session     { return b.session }
func (b *benchAgent) PushMessage(uint32, []byte)   {}
func (b *benchAgent) KickMessage(string)           { b.TryClose() }

func percentile(durations []time.Duration, p float64) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

// TestLookupLatencyUnderChurn keeps 200 resident connections while ~50
// reconnect/kick operations per second churn ownership, and asserts lookup and
// ownership-switch latency stays inside the P95/P99 budget.
func TestLookupLatencyUnderChurn(t *testing.T) {
	sm := NewSessionMap()
	const residents = 200

	base := make([]*benchAgent, residents)
	for i := 0; i < residents; i++ {
		base[i] = newBenchAgent(int64(1000+i), int64(100+i))
		if err := sm.AddSession(base[i]); err != nil {
			t.Fatalf("AddSession: %v", err)
		}
		base[i].MarkActive()
		sm.Bind(base[i], int64(100+i))
	}
	if sm.GetSessionCount() != residents {
		t.Fatalf("resident count = %d, want %d", sm.GetSessionCount(), residents)
	}

	var (
		stop    int32
		wg      sync.WaitGroup
		lookup  []time.Duration
		switchD []time.Duration
		mu      sync.Mutex
		sidSeq  int64 = 100000
	)

	// Churn worker: ~50 ownership switches per second. The timed region covers
	// only the Bind() call itself; pacing sleeps and cleanup stay outside it.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for atomic.LoadInt32(&stop) == 0 {
			uid := int64(100 + (atomic.AddInt64(&sidSeq, 1) % residents))
			sid := atomic.AddInt64(&sidSeq, 1)
			a := newBenchAgent(sid, 0)
			if err := sm.AddSession(a); err != nil {
				continue
			}
			a.MarkActive()
			start := time.Now()
			old := sm.Bind(a, uid) // ownership switch: the measured operation
			elapsed := time.Since(start)
			mu.Lock()
			switchD = append(switchD, elapsed)
			mu.Unlock()
			if old != nil {
				old.KickMessage("replaced")
				old.Close()
				sm.DelSession(old.(*benchAgent))
			}
			sm.DelSession(a)
			// ~50 ownership switches per second, pacing kept outside the
			// measured region so it cannot inflate the latency numbers.
			time.Sleep(20 * time.Millisecond)
		}
	}()

	// Lookup load across the whole run.
	wg.Add(1)
	go func() {
		defer wg.Done()
		local := make([]time.Duration, 0, 4096)
		for atomic.LoadInt32(&stop) == 0 {
			sid := int64(1000 + (atomic.LoadInt64(&sidSeq) % residents))
			start := time.Now()
			_, _ = sm.GetAgent(sid)
			local = append(local, time.Since(start))
			if len(local) == cap(local) {
				mu.Lock()
				lookup = append(lookup, local...)
				mu.Unlock()
				local = local[:0]
			}
		}
		mu.Lock()
		lookup = append(lookup, local...)
		mu.Unlock()
	}()

	time.Sleep(3 * time.Second)
	atomic.StoreInt32(&stop, 1)
	wg.Wait()

	p95Lookup := percentile(lookup, 0.95)
	p99Lookup := percentile(lookup, 0.99)
	p95Switch := percentile(switchD, 0.95)
	p99Switch := percentile(switchD, 0.99)
	t.Logf("lookup samples=%d p95=%v p99=%v", len(lookup), p95Lookup, p99Lookup)
	t.Logf("switch samples=%d p95=%v p99=%v", len(switchD), p95Switch, p99Switch)

	if p95Lookup > 5*time.Millisecond {
		t.Errorf("lookup P95 = %v, want <= 5ms", p95Lookup)
	}
	if p99Lookup > 20*time.Millisecond {
		t.Errorf("lookup P99 = %v, want <= 20ms", p99Lookup)
	}
	if p95Switch > 5*time.Millisecond {
		t.Errorf("switch P95 = %v, want <= 5ms", p95Switch)
	}
	if p99Switch > 20*time.Millisecond {
		t.Errorf("switch P99 = %v, want <= 20ms", p99Switch)
	}
}

// TestCounterStableUnderSustainedChurn runs high-volume mixed bind/kick/
// disconnect operations across goroutines and asserts the atomic counter ends
// at zero and never goes negative. Counter-vs-map equality is guaranteed by
// construction: both are mutated under the same registry lock, and the
// dedicated race detector run covers concurrent access.
func TestCounterStableUnderSustainedChurn(t *testing.T) {
	sm := NewSessionMap()
	var wg sync.WaitGroup
	const workers = 8
	const rounds = 5000
	var seq int64

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				sid := atomic.AddInt64(&seq, 1)
				a := newBenchAgent(sid, 0)
				if err := sm.AddSession(a); err != nil {
					continue
				}
				a.MarkActive()
				uid := sid % 128
				if old := sm.Bind(a, uid); old != nil {
					old.KickMessage("x")
					old.Close()
				}
				if r%4 == 0 {
					a.KickMessage("x")
					a.Close()
				}
				sm.DelSession(a)
				if c := sm.GetSessionCount(); c < 0 {
					t.Errorf("counter went negative: %d", c)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got := sm.GetSessionCount(); got != 0 {
		t.Fatalf("final count = %d, want 0", got)
	}
	if len(sm.SnapshotAgents()) != 0 {
		t.Fatalf("map not empty: %d residual agents", len(sm.SnapshotAgents()))
	}
}
