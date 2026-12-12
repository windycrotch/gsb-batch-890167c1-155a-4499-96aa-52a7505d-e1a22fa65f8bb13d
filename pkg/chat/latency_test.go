package chat

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
)

// latRecorder records arrival timestamps only for "lat-XXXX" measurement
// frames; warm-up frames are read and counted for drain synchronization.
type latRecorder struct {
	conn  *websocket.Conn
	mu    sync.Mutex
	times []time.Time
	all   int
}

func newLatRecorder(c *websocket.Conn) *latRecorder {
	r := &latRecorder{conn: c}
	go func() {
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			r.mu.Lock()
			r.all++
			if strings.HasPrefix(string(data), "lat-") {
				r.times = append(r.times, time.Now())
			}
			r.mu.Unlock()
		}
	}()
	return r
}

func (r *latRecorder) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.times)
}

func (r *latRecorder) total() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.all
}

func (r *latRecorder) at(i int) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.times[i]
}

func (r *latRecorder) waitN(t *testing.T, n int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if r.len() >= n {
			return
		}
		time.Sleep(50 * time.Microsecond)
	}
	t.Fatalf("latency recorder only received %d/%d frames", r.len(), n)
}

func (r *latRecorder) waitTotal(t *testing.T, n int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if r.total() >= n {
			return
		}
		time.Sleep(50 * time.Microsecond)
	}
	t.Fatalf("recorder drained %d/%d warm frames", r.total(), n)
}

// percentile returns the nearest-rank percentile (p in (0,100]).
func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted))*p/100.0+0.999999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// TestBroadcastLatency is the budget probe: one broadcast to 50 online members
// must complete with P95 latency <= 50ms over real loopback websocket delivery
// (hub fan-out -> per-client queue -> writePump -> socket -> client read).
func TestBroadcastLatency(t *testing.T) {
	const members = 50
	const warmRounds = 20
	const measureRounds = 200

	hub := newTestHub(t)
	srv := startChatServer(t, hub)
	url := wsURL(srv, "/chat")

	conns := make([]*websocket.Conn, members)
	recs := make([]*latRecorder, members)
	for i := 0; i < members; i++ {
		conns[i] = dialChat(t, url)
		recs[i] = newLatRecorder(conns[i])
	}
	waitHubCount(t, hub, members, 5*time.Second)

	// Warm up pumps, sockets and scheduler placement, and wait until every
	// member has drained all warm frames so measurement starts clean.
	for r := 0; r < warmRounds; r++ {
		hub.Broadcast([]byte(fmt.Sprintf("warm-%03d", r)))
	}
	for i := range recs {
		recs[i].waitTotal(t, warmRounds, 5*time.Second)
	}

	samples := make([]time.Duration, 0, measureRounds)
	for r := 0; r < measureRounds; r++ {
		payload := []byte(fmt.Sprintf("lat-%04d", r))
		start := time.Now()
		hub.Broadcast(payload)

		// Wait until every member has received this measurement frame. The
		// r-th lat frame is the current round for every client because rounds
		// are sequential and delivery is ordered per connection.
		for i := range recs {
			recs[i].waitN(t, r+1, 5*time.Second)
		}
		slowest := start
		for i := range recs {
			arrival := recs[i].at(r)
			if arrival.After(slowest) {
				slowest = arrival
			}
		}
		samples = append(samples, slowest.Sub(start))
	}

	p50 := percentile(samples, 50)
	p95 := percentile(samples, 95)
	p99 := percentile(samples, 99)
	var max time.Duration
	for _, s := range samples {
		if s > max {
			max = s
		}
	}
	t.Logf("broadcast to %d members over %d rounds: p50=%v p95=%v p99=%v max=%v",
		members, measureRounds, p50, p95, p99, max)

	if p95 > 50*time.Millisecond {
		t.Fatalf("P95 broadcast latency %v exceeds 50ms budget (p50=%v p99=%v max=%v)", p95, p50, p99, max)
	}
	_ = conns
}
