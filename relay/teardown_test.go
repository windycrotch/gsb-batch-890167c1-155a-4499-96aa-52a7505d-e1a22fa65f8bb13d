package relay

import (
	"encoding/binary"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func waitForTeardown(t *testing.T, r *Relay, name string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for r.ChannelExists(name) {
		if time.Now().After(deadline) {
			t.Fatalf("teardown of channel %q did not converge", name)
		}
		time.Sleep(time.Millisecond)
	}
}

// All subscribers must observe the upstream end shortly after the
// publisher disconnects instead of blocking forever.
func TestRelayImpl_SubscribersNotifiedOnPublisherClose(t *testing.T) {
	config := RelayConfig{BufferSize: 50, PacketSize: 4}
	relay := NewRelay(&config)

	pub, err := relay.Publish("test-notify")
	if err != nil {
		t.Fatal(err)
	}

	const numSubs = 50
	errs := make(chan error, numSubs)
	for range numSubs {
		sub, unsub, err := relay.Subscribe("test-notify")
		if err != nil {
			t.Fatal(err)
		}
		defer unsub()
		go func(s *Subscriber) {
			_, err := s.Read()
			errs <- err
		}(sub)
	}

	close(pub)

	timeout := time.After(300 * time.Millisecond)
	for range numSubs {
		select {
		case err := <-errs:
			if err == nil {
				t.Error("expected subscriber to observe upstream end")
			}
		case <-timeout:
			t.Fatal("subscriber was not notified within 300ms of publisher close")
		}
	}
	waitForTeardown(t, relay, "test-notify")
}

// After teardown completed, the same name must be publishable again
// immediately and forwarding must work.
func TestRelayImpl_RepublishAfterTeardown(t *testing.T) {
	config := RelayConfig{BufferSize: 50, PacketSize: 4}
	relay := NewRelay(&config)

	pub, err := relay.Publish("test-republish")
	if err != nil {
		t.Fatal(err)
	}
	oldSub, _, err := relay.Subscribe("test-republish")
	if err != nil {
		t.Fatal(err)
	}
	close(pub)
	waitForTeardown(t, relay, "test-republish")

	// old subscriber must not read stale data from the old channel
	if got, err := oldSub.Read(); err == nil || got != nil {
		t.Errorf("old subscriber read stale data: buf=%v err=%v", got, err)
	}

	// re-publish must succeed immediately after teardown
	pub2, err := relay.Publish("test-republish")
	if err != nil {
		t.Fatalf("re-publish after teardown failed: %v", err)
	}
	sub, _, err := relay.Subscribe("test-republish")
	if err != nil {
		t.Fatal(err)
	}

	data := []byte{1, 2, 3, 4}
	buf := relay.AcquireBuffer()
	copy(buf.Bytes(), data)
	buf.Resize(4)
	pub2 <- buf

	got, err := sub.Read()
	if err != nil {
		t.Fatalf("forwarding on re-published channel broken: %v", err)
	}
	got.Release()
	close(pub2)
	waitForTeardown(t, relay, "test-republish")
}

// Repeatedly publish, disconnect and reconnect the same channel.
// Afterwards statistics must be consistent and goroutines must
// return to the baseline.
func TestRelayImpl_PublishCloseStorm(t *testing.T) {
	config := RelayConfig{BufferSize: 1024, PacketSize: 4}
	relay := NewRelay(&config)
	data := []byte{1, 2, 3, 4}

	baseline := runtime.NumGoroutine()
	var prevCreated time.Time

	const rounds = 200
	for i := range rounds {
		pub, err := relay.Publish("test-storm")
		if err != nil {
			t.Fatalf("round %d: publish failed: %v", i, err)
		}
		sub, unsub, err := relay.Subscribe("test-storm")
		if err != nil {
			t.Fatalf("round %d: subscribe failed: %v", i, err)
		}

		stats := relay.GetStatistics()
		if len(stats) != 1 {
			t.Fatalf("round %d: expected 1 stream, got %d", i, len(stats))
		}
		if stats[0].Clients != 1 {
			t.Fatalf("round %d: expected 1 client, got %d", i, stats[0].Clients)
		}
		if stats[0].Created.Before(prevCreated) {
			t.Fatalf("round %d: created timestamp moved backwards", i)
		}
		prevCreated = stats[0].Created

		for range 4 {
			buf := relay.AcquireBuffer()
			copy(buf.Bytes(), data)
			buf.Resize(4)
			pub <- buf
		}
		for range 4 {
			got, err := sub.Read()
			if err != nil {
				t.Fatalf("round %d: read failed: %v", i, err)
			}
			got.Release()
		}
		unsub()
		close(pub)
		waitForTeardown(t, relay, "test-storm")
	}

	if stats := relay.GetStatistics(); len(stats) != 0 {
		t.Errorf("expected no streams after storm, got %d", len(stats))
	}

	// goroutines must settle back to the baseline
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseline+2 {
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: baseline=%d now=%d", baseline, runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Concurrent publish/close/reconnect on the same channel name.
func TestRelayImpl_ConcurrentPublishClose(t *testing.T) {
	config := RelayConfig{BufferSize: 1024, PacketSize: 4}
	relay := NewRelay(&config)
	data := []byte{1, 2, 3, 4}

	const workers = 8
	const rounds = 25 // 200 publish attempts in total

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range rounds {
				pub, err := relay.Publish("test-concurrent")
				if err == ErrStreamAlreadyExists {
					// teardown of the previous channel still in
					// progress, this rejection is expected
					continue
				}
				if err != nil {
					t.Errorf("publish failed: %v", err)
					return
				}
				sub, unsub, err := relay.Subscribe("test-concurrent")
				if err == nil {
					buf := relay.AcquireBuffer()
					copy(buf.Bytes(), data)
					buf.Resize(4)
					pub <- buf
					got, _ := sub.Read()
					got.Release()
					unsub()
				}
				close(pub)
			}
		}()
	}
	wg.Wait()
	waitForTeardown(t, relay, "test-concurrent")

	stats := relay.GetStatistics()
	if len(stats) != 0 {
		t.Errorf("expected no streams after concurrent storm, got %d", len(stats))
	}
	for _, s := range stats {
		if s.Clients < 0 {
			t.Errorf("negative client count for %q: %d", s.Name, s.Clients)
		}
	}
}

// Closing a channel twice must be a safe no-op.
func TestChannel_DoubleClose(t *testing.T) {
	ch := NewChannel("test-double-close", 1)
	sub, _ := ch.Sub()

	ch.Close()
	ch.Close() // must not panic or corrupt state

	if _, err := sub.Read(); err == nil {
		t.Error("subscriber channel should be closed after Close")
	}
	if got := ch.Stats().clients; got != 0 {
		t.Errorf("expected 0 clients after double close, got %d", got)
	}
}

// Reading after teardown must return an error, never stale buffers.
func TestChannel_NoStaleDataAfterClose(t *testing.T) {
	ch := NewChannel("test-no-stale", 10)
	pool := NewBufferPool(4)
	sub, _ := ch.Sub()

	buf := pool.Get()
	buf.Resize(4)
	ch.Pub(buf)
	ch.Close()

	if got, err := sub.Read(); err == nil || got != nil {
		t.Errorf("read after close returned stale data: buf=%v err=%v", got, err)
	}
}

// Subscribing to an already closed channel must yield a subscriber
// that errors immediately without touching statistics.
func TestChannel_SubAfterClose(t *testing.T) {
	ch := NewChannel("test-sub-after-close", 1)
	ch.Close()

	sub, unsub := ch.Sub()
	if _, err := sub.Read(); err == nil {
		t.Error("expected error reading from subscriber on closed channel")
	}
	unsub() // must not panic
	if got := ch.Stats().clients; got != 0 {
		t.Errorf("expected 0 clients, got %d", got)
	}
}

// Unsubscribing concurrently with Close must be safe.
func TestChannel_ConcurrentUnsubAndClose(t *testing.T) {
	for range 100 {
		ch := NewChannel("test-unsub-close", 1)
		sub, unsub := ch.Sub()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			ch.Close()
		}()
		go func() {
			defer wg.Done()
			unsub()
		}()
		wg.Wait()

		if _, err := sub.Read(); err == nil {
			t.Error("expected error reading after close/unsub")
		}
		if got := ch.Stats().clients; got != 0 {
			t.Fatalf("expected 0 clients, got %d", got)
		}
	}
}

// A subscriber dropped on overflow and later unsubscribed must not
// drive the client counters negative.
func TestChannel_OverflowUnsubNoNegativeCount(t *testing.T) {
	ch := NewChannel("test-overflow-unsub", 1)
	sub, unsub := ch.Sub()
	pool := NewBufferPool(1)

	// overflow the subscriber so it gets dropped
	for range cap(sub.ch) + 1 {
		buf := pool.Get()
		buf.Resize(0)
		ch.Pub(buf)
	}
	if got := ch.Stats().clients; got != 0 {
		t.Fatalf("expected 0 clients after overflow drop, got %d", got)
	}

	unsub() // must not decrement counters again
	if got := ch.Stats().clients; got != 0 {
		t.Errorf("expected 0 clients after unsub, got %d", got)
	}
	if got := testutil.ToFloat64(ch.activeClients); got != 0 {
		t.Errorf("active_clients gauge = %v, want 0", got)
	}
	ch.Close()
}

// The created_timestamp metric must be exported in seconds.
func TestChannel_CreatedTimestampInSeconds(t *testing.T) {
	before := time.Now().Unix()
	ch := NewChannel("test-created-ts", 1)
	after := time.Now().Unix()

	got := testutil.ToFloat64(ch.createdTimestamp)
	if got < float64(before) || got > float64(after)+1 {
		t.Errorf("created_timestamp_seconds = %v, want between %d and %d", got, before, after)
	}
	ch.Close()
}

// With 50 subscribers on one channel, the P95 forwarding latency
// observed by readers must stay below 50ms.
func TestRelayImpl_ForwardingLatency(t *testing.T) {
	config := RelayConfig{BufferSize: 384000, PacketSize: 1316}
	relay := NewRelay(&config)

	pub, err := relay.Publish("test-perf")
	if err != nil {
		t.Fatal(err)
	}

	const numSubs = 50
	var mu sync.Mutex
	latencies := make([]time.Duration, 0, 20000)

	var wg sync.WaitGroup
	for range numSubs {
		sub, _, err := relay.Subscribe("test-perf")
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func(s *Subscriber) {
			defer wg.Done()
			for {
				buf, err := s.Read()
				if err != nil {
					return
				}
				sent := int64(binary.BigEndian.Uint64(buf.Bytes()))
				mu.Lock()
				latencies = append(latencies, time.Since(time.Unix(0, sent)))
				mu.Unlock()
				buf.Release()
			}
		}(sub)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		buf := relay.AcquireBuffer()
		binary.BigEndian.PutUint64(buf.Bytes(), uint64(time.Now().UnixNano()))
		buf.Resize(8)
		pub <- buf
		time.Sleep(5 * time.Millisecond)
	}
	close(pub)
	wg.Wait()
	waitForTeardown(t, relay, "test-perf")

	if len(latencies) == 0 {
		t.Fatal("no buffers were forwarded")
	}
	slices.Sort(latencies)
	p95 := latencies[len(latencies)*95/100]
	t.Logf("forwarded %d buffers, P95 latency = %v", len(latencies), p95)
	if p95 > 50*time.Millisecond {
		t.Errorf("P95 forwarding latency = %v, want <= 50ms", p95)
	}
}
