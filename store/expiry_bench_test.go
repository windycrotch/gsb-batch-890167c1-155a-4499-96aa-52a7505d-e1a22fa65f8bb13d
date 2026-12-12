package store

import (
	"testing"
	"time"
)

// buildMixedStore creates a store with n keys, roughly half carrying short
// TTLs, and returns a cleanup func. Active expiry runs on its default tick.
func buildMixedStore(b *testing.B, n int) (*Store, func()) {
	b.Helper()
	s := New(&StoreConfig{GCInterval: 20 * time.Millisecond})
	for i := 0; i < n; i++ {
		key := "key-" + itoaBench(i)
		if i%2 == 0 {
			exp := time.Now().Add(time.Duration(50+i%200) * time.Millisecond)
			if err := s.Set(key, "value", &exp); err != nil {
				b.Fatal(err)
			}
		} else {
			if err := s.Set(key, "value", nil); err != nil {
				b.Fatal(err)
			}
		}
	}
	return s, func() { s.Shutdown() }
}

func itoaBench(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(b[pos:])
}

// BenchmarkKeys_50k measures full keyspace enumeration latency at 50k keys.
func BenchmarkKeys_50k(b *testing.B) {
	s, cleanup := buildMixedStore(b, 50000)
	defer cleanup()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.Keys("*")
	}
}

// BenchmarkCount_50k measures the /stats key count path at 50k keys.
func BenchmarkCount_50k(b *testing.B) {
	s, cleanup := buildMixedStore(b, 50000)
	defer cleanup()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.Count()
	}
}

// BenchmarkGetUnderExpiry_50k keeps a wave of short TTLs expiring while
// hammering GETs, exercising the bounded-lock active expiry path.
func BenchmarkGetUnderExpiry_50k(b *testing.B) {
	s, cleanup := buildMixedStore(b, 50000)
	defer cleanup()

	// Continuously refresh short TTLs on half the keyspace so expiry work is
	// ongoing throughout the measurement.
	stop := make(chan struct{})
	go func() {
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
				exp := time.Now().Add(20 * time.Millisecond)
				_ = s.Set("key-"+itoaBench(i%50000*2), "value", &exp)
				i++
			}
		}
	}()
	defer close(stop)

	b.ResetTimer()
	b.RunParallel(func(pb *testingPBShim) {
		for pb.Next() {
			_, _ = s.Get("key-1") // a long-lived key
		}
	})
}

// testingPBShim is a tiny alias so the parallel benchmark reads naturally;
// testing.PB is the real type used by RunParallel.
type testingPBShim = testing.PB
