package license

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	domain "github.com/amirhdev/ebook-lcp-server/internal/domain/lcp"
)

// TestConcurrentRevokeUpdateLatencyBudget exercises 200 concurrent
// revoke/reschedule requests against the in-memory repository and asserts the
// service stays well under the contractual P95 (300ms) / P99 (800ms) ceilings.
// It is a guard against accidental O(n) work or lock contention regressions in
// the hot path, not a substitute for a full network load test.
func TestConcurrentRevokeUpdateLatencyBudget(t *testing.T) {
	const (
		licenses = 20
		workers  = 200
	)

	repo := newFakeLicenseRepo()
	for i := 0; i < licenses; i++ {
		id := licenseID(i)
		if err := repo.Save(context.Background(), &domain.License{ID: id, Status: domain.StatusReady}); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	uc := &licenseUsecase{
		repo:  repo,
		lcp:   &fakeLCPService{},
		hooks: &fakeWebhookPublisher{},
	}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		latency []time.Duration
	)
	failures := make(chan error, workers)
	for i := 0; i < workers; i++ {
		id := licenseID(i % licenses)
		revoke := i%2 == 0
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			var err error
			if revoke {
				err = uc.Revoke(context.Background(), id)
			} else {
				end := time.Now().Add(24 * time.Hour)
				_, err = uc.UpdateEndDate(context.Background(), id, &end)
			}
			elapsed := time.Since(start)

			mu.Lock()
			latency = append(latency, elapsed)
			mu.Unlock()
			if err != nil {
				failures <- err
			}
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("concurrent request failed: %v", err)
	}

	sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })
	p95 := latency[percentileIndex(len(latency), 0.95)]
	p99 := latency[percentileIndex(len(latency), 0.99)]
	t.Logf("revoke/update latency over %d requests: p95=%s p99=%s", len(latency), p95, p99)
	if p95 > 300*time.Millisecond {
		t.Fatalf("p95 latency %s exceeds 300ms budget", p95)
	}
	if p99 > 800*time.Millisecond {
		t.Fatalf("p99 latency %s exceeds 800ms budget", p99)
	}

	// Every license that received at least one revocation must be revoked.
	for i := 0; i < licenses; i++ {
		if i%2 != 0 {
			continue // odd indices only received reschedules
		}
		final, err := repo.FindByID(context.Background(), licenseID(i))
		if err != nil {
			t.Fatalf("find: %v", err)
		}
		if final == nil || final.Status != domain.StatusRevoked {
			t.Fatalf("license %s should be revoked, got %#v", licenseID(i), final)
		}
	}
}

func licenseID(i int) string {
	return "lic-" + time.Duration(i).String()
}

func percentileIndex(n int, p float64) int {
	if n == 0 {
		return 0
	}
	idx := int(float64(n) * p)
	if idx >= n {
		idx = n - 1
	}
	return idx
}
