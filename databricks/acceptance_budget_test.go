package databricks

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/databricks/databricks-sdk-go/service/iam"
	"github.com/databricks/databricks-sdk-go/service/jobs"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// fanOutJobPermissions invokes the REAL registered column hydrate
// (getJobPermissions -> resource-keyed Memoize -> UpstreamClient) concurrently
// over the given ids, mirroring how Steampipe hydrates rows with a bounded
// worker pool.
func fanOutJobPermissions(ctx context.Context, d *plugin.QueryData, ids []int64, concurrency int) error {
	if concurrency <= 0 {
		concurrency = 8
	}
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	errCh := make(chan error, len(ids))
	var mu sync.Mutex
	var badResults []string

	for _, id := range ids {
		id := id
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			defer func() {
				if r := recover(); r != nil {
					errCh <- fmt.Errorf("permission hydrate panic for job %d: %v", id, r)
				}
			}()

			res, err := getJobPermissions(ctx, d, &plugin.HydrateData{Item: jobs.BaseJob{JobId: id}})
			if err != nil {
				errCh <- fmt.Errorf("permission hydrate for job %d: %w", id, err)
				return
			}
			perm, ok := res.(*iam.ObjectPermissions)
			if !ok || perm == nil {
				mu.Lock()
				badResults = append(badResults, fmt.Sprintf("job %d returned %T", id, res))
				mu.Unlock()
				return
			}
			if perm.ObjectId != strconv.FormatInt(id, 10) {
				mu.Lock()
				badResults = append(badResults, fmt.Sprintf("job %d object_id=%q", id, perm.ObjectId))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}
	if len(badResults) > 0 {
		return errors.New(joinStrings(badResults, "; "))
	}
	return nil
}

func joinStrings(ss []string, sep string) string {
	out := ""
	for i, s := range ss {
		if i > 0 {
			out += sep
		}
		out += s
	}
	return out
}

// TestPermissionDedup verifies A2: a row set containing duplicate resources
// triggers at most one upstream permission request per distinct resource,
// even when hydrates run concurrently.
func TestPermissionDedup(t *testing.T) {
	mock := newMockUpstream(t, mockUpstreamConfig{
		Jobs:        200,
		RateMode:    mockRateNone,
		PermLatency: 2 * time.Millisecond,
	})
	ctx := testContext()
	d := newTestQueryData(t, "a2-permission-dedup", mock.URL())

	const unique = 200
	// 320 hydrate calls over 200 ids: ids 1..120 are called twice, the rest
	// once — a realistic duplicate-row schedule.
	schedule := make([]int64, 0, 320)
	for id := int64(1); id <= unique; id++ {
		schedule = append(schedule, id)
	}
	for task := 0; task < 120; task++ {
		schedule = append(schedule, int64(task+1))
	}
	if len(schedule) != 320 {
		t.Fatalf("schedule length = %d", len(schedule))
	}

	if err := fanOutJobPermissions(ctx, d, schedule, 16); err != nil {
		t.Fatalf("concurrent permission hydrates failed: %v", err)
	}

	got := mock.PermRequests()
	if got > unique {
		t.Fatalf("upstream permission requests = %d, exceed distinct resources %d", got, unique)
	}
	if got != unique {
		t.Fatalf("upstream permission requests = %d, want exactly %d (one per resource)", got, unique)
	}
	t.Logf("A2: %d hydrate calls (with duplicates) -> %d upstream permission requests", len(schedule), got)
}

// TestRateLimitExhausted verifies A3: a upstream that always returns 429 makes
// the listing fail with the recognizable ErrRateLimitExhausted after a bounded
// number of attempts — never an empty result and never an infinite retry.
func TestRateLimitExhausted(t *testing.T) {
	ctx := context.Background()

	// 1) Engine-level run with an explicit bounded policy against the real
	//    HTTP adapter + always-429 mock.
	mock := newMockUpstream(t, mockUpstreamConfig{Jobs: 500, RateMode: mockRateAlways})
	up := newTestUpstreamClient(mock)
	limit := int64(500)
	cfg := EnumerateConfig{
		Limit:       &limit,
		PageSize:    DefaultPageSize,
		MaxAttempts: 3,
		BaseBackoff: time.Millisecond,
		MaxBackoff:  5 * time.Millisecond,
		Scope:       "jobs.list.test",
	}
	emitted := 0
	stats, err := Enumerate(ctx, cfg,
		func(ctx context.Context, req PageRequest) (Page[jobs.BaseJob], error) {
			return up.ListJobsPage(ctx, req, "")
		},
		func(j jobs.BaseJob) string { return strconv.FormatInt(j.JobId, 10) },
		func(j jobs.BaseJob) error { emitted++; return nil })
	if err == nil {
		t.Fatal("expected rate-limit exhaustion error, got nil (would look like an empty success)")
	}
	if !IsRateLimitExhausted(err) {
		t.Fatalf("error %v is not recognizable as ErrRateLimitExhausted", err)
	}
	var rle *RateLimitError
	if !errors.As(err, &rle) {
		t.Fatalf("error %T is not *RateLimitError", err)
	}
	if rle.Attempts != 3 || rle.StatusCode != 429 {
		t.Fatalf("RateLimitError attempts=%d status=%d, want 3/429", rle.Attempts, rle.StatusCode)
	}
	if emitted != 0 || stats.Emitted != 0 {
		t.Fatalf("rows emitted on exhausted rate limit: callback=%d stats=%+v", emitted, stats)
	}
	if got := mock.JobsRequests(); got != 3 {
		t.Fatalf("upstream attempts = %d, want bounded 3 (no infinite retry)", got)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "rate limit") {
		t.Fatalf("error message not explainable: %v", err)
	}
	t.Logf("A3 engine exhaustion: %v (requests=%d)", err, mock.JobsRequests())

	// 2) The production table entry (RunJobListing with production defaults)
	//    must surface the same identifiable failure after its bounded budget.
	mockProd := newMockUpstream(t, mockUpstreamConfig{Jobs: 500, RateMode: mockRateAlways})
	upProd := newTestUpstreamClient(mockProd)
	_, err = RunJobListing(ctx, upProd, int64Ptr(500), "", func(j jobs.BaseJob) error { return nil })
	if err == nil || !IsRateLimitExhausted(err) {
		t.Fatalf("production RunJobListing error = %v, want ErrRateLimitExhausted", err)
	}
	if got := mockProd.JobsRequests(); got != int64(DefaultMaxAttempts) {
		t.Fatalf("production attempts = %d, want %d", got, DefaultMaxAttempts)
	}

	// 3) Permission calls share the bounded policy and fail recognizably too.
	mockPerm := newMockUpstream(t, mockUpstreamConfig{PermRateAlways: true})
	upPerm := newTestUpstreamClient(mockPerm, WithUpstreamRetry(3, time.Millisecond, 5*time.Millisecond, nil))
	_, err = upPerm.GetPermissions(ctx, "jobs", "42")
	if err == nil || !IsRateLimitExhausted(err) {
		t.Fatalf("permission error = %v, want ErrRateLimitExhausted", err)
	}
	if got := mockPerm.PermRequests(); got != 3 {
		t.Fatalf("permission attempts = %d, want 3", got)
	}
}

// TestListRateLimitBudget verifies A7: in the specified local scenario
// (page size 100, 5 pages, one injected 429 per page) listing 500 resources
// has P95 <= 2s and P99 <= 3s over repeated runs, and each run completes with
// exactly 500 rows and 10 upstream requests.
func TestListRateLimitBudget(t *testing.T) {
	const iterations = 41
	mock := newMockUpstream(t, mockUpstreamConfig{
		Jobs:        500,
		PageSize:    DefaultPageSize,
		RateMode:    mockRatePerPage,
		ListLatency: 2 * time.Millisecond,
	})
	up := newTestUpstreamClient(mock)
	ctx := context.Background()

	// Warmup (also consumes the first injection cycle).
	if _, err := RunJobListing(ctx, up, int64Ptr(500), "", func(j jobs.BaseJob) error { return nil }); err != nil {
		t.Fatalf("warmup run failed: %v", err)
	}

	durations := make([]time.Duration, 0, iterations)
	for i := 0; i < iterations; i++ {
		mock.Reset()
		var count int64
		start := time.Now()
		_, err := RunJobListing(ctx, up, int64Ptr(500), "", func(j jobs.BaseJob) error {
			count++
			return nil
		})
		d := time.Since(start)
		if err != nil {
			t.Fatalf("iteration %d failed: %v", i, err)
		}
		if count != 500 {
			t.Fatalf("iteration %d rows = %d, want 500", i, count)
		}
		if i == 0 {
			if got := mock.JobsRequests(); got != 10 {
				t.Fatalf("per-run list requests = %d, want 10 (5 pages + 5 injected retries)", got)
			}
		}
		durations = append(durations, d)
	}

	p50 := percentileDurations(durations, 50)
	p95 := percentileDurations(durations, 95)
	p99 := percentileDurations(durations, 99)
	maxD := durations[0]
	for _, d := range durations {
		if d > maxD {
			maxD = d
		}
	}
	t.Logf("A7 budget over %d runs: p50=%s p95=%s (budget 2s) p99=%s (budget 3s) max=%s",
		iterations, p50.Round(time.Millisecond), p95.Round(time.Millisecond), p99.Round(time.Millisecond), maxD.Round(time.Millisecond))

	if p95 > 2*time.Second {
		t.Fatalf("P95 listing latency %s exceeds 2s budget", p95)
	}
	if p99 > 3*time.Second {
		t.Fatalf("P99 listing latency %s exceeds 3s budget", p99)
	}
}

// TestPermissionOverheadBaseline verifies A8: for 200 resources the permission
// column issues at most 200 upstream permission requests and the added
// latency of permission hydration over a plain listing has P95 <= 800ms.
func TestPermissionOverheadBaseline(t *testing.T) {
	const iterations = 31
	const concurrency = 12
	mock := newMockUpstream(t, mockUpstreamConfig{
		Jobs:        200,
		PageSize:    DefaultPageSize,
		RateMode:    mockRateNone,
		PermLatency: 3 * time.Millisecond,
	})
	ctx := testContext()

	runPair := func(i int) (without, with time.Duration, permRequests int64) {
		// Fresh query scope per iteration: own QueryData + ConnectionCache +
		// connection name, exactly like a fresh Steampipe query.
		d := newTestQueryData(t, fmt.Sprintf("a8-iter-%02d", i), mock.URL())
		up, err := getUpstreamClient(ctx, d)
		if err != nil {
			t.Fatalf("iteration %d: upstream client: %v", i, err)
		}
		defer up.CloseIdleConnections()

		// Warm the transport so connection setup is not charged to either arm.
		if _, err := up.ListJobsPage(ctx, PageRequest{Cursor: "", Limit: 1}, ""); err != nil {
			t.Fatalf("iteration %d warmup request: %v", i, err)
		}

		start := time.Now()
		_, err = RunJobListing(ctx, up, int64Ptr(200), "", func(j jobs.BaseJob) error { return nil })
		without = time.Since(start)
		if err != nil {
			t.Fatalf("iteration %d list-only failed: %v", i, err)
		}

		var ids []int64
		beforePerm := mock.PermRequests()
		start = time.Now()
		_, err = RunJobListing(ctx, up, int64Ptr(200), "", func(j jobs.BaseJob) error {
			ids = append(ids, j.JobId)
			return nil
		})
		if err != nil {
			t.Fatalf("iteration %d list-with-perms failed: %v", i, err)
		}
		if len(ids) != 200 {
			t.Fatalf("iteration %d listed %d ids, want 200", i, len(ids))
		}
		if err := fanOutJobPermissions(ctx, d, ids, concurrency); err != nil {
			t.Fatalf("iteration %d permission fan-out failed: %v", i, err)
		}
		with = time.Since(start)
		permRequests = mock.PermRequests() - beforePerm
		return without, with, permRequests
	}

	// Discard warmup pairs (JIT/caches/connection pools).
	for i := 0; i < 3; i++ {
		if _, _, n := runPair(100 + i); n != 200 {
			t.Fatalf("warmup pair %d perm requests = %d, want 200", i, n)
		}
	}

	extras := make([]time.Duration, 0, iterations)
	var maxPerm int64
	for i := 0; i < iterations; i++ {
		without, with, permReqs := runPair(i)
		if permReqs != 200 {
			t.Fatalf("measured pair %d permission requests = %d, want <=200 (exactly 200 distinct)", i, permReqs)
		}
		if permReqs > maxPerm {
			maxPerm = permReqs
		}
		extra := with - without
		if extra < 0 {
			extra = 0 // scheduling noise can make the paired difference slightly negative
		}
		extras = append(extras, extra)
	}

	p50 := percentileDurations(extras, 50)
	p95 := percentileDurations(extras, 95)
	p99 := percentileDurations(extras, 99)
	t.Logf("A8 permission overhead over %d pairs (concurrency=%d, perm latency=3ms): "+
		"extra p50=%s p95=%s (budget 800ms) p99=%s; max perm requests per query=%d",
		iterations, concurrency, p50.Round(time.Millisecond), p95.Round(time.Millisecond),
		p99.Round(time.Millisecond), maxPerm)

	if maxPerm > 200 {
		t.Fatalf("permission requests %d exceed 200", maxPerm)
	}
	if p95 > 800*time.Millisecond {
		t.Fatalf("P95 permission extra latency %s exceeds 800ms budget", p95)
	}
}
