package databricks

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/databricks/databricks-sdk-go/service/jobs"
	"github.com/turbot/steampipe-plugin-sdk/v6/connection"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

func int64Ptr(v int64) *int64 { return &v }

// collectJobs runs the production job listing entry and returns the streamed
// jobs in order.
func collectJobs(t *testing.T, ctx context.Context, up *UpstreamClient, limit *int64, name string) ([]jobs.BaseJob, EnumerationStats, error) {
	t.Helper()
	var got []jobs.BaseJob
	stats, err := RunJobListing(ctx, up, limit, name, func(j jobs.BaseJob) error {
		got = append(got, j)
		return nil
	})
	return got, stats, err
}

// newTestQueryData builds a minimal but real *plugin.QueryData backed by a
// per-test ConnectionCache and a connection config pointing at the mock. It
// lets the tests invoke the actual table column hydrates (and their Memoize
// wrappers) without a Steampipe server or real credentials.
func newTestQueryData(t *testing.T, connName, serverURL string) *plugin.QueryData {
	t.Helper()
	cache, err := connection.NewConnectionCache(connName, 1<<30)
	if err != nil {
		t.Fatalf("create connection cache: %v", err)
	}
	conn := &plugin.Connection{Name: connName}
	conn.SetConfig(databricksConfig{
		AccountId:      strPtr("mock-account-id"),
		WorkspaceHost:  strPtr(serverURL),
		WorkspaceToken: strPtr("mock-token"),
	})
	return &plugin.QueryData{
		Connection:      conn,
		ConnectionCache: cache,
		QueryContext:    &plugin.QueryContext{},
	}
}

func strPtr(s string) *string { return &s }

// TestListPaginationConvergence verifies A1: for every LIMIT (including
// page-boundary values and values beyond the dataset) the production listing
// returns exactly min(LIMIT, available) rows, with no duplicates and no gaps,
// and the expected number of upstream pages/requests.
func TestListPaginationConvergence(t *testing.T) {
	limits := []int64{1, 2, 50, 99, 100, 101, 137, 150, 250, 499, 500, 501, 700}

	for _, limit := range limits {
		limit := limit
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			mock := newMockUpstream(t, mockUpstreamConfig{Jobs: 500, RateMode: mockRateNone})
			up := newTestUpstreamClient(mock)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			got, stats, err := collectJobs(t, ctx, up, int64Ptr(limit), "")
			if err != nil {
				t.Fatalf("RunJobListing returned error: %v", err)
			}

			want := min(limit, int64(500))
			if int64(len(got)) != want {
				t.Fatalf("row count = %d, want %d (LIMIT=%d)", len(got), want, limit)
			}
			if stats.Emitted != int(want) {
				t.Fatalf("stats.Emitted = %d, want %d", stats.Emitted, want)
			}

			seen := make(map[int64]struct{}, len(got))
			for i, job := range got {
				if _, dup := seen[job.JobId]; dup {
					t.Fatalf("duplicate job id %d at position %d", job.JobId, i)
				}
				seen[job.JobId] = struct{}{}
				wantID := int64(i + 1) // mock IDBase=0 => canonical ids 1..500
				if job.JobId != wantID {
					t.Fatalf("position %d has job id %d, want %d (gap/reorder)", i, job.JobId, wantID)
				}
			}

			wantRequests := (int(want) + DefaultPageSize - 1) / DefaultPageSize
			if got := mock.JobsRequests(); got != int64(wantRequests) {
				t.Fatalf("upstream list requests = %d, want %d", got, wantRequests)
			}
			if stats.Pages != wantRequests {
				t.Fatalf("stats.Pages = %d, want %d", stats.Pages, wantRequests)
			}
		})
	}

	// No LIMIT: all 500 resources, five pages of 100.
	t.Run("no_limit", func(t *testing.T) {
		mock := newMockUpstream(t, mockUpstreamConfig{Jobs: 500, RateMode: mockRateNone})
		up := newTestUpstreamClient(mock)
		got, stats, err := collectJobs(t, context.Background(), up, nil, "")
		if err != nil {
			t.Fatalf("RunJobListing returned error: %v", err)
		}
		if len(got) != 500 {
			t.Fatalf("row count = %d, want 500", len(got))
		}
		if mock.JobsRequests() != 5 {
			t.Fatalf("requests = %d, want 5", mock.JobsRequests())
		}
		if stats.Duplicates != 0 {
			t.Fatalf("unexpected duplicates: %d", stats.Duplicates)
		}
	})

	// Convergence still holds when every page injects one 429 (the A7
	// scenario) — retries must not change the row set or double rows.
	t.Run("with_per_page_rate_limit", func(t *testing.T) {
		mock := newMockUpstream(t, mockUpstreamConfig{Jobs: 500, RateMode: mockRatePerPage})
		up := newTestUpstreamClient(mock)
		got, _, err := collectJobs(t, context.Background(), up, int64Ptr(500), "")
		if err != nil {
			t.Fatalf("RunJobListing under per-page 429 returned error: %v", err)
		}
		if len(got) != 500 {
			t.Fatalf("row count = %d, want 500", len(got))
		}
		seen := map[int64]struct{}{}
		for _, job := range got {
			if _, ok := seen[job.JobId]; ok {
				t.Fatalf("duplicate job id %d after retries", job.JobId)
			}
			seen[job.JobId] = struct{}{}
		}
		if mock.JobsRequests() != 10 { // 5 pages x (1 rejected + 1 accepted)
			t.Fatalf("requests = %d, want 10", mock.JobsRequests())
		}
	})

	// Hostile pagination: overlapping pages must not produce duplicate or
	// missing rows even though the upstream repeats a boundary item.
	t.Run("overlapping_pages_dedup", func(t *testing.T) {
		scripted := []Page[jobs.BaseJob]{
			{Items: []jobs.BaseJob{
				{JobId: 1}, {JobId: 2}, {JobId: 3},
			}, NextCursor: "p2", HasMore: true},
			{Items: []jobs.BaseJob{
				{JobId: 3}, {JobId: 4}, {JobId: 5},
			}, NextCursor: "p3", HasMore: true},
			{Items: []jobs.BaseJob{
				{JobId: 5}, {JobId: 6}, {JobId: 7},
			}, HasMore: false},
		}
		calls := 0
		fetch := func(_ context.Context, req PageRequest) (Page[jobs.BaseJob], error) {
			if calls >= len(scripted) {
				t.Fatalf("unexpected extra page request cursor=%q", req.Cursor)
			}
			p := scripted[calls]
			calls++
			return p, nil
		}
		// Limit 7 forces traversal of all three pages; the two boundary
		// overlaps (id 3 on pages 1/2, id 5 on pages 2/3) must each be
		// de-duplicated while the seven distinct resources are emitted in
		// order.
		cfg := EnumerateConfig{Limit: int64Ptr(7), PageSize: 3, MaxAttempts: 2, BaseBackoff: time.Millisecond}
		var ids []int64
		stats, err := Enumerate(context.Background(), cfg, fetch,
			func(j jobs.BaseJob) string { return fmt.Sprintf("%d", j.JobId) },
			func(j jobs.BaseJob) error { ids = append(ids, j.JobId); return nil })
		if err != nil {
			t.Fatalf("Enumerate error: %v", err)
		}
		want := []int64{1, 2, 3, 4, 5, 6, 7}
		if len(ids) != len(want) {
			t.Fatalf("ids = %v, want %v (stats=%+v)", ids, want, stats)
		}
		for i := range want {
			if ids[i] != want[i] {
				t.Fatalf("ids = %v, want %v", ids, want)
			}
		}
		if stats.Duplicates != 2 {
			t.Fatalf("Duplicates = %d, want 2", stats.Duplicates)
		}
	})
}

// TestNonPositiveLimit verifies A4: LIMIT 0 and negative values return an
// empty result without any upstream request.
func TestNonPositiveLimit(t *testing.T) {
	for _, limit := range []int64{0, -1, -42} {
		limit := limit
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			mock := newMockUpstream(t, mockUpstreamConfig{Jobs: 500, RateMode: mockRatePerPage})
			up := newTestUpstreamClient(mock)

			got, stats, err := collectJobs(t, context.Background(), up, &limit, "")
			if err != nil {
				t.Fatalf("unexpected error for LIMIT %d: %v", limit, err)
			}
			if len(got) != 0 {
				t.Fatalf("LIMIT %d returned %d rows, want 0", limit, len(got))
			}
			if stats.Emitted != 0 || stats.Pages != 0 || stats.Attempts != 0 {
				t.Fatalf("unexpected stats for LIMIT %d: %+v", limit, stats)
			}
			if mock.TotalRequests() != 0 || mock.JobsRequests() != 0 {
				t.Fatalf("LIMIT %d issued upstream requests: total=%d jobs=%d",
					limit, mock.TotalRequests(), mock.JobsRequests())
			}

			// The engine boundary must hold even for a fetcher that fails the
			// test if invoked.
			cfg := EnumerateConfig{Limit: &limit}
			_, err = Enumerate(context.Background(), cfg,
				func(context.Context, PageRequest) (Page[jobs.BaseJob], error) {
					t.Fatalf("fetcher invoked for non-positive LIMIT %d", limit)
					return Page[jobs.BaseJob]{}, nil
				},
				func(j jobs.BaseJob) string { return "" },
				func(j jobs.BaseJob) error { return nil })
			if err != nil {
				t.Fatalf("engine boundary error: %v", err)
			}
		})
	}
}

// TestCancelStopsUpstream verifies A5: reaching LIMIT stops after the page
// that satisfies it, and cancelling mid-pagination aborts the in-flight
// request and prevents any further page request; the client stays usable.
func TestCancelStopsUpstream(t *testing.T) {
	t.Run("limit_satisfied_stops_paging", func(t *testing.T) {
		mock := newMockUpstream(t, mockUpstreamConfig{Jobs: 500, RateMode: mockRateNone})
		up := newTestUpstreamClient(mock)

		got, _, err := collectJobs(t, context.Background(), up, int64Ptr(100), "")
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 100 {
			t.Fatalf("rows = %d, want 100", len(got))
		}
		if n := mock.JobsRequests(); n != 1 {
			t.Fatalf("LIMIT 100 issued %d page requests, want 1 (no next page)", n)
		}

		mock2 := newMockUpstream(t, mockUpstreamConfig{Jobs: 500, RateMode: mockRateNone})
		up2 := newTestUpstreamClient(mock2)
		got2, _, err := collectJobs(t, context.Background(), up2, int64Ptr(150), "")
		if err != nil {
			t.Fatal(err)
		}
		if len(got2) != 150 {
			t.Fatalf("rows = %d, want 150", len(got2))
		}
		if n := mock2.JobsRequests(); n != 2 {
			t.Fatalf("LIMIT 150 issued %d page requests, want 2", n)
		}
	})

	t.Run("cancel_mid_pagination", func(t *testing.T) {
		mock := newMockUpstream(t, mockUpstreamConfig{
			Jobs:        500,
			RateMode:    mockRateNone,
			ListLatency: 150 * time.Millisecond,
		})
		up := newTestUpstreamClient(mock)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var wg sync.WaitGroup
		var runErr error
		var rows int
		wg.Add(1)
		start := time.Now()
		go func() {
			defer wg.Done()
			var got []jobs.BaseJob
			_, runErr = RunJobListing(ctx, up, int64Ptr(500), "", func(j jobs.BaseJob) error {
				got = append(got, j)
				return nil
			})
			rows = len(got)
		}()

		// Wait until the first request has entered the mock handler (counter
		// is incremented before the latency wait).
		if !waitForCounter(t, mock.TotalRequests, 1, 5*time.Second) {
			t.Fatal("timed out waiting for first upstream request")
		}
		cancel()

		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("listing did not return after cancellation")
		}
		elapsed := time.Since(start)

		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("run error = %v, want context.Canceled", runErr)
		}
		if rows != 0 {
			t.Fatalf("rows streamed before cancellation = %d, want 0 (first page still in flight)", rows)
		}
		if elapsed > 3*time.Second {
			t.Fatalf("cancellation took %s, expected prompt stop", elapsed)
		}

		// The in-flight handler must have observed the cancellation and exited.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && mock.InFlight() != 0 {
			time.Sleep(10 * time.Millisecond)
		}
		if mock.InFlight() != 0 {
			t.Fatalf("mock handler still in flight after cancel: %d", mock.InFlight())
		}

		// No subsequent page request may have been issued.
		afterCancel := mock.TotalRequests()
		time.Sleep(300 * time.Millisecond)
		if now := mock.TotalRequests(); now != afterCancel {
			t.Fatalf("upstream requests grew after cancellation: %d -> %d", afterCancel, now)
		}

		// The adapter/transport must still be usable (connections released,
		// not wedged by the cancelled request).
		probeCtx, probeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer probeCancel()
		page, err := up.ListJobsPage(probeCtx, PageRequest{Cursor: "", Limit: 1}, "")
		if err != nil {
			t.Fatalf("upstream client unusable after cancellation: %v", err)
		}
		if len(page.Items) != 1 {
			t.Fatalf("probe page items = %d, want 1", len(page.Items))
		}
		up.CloseIdleConnections()
	})
}

// TestConcurrentListIsolation verifies A6: eight concurrent listing queries
// against disjoint mock upstreams (and, separately, eight against one shared
// upstream) return their own correct results with no cross-talk, and the total
// request count never exceeds the sum of the independent per-query counts.
func TestConcurrentListIsolation(t *testing.T) {
	limits := []int64{50, 100, 137, 200, 250, 300, 400, 500}

	type queryResult struct {
		idx  int
		ids  []int64
		err  error
		reqs int64
		mock *mockUpstream
	}

	// Phase 1: one isolated mock server per query, disjoint numeric ID ranges.
	results := make([]queryResult, len(limits))
	var wg sync.WaitGroup
	for i, limit := range limits {
		i, limit := i, limit
		wg.Add(1)
		go func() {
			defer wg.Done()
			mock := newMockUpstream(t, mockUpstreamConfig{
				Jobs:     500,
				RateMode: mockRateNone,
				IDBase:   int64(i) * 1_000_000,
			})
			up := newTestUpstreamClient(mock)
			var ids []int64
			_, err := RunJobListing(context.Background(), up, int64Ptr(limit), "", func(j jobs.BaseJob) error {
				ids = append(ids, j.JobId)
				return nil
			})
			results[i] = queryResult{idx: i, ids: ids, err: err, reqs: mock.JobsRequests(), mock: mock}
		}()
	}
	wg.Wait()

	var sumStandalone int64
	var sumActual int64
	for i, limit := range limits {
		r := results[i]
		if r.err != nil {
			t.Fatalf("query %d (limit=%d) failed: %v", i, limit, r.err)
		}
		wantN := int(limit)
		if len(r.ids) != wantN {
			t.Fatalf("query %d rows = %d, want %d", i, len(r.ids), wantN)
		}
		base := int64(i) * 1_000_000
		for k, id := range r.ids {
			if want := base + int64(k) + 1; id != want {
				t.Fatalf("query %d position %d id=%d want %d (cross-query crosstalk)", i, k, id, want)
			}
		}
		wantReqs := int64((wantN + DefaultPageSize - 1) / DefaultPageSize)
		sumStandalone += wantReqs
		sumActual += r.reqs
		if r.reqs != wantReqs {
			t.Fatalf("query %d requests = %d, want %d", i, r.reqs, wantReqs)
		}
	}
	if sumActual > sumStandalone {
		t.Fatalf("total requests %d exceeds sum of independent requests %d", sumActual, sumStandalone)
	}
	t.Logf("isolated servers: total upstream requests=%d, sum of independent=%d", sumActual, sumStandalone)

	// Phase 2: eight queries share one mock/server and one client. Every
	// enumerator keeps its own cursor/seen/limit state.
	shared := newMockUpstream(t, mockUpstreamConfig{Jobs: 800, RateMode: mockRateNone})
	sharedUp := newTestUpstreamClient(shared)
	sharedResults := make([][]int64, len(limits))
	sharedErrs := make([]error, len(limits))
	var wg2 sync.WaitGroup
	for i, limit := range limits {
		i, limit := i, limit
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			var ids []int64
			_, err := RunJobListing(context.Background(), sharedUp, int64Ptr(limit), "", func(j jobs.BaseJob) error {
				ids = append(ids, j.JobId)
				return nil
			})
			sharedResults[i] = ids
			sharedErrs[i] = err
		}()
	}
	wg2.Wait()

	var sharedExpected int64
	for i, limit := range limits {
		if sharedErrs[i] != nil {
			t.Fatalf("shared query %d failed: %v", i, sharedErrs[i])
		}
		ids := sharedResults[i]
		if int64(len(ids)) != limit {
			t.Fatalf("shared query %d rows = %d, want %d", i, len(ids), limit)
		}
		for k, id := range ids {
			if want := int64(k + 1); id != want {
				t.Fatalf("shared query %d position %d id=%d want %d", i, k, id, want)
			}
		}
		sharedExpected += (limit + DefaultPageSize - 1) / DefaultPageSize
	}
	if got := shared.JobsRequests(); got != sharedExpected {
		t.Fatalf("shared server requests = %d, want sum %d", got, sharedExpected)
	}
	t.Logf("shared server: total upstream requests=%d, sum of independent=%d", shared.JobsRequests(), sharedExpected)
}

// TestListMemoryBudget verifies A9: enumerating 5000 resources streams them
// with a bounded resident-memory increment (the engine keeps only the dedup
// ID set and never accumulates the full resource rows in the caller).
func TestListMemoryBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("memory budget test skipped in -short mode")
	}
	mock := newMockUpstream(t, mockUpstreamConfig{
		Jobs:     5000,
		PageSize: DefaultPageSize,
		RateMode: mockRateNone,
	})
	up := newTestUpstreamClient(mock)
	ctx := context.Background()

	// Warm up code paths, JSON decoding and connection pooling on a small
	// query so the measured delta reflects the 5000-row enumeration itself.
	if _, _, err := collectJobs(t, ctx, up, int64Ptr(100), ""); err != nil {
		t.Fatalf("warmup failed: %v", err)
	}

	runtime.GC()
	debug.FreeOSMemory()
	wsBefore := processWorkingSetBytes()
	var msBefore runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	var counted atomic.Int64
	stats, err := RunJobListing(ctx, up, int64Ptr(5000), "", func(j jobs.BaseJob) error {
		counted.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("5000-row listing failed: %v", err)
	}
	if counted.Load() != 5000 {
		t.Fatalf("streamed rows = %d, want 5000", counted.Load())
	}
	if stats.Emitted != 5000 || stats.Pages != 50 {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	runtime.GC()
	debug.FreeOSMemory()
	wsAfter := processWorkingSetBytes()
	var msAfter runtime.MemStats
	runtime.ReadMemStats(&msAfter)

	wsDelta := int64(wsAfter) - int64(wsBefore)
	heapDelta := int64(msAfter.HeapAlloc) - int64(msBefore.HeapAlloc)
	heapSysDelta := int64(msAfter.HeapSys) - int64(msBefore.HeapSys)
	const budget int64 = 64 << 20 // 64 MiB
	t.Logf("memory: working-set delta=%d bytes (%.2f MiB, before=%.1f MiB after=%.1f MiB); "+
		"HeapAlloc delta=%.2f MiB; HeapSys delta=%.2f MiB; stats=%+v",
		wsDelta, float64(wsDelta)/1024/1024,
		float64(wsBefore)/1024/1024, float64(wsAfter)/1024/1024,
		float64(heapDelta)/1024/1024, float64(heapSysDelta)/1024/1024, stats)

	if wsDelta > budget {
		t.Fatalf("resident memory increment %d bytes (%.2f MiB) exceeds 64 MiB budget",
			wsDelta, float64(wsDelta)/1024/1024)
	}
}
