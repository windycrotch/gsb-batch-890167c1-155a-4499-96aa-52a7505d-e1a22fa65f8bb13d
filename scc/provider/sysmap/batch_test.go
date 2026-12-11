package sysmap

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/SAP/terraform-provider-scc/internal/api"
	apiobjects "github.com/SAP/terraform-provider-scc/internal/api/apiObjects"
	"github.com/SAP/terraform-provider-scc/validation/systemMapping"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testRetry is a fast, deterministic retry policy for unit tests: no real
// back-off sleeps and a small attempt cap. Production uses api.DefaultRetryConfig
// (4 attempts, 30s elapsed cap, real exponential back-off with jitter).
func testRetry() api.RetryConfig {
	return api.RetryConfig{
		MaxAttempts: 4,
		BaseDelay:   time.Millisecond,
		MaxDelay:    5 * time.Millisecond,
		MaxElapsed:  10 * time.Second,
		Sleep:       func(_ context.Context, _ time.Duration) error { return nil },
	}
}

func perfEntries(round, n int) []ImportEntry {
	entries := make([]ImportEntry, n)
	for i := 0; i < n; i++ {
		entries[i] = ImportEntry{
			Ref:          fmt.Sprintf("r%d-m%02d", round, i),
			RegionHost:   "cf.eu12.hana.ondemand.com",
			Subaccount:   "9f7390c8-f201-4b2d-b751-04c0a63c2671",
			VirtualHost:  fmt.Sprintf("vh-r%d-%02d", round, i),
			VirtualPort:  fmt.Sprintf("%d", 1000+i),
			InternalHost: fmt.Sprintf("ih-r%d-%02d", round, i),
			InternalPort: fmt.Sprintf("%d", 2000+i),
			Protocol:     "HTTP",
		}
	}
	return entries
}

func keyOfEntry(e ImportEntry) string {
	k := e.Mapping().Key
	return k.RegionHost + "/" + k.Subaccount + "/" + k.VirtualHost + ":" + k.VirtualPort
}

func requireReportOK(t *testing.T, rep *BatchReport) {
	t.Helper()
	if len(rep.ValidationErrors) > 0 {
		t.Fatalf("unexpected validation errors:\n%s", systemMapping.FormatBatchReport(rep.ValidationErrors))
	}
	if !rep.AllSucceeded() {
		for _, fr := range rep.FailedResults() {
			t.Errorf("item %s (%s) failed: %v", fr.Ref, fr.Key.Endpoint(), fr.Error)
		}
		t.Fatalf("batch had %d failures", rep.Failed)
	}
}

func apiErrString(e *api.APIError) string {
	if e == nil {
		return ""
	}
	return e.Error()
}

func apiObjectFromEntry(e ImportEntry) apiobjects.SystemMapping {
	return apiobjects.SystemMapping{
		VirtualHost:  e.VirtualHost,
		VirtualPort:  e.VirtualPort,
		InternalHost: e.InternalHost,
		InternalPort: e.InternalPort,
		Protocol:     e.Protocol,
		BackendType:  "abapSys",
	}
}

func TestBatchImport_50Mappings_PerformanceAndRequestRatio(t *testing.T) {
	mock := newMockSCC(t, 20*time.Millisecond)
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	entries := perfEntries(0, 50)

	start := time.Now()
	rep := RunValidatedBatch(context.Background(), client, entries, BatchOptions{
		Concurrency: DefaultBatchConcurrency,
		Retry:       testRetry(),
	})
	wall := time.Since(start)

	requireReportOK(t, rep)
	require.Equal(t, 50, rep.UniqueCount)

	// Happy path: exactly POST + GET per mapping = 100 requests.
	assert.Equal(t, 100, rep.TotalRequests, "happy path must be exactly 2 requests per mapping")
	assert.Equal(t, int64(100), mock.requests.Load(), "server should count exactly the mapping requests")
	assert.Equal(t, 50, mock.recordCount())

	// Spec: end-to-end batch import for 50 mappings under a 20ms/request mock
	// must complete within the 3s budget.
	t.Logf("50-mapping batch wall=%v engine=%v requests=%d", wall, rep.Duration, rep.TotalRequests)
	assert.Less(t, rep.Duration, 3*time.Second, "50-mapping batch must complete within 3s")

	// Spec: total requests <= 3x the number of successfully imported mappings.
	assert.LessOrEqual(t, rep.TotalRequests, 3*rep.Succeeded)
	assert.LessOrEqual(t, int(mock.requests.Load()), 3*50)
}

func TestBatchImport_P95_RepeatedRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("P95 benchmark-style test skipped in -short mode")
	}
	mock := newMockSCC(t, 20*time.Millisecond)
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	const rounds = 21
	durations := make([]time.Duration, rounds)
	for r := 0; r < rounds; r++ {
		rep := RunValidatedBatch(context.Background(), client, perfEntries(r+1, 50), BatchOptions{
			Concurrency: DefaultBatchConcurrency,
			Retry:       testRetry(),
		})
		requireReportOK(t, rep)
		assert.Equal(t, 100, rep.TotalRequests)
		durations[r] = rep.Duration
	}

	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	// Nearest-rank P95 for n=21: ceil(0.95*21)=20 -> index 19.
	p95 := sorted[int(math.Ceil(0.95*float64(rounds)))-1]
	max := sorted[len(sorted)-1]
	t.Logf("round durations min=%v p50=%v p95=%v max=%v", sorted[0], sorted[rounds/2], p95, max)

	assert.Less(t, p95, 3*time.Second, "P95 batch latency must be <= 3s (got %v)", p95)
	assert.Less(t, max, 3*time.Second, "even the slowest round must be within 3s (got %v)", max)
	assert.Equal(t, 50*rounds, mock.recordCount())
}

func TestBatchImport_TwoConcurrentBatchesSameMappings_OneRecordEach(t *testing.T) {
	mock := newMockSCC(t, 20*time.Millisecond)
	mock.serializeMutations = true // emulate SCC's per-subaccount mutation lock
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	entries := perfEntries(7, 50) // identical for both batches
	for i := range entries {
		entries[i].Ref = fmt.Sprintf("shared-%02d", i)
	}

	var wg sync.WaitGroup
	reports := make([]*BatchReport, 2)
	for b := 0; b < 2; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			reports[b] = RunValidatedBatch(context.Background(), client, entries, BatchOptions{
				Concurrency: DefaultBatchConcurrency,
				Retry:       testRetry(),
			})
		}(b)
	}
	wg.Wait()

	for b, rep := range reports {
		require.NotNil(t, rep, "batch %d missing report", b)
		requireReportOK(t, rep)
		assert.Equal(t, 50, rep.Succeeded, "batch %d must converge all 50 mappings", b)
	}

	// The server must end with exactly one record per shared mapping.
	snapshot := mock.snapshot()
	assert.Len(t, snapshot, 50)
	for i := 0; i < 50; i++ {
		k := keyOfEntry(entries[i])
		rec, ok := snapshot[k]
		require.True(t, ok, "missing server record for %s", k)
		assert.Equal(t, entries[i].VirtualHost, rec.VirtualHost)
		assert.Equal(t, entries[i].VirtualPort, rec.VirtualPort)
	}

	// Across both batches each mapping was created by one batch and adopted as
	// converged by the other.
	var created, converged int
	for _, rep := range reports {
		for _, res := range rep.Results {
			switch res.Outcome {
			case OutcomeCreated:
				created++
			case OutcomeConverged:
				converged++
			}
		}
	}
	t.Logf("concurrent batches outcomes: created=%d converged=%d (total %d)", created, converged, created+converged)
	assert.Equal(t, 100, created+converged)
	assert.Greater(t, converged, 0, "the losing concurrent batch must reconcile via conflict adoption")
}

func TestBatchImport_InBatchDuplicateKeysCollapse(t *testing.T) {
	mock := newMockSCC(t, 0)
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	e := perfEntries(1, 1)[0]
	items := []BatchItem{
		{Ref: "first", Mapping: e.Mapping()},
		{Ref: "duplicate", Mapping: e.Mapping()},
	}
	rep := RunBatch(context.Background(), client, items, BatchOptions{Concurrency: 4, Retry: testRetry()})
	requireReportOK(t, rep)
	assert.Equal(t, 1, rep.UniqueCount)
	assert.Len(t, rep.Results, 2)
	assert.Equal(t, 2, rep.TotalRequests, "duplicate key must be applied once (POST+GET)")
	assert.Equal(t, 1, mock.recordCount())
}

func TestBatchImport_TransientFailuresBoundedWithinRequestRatio(t *testing.T) {
	mock := newMockSCC(t, 0)
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	entries := perfEntries(2, 10)
	for _, e := range entries {
		mock.post503[keyOfEntry(e)] = 1 // one transient 503 per create
	}

	rep := RunValidatedBatch(context.Background(), client, entries, BatchOptions{Concurrency: 10, Retry: testRetry()})
	requireReportOK(t, rep)
	assert.Equal(t, 10, rep.Succeeded)
	// Each mapping: 2 POST attempts (503 + success) + 1 GET = 3 requests,
	// exactly at the 3x budget.
	assert.Equal(t, 30, rep.TotalRequests)
	assert.LessOrEqual(t, rep.TotalRequests, 3*rep.Succeeded)
}

func TestBatchImport_ValidationErrorsAreLocatableAndSendNoRequests(t *testing.T) {
	mock := newMockSCC(t, 0)
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	entries := []ImportEntry{
		{Ref: "good", RegionHost: "r", Subaccount: "9f7390c8-f201-4b2d-b751-04c0a63c2671",
			VirtualHost: "vh-good", VirtualPort: "80", InternalHost: "ih-good", InternalPort: "80", Protocol: "HTTP"},
		{Ref: "bad-reserved-sid", RegionHost: "r", Subaccount: "9f7390c8-f201-4b2d-b751-04c0a63c2671",
			VirtualHost: "vh-bad", VirtualPort: "sapmsSAP", InternalHost: "ih-bad", InternalPort: "sapmsSYS", Protocol: "RFC"},
	}

	rep := RunValidatedBatch(context.Background(), client, entries, BatchOptions{Concurrency: 4, Retry: testRetry()})
	require.NotEmpty(t, rep.ValidationErrors)
	assert.Equal(t, int64(0), mock.requests.Load(), "pre-flight validation must prevent all HTTP traffic")
	assert.False(t, rep.AllSucceeded())

	report := systemMapping.FormatBatchReport(rep.ValidationErrors)
	assert.Contains(t, report, "bad-reserved-sid")
	assert.Contains(t, report, "virtual_port")
	assert.Contains(t, report, "sapmsSAP")
	assert.Contains(t, report, "reserved")
	assert.Contains(t, report, "internal_port")
	assert.Contains(t, report, "sapmsSYS")
	// The legal row must not appear in the errors.
	assert.NotContains(t, report, `mapping #0 "good"`)
}

func TestSyncer_CreateRetriesLockContentionThenConvergesCreated(t *testing.T) {
	mock := newMockSCC(t, 0)
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	e := perfEntries(3, 1)[0]
	k := keyOfEntry(e)
	mock.postLock400[k] = 2 // first two POSTs hit ConcurrentModificationException

	syncer := NewSyncerWithConfig(client, testRetry())
	res, apiErr := syncer.CreateOrAdopt(context.Background(), e.Mapping())
	require.Nil(t, apiErr, apiErrString(apiErr))
	assert.Equal(t, OutcomeCreated, res.Outcome)
	assert.Equal(t, 4, res.Requests, "3 POST attempts + 1 GET")
	assert.Equal(t, 1, mock.recordCount())
}

func TestSyncer_CreateConflictAdoptsExistingRecord(t *testing.T) {
	mock := newMockSCC(t, 0)
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	e := perfEntries(4, 1)[0]
	// Pre-seed the server with the mapping (simulates a successful earlier
	// create whose response was lost, or another batch winning the race).
	mock.mu.Lock()
	mock.records[keyOfEntry(e)] = apiObjectFromEntry(e)
	mock.mu.Unlock()

	syncer := NewSyncerWithConfig(client, testRetry())
	res, apiErr := syncer.CreateOrAdopt(context.Background(), e.Mapping())
	require.Nil(t, apiErr, apiErrString(apiErr))
	assert.Equal(t, OutcomeConverged, res.Outcome)
	assert.Equal(t, 2, res.Requests, "conflict POST + reconcile GET")
	assert.Equal(t, 1, mock.recordCount())
}

func TestSyncer_Delete404IsAlreadyDeleted(t *testing.T) {
	mock := newMockSCC(t, 0)
	mock.delete404 = true
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	e := perfEntries(5, 1)[0]
	syncer := NewSyncerWithConfig(client, testRetry())
	outcome, attempts, apiErr := syncer.Delete(context.Background(), e.Mapping().Key)
	require.Nil(t, apiErr)
	assert.Equal(t, OutcomeAlreadyDeleted, outcome)
	assert.Equal(t, 1, attempts)
}

func TestSyncer_DeleteRetriesTransient500(t *testing.T) {
	mock := newMockSCC(t, 0)
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	e := perfEntries(6, 1)[0]
	k := keyOfEntry(e)
	mock.delete500[k] = 2

	syncer := NewSyncerWithConfig(client, testRetry())
	outcome, attempts, apiErr := syncer.Delete(context.Background(), e.Mapping().Key)
	require.Nil(t, apiErr, apiErrString(apiErr))
	assert.Equal(t, OutcomeDeleted, outcome)
	assert.Equal(t, 3, attempts, "3 DELETE attempts")
}

func TestSyncer_DeletePersistentFailureReturnsExplicitError(t *testing.T) {
	mock := newMockSCC(t, 0)
	srv := mock.server()
	defer srv.Close()
	client := mockClient(t, srv)

	e := perfEntries(8, 1)[0]
	k := keyOfEntry(e)
	mock.delete500[k] = 100

	cfg := testRetry()
	cfg.MaxAttempts = 3
	syncer := NewSyncerWithConfig(client, cfg)
	outcome, attempts, apiErr := syncer.Delete(context.Background(), e.Mapping().Key)
	require.NotNil(t, apiErr)
	assert.Equal(t, Outcome(""), outcome)
	assert.Equal(t, 3, attempts)
	assert.True(t, apiErr.Exhausted)
	assert.Equal(t, 500, apiErr.StatusCode)
	assert.Contains(t, apiErr.Error(), "retried 2 time(s)")
}
