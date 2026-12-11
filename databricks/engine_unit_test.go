package databricks

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/databricks/databricks-sdk-go/apierr"
	"github.com/databricks/databricks-sdk-go/service/compute"
	"github.com/databricks/databricks-sdk-go/service/jobs"
	"github.com/databricks/databricks-sdk-go/service/sql"
)

func TestBackoffDelayBoundedAndHonorsRetryAfter(t *testing.T) {
	base, max := 10*time.Millisecond, 200*time.Millisecond
	cases := []struct {
		attempt    int
		retryAfter time.Duration
		want       time.Duration
	}{
		{1, 0, 10 * time.Millisecond},
		{2, 0, 20 * time.Millisecond},
		{3, 0, 40 * time.Millisecond},
		{10, 0, max},                                      // exponential capped
		{1, 50 * time.Millisecond, 50 * time.Millisecond}, // Retry-After wins
		{1, time.Second, max},                             // clamped to cap
	}
	for _, tc := range cases {
		got := backoffDelay(base, max, tc.attempt, tc.retryAfter)
		if got != tc.want {
			t.Fatalf("backoffDelay(attempt=%d,retryAfter=%s)=%s, want %s",
				tc.attempt, tc.retryAfter, got, tc.want)
		}
	}
}

func TestDefaultRateLimitClassifier(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"upstream 429", &UpstreamError{StatusCode: 429}, true},
		{"upstream 500", &UpstreamError{StatusCode: 500}, false},
		{"sdk 429", &apierr.APIError{StatusCode: 429, ErrorCode: "TOO_MANY_REQUESTS"}, true},
		{"sdk rate code", &apierr.APIError{StatusCode: 400, ErrorCode: "RATE_LIMIT_EXCEEDED"}, true},
		{"sdk 404", &apierr.APIError{StatusCode: 404, ErrorCode: "RESOURCE_DOES_NOT_EXIST"}, false},
		{"plain text", errors.New("HTTP 429 too many requests"), true},
		{"plain other", errors.New("connection refused"), false},
		{"nil", nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := DefaultRateLimitClassifier(tc.err)
			if got != tc.want {
				t.Fatalf("classify(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestRateLimitErrorSentinelAndAs(t *testing.T) {
	cause := &UpstreamError{StatusCode: 429, Path: "/api/2.1/jobs/list"}
	err := &RateLimitError{Scope: "jobs.list", Attempts: 4, StatusCode: 429, Cause: cause}
	if !errors.Is(err, ErrRateLimitExhausted) {
		t.Fatal("RateLimitError must satisfy errors.Is(ErrRateLimitExhausted)")
	}
	if !errors.Is(err, cause) {
		t.Fatal("RateLimitError must wrap the causal upstream error")
	}
	var asRL *RateLimitError
	if !errors.As(err, &asRL) {
		t.Fatal("errors.As must find *RateLimitError")
	}
	if !IsRateLimitExhausted(err) {
		t.Fatal("IsRateLimitExhausted must be true")
	}
	if !strings.Contains(err.Error(), "jobs.list") || !strings.Contains(err.Error(), "429") {
		t.Fatalf("error message lacks scope/status: %v", err)
	}
}

// TestResourceAdaptersCoverAllThreeTables drives the production entry points
// for clusters and warehouses (single-page endpoints) against the mock, proving
// the shared adapter decodes the SDK response shapes and applies LIMIT.
func TestResourceAdaptersCoverAllThreeTables(t *testing.T) {
	mock := newMockUpstream(t, mockUpstreamConfig{
		Clusters:   250,
		Warehouses: 200,
		RateMode:   mockRateNone,
	})
	up := newTestUpstreamClient(mock, WithUpstreamRetry(2, time.Millisecond, time.Millisecond, nil))
	ctx := context.Background()

	var clusterIDs []string
	if _, err := RunClusterListing(ctx, up, int64Ptr(100), func(c compute.ClusterDetails) error {
		clusterIDs = append(clusterIDs, c.ClusterId)
		return nil
	}); err != nil {
		t.Fatalf("RunClusterListing: %v", err)
	}
	if len(clusterIDs) != 100 {
		t.Fatalf("clusters streamed = %d, want 100", len(clusterIDs))
	}
	if clusterIDs[0] != "cluster-000001" || clusterIDs[99] != "cluster-000100" {
		t.Fatalf("cluster id order wrong: first=%q 100th=%q", clusterIDs[0], clusterIDs[99])
	}
	if got := mock.ClustersRequests(); got != 1 {
		t.Fatalf("cluster requests = %d, want 1 (single-page endpoint)", got)
	}

	var warehouseIDs []string
	if _, err := RunWarehouseListing(ctx, up, int64Ptr(50), func(w sql.EndpointInfo) error {
		warehouseIDs = append(warehouseIDs, w.Id)
		return nil
	}); err != nil {
		t.Fatalf("RunWarehouseListing: %v", err)
	}
	if len(warehouseIDs) != 50 || warehouseIDs[0] != "wh-000001" || warehouseIDs[49] != "wh-000050" {
		t.Fatalf("warehouse ids wrong: len=%d first=%q last=%q",
			len(warehouseIDs), warehouseIDs[0], warehouseIDs[49])
	}
	if got := mock.WarehousesRequests(); got != 1 {
		t.Fatalf("warehouse requests = %d, want 1", got)
	}
}

// TestListJobsForwardsNameFilter verifies the optional name qual reaches the
// upstream query string through the production adapter.
func TestListJobsForwardsNameFilter(t *testing.T) {
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jobs":[{"job_id":7,"settings":{"name":"etl-daily"}}],"has_more":false}`))
	}))
	defer srv.Close()

	up := NewUpstreamClient(srv.URL, func(r *http.Request) error {
		r.Header.Set("Authorization", "Bearer x")
		return nil
	})
	got, _, err := collectJobs(t, context.Background(), up, int64Ptr(10), "etl-daily")
	if err != nil {
		t.Fatalf("collectJobs: %v", err)
	}
	if len(got) != 1 || got[0].JobId != 7 {
		t.Fatalf("unexpected jobs: %+v", got)
	}
	if !strings.Contains(gotQuery, "name=etl-daily") {
		t.Fatalf("name filter not forwarded; query=%q", gotQuery)
	}
	if !strings.Contains(gotQuery, "limit=10") {
		t.Fatalf("limit not forwarded; query=%q", gotQuery)
	}
}

// TestCanceledContextBeforeFirstRequestIssuesNothing verifies the engine
// checks ctx before the first fetch.
func TestCanceledContextBeforeFirstRequestIssuesNothing(t *testing.T) {
	mock := newMockUpstream(t, defaultMockConfig())
	up := newTestUpstreamClient(mock)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := RunJobListing(ctx, up, int64Ptr(100), "", func(j jobs.BaseJob) error { return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if mock.TotalRequests() != 0 {
		t.Fatalf("requests after pre-cancel = %d, want 0", mock.TotalRequests())
	}
}
