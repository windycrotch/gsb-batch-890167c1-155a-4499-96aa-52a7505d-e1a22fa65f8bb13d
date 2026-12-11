package databricks

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/context_key"
)

// mockRateMode controls upstream rate-limit injection.
const (
	mockRateNone    = "none"     // never return 429
	mockRatePerPage = "per-page" // the first request for each page key returns 429
	mockRateAlways  = "always"   // every list request returns 429
)

// mockUpstreamConfig describes the local, credential-free Databricks-like
// upstream used by the acceptance tests.
type mockUpstreamConfig struct {
	// Jobs is the total number of jobs served by /api/2.1/jobs/list.
	Jobs int
	// Clusters / Warehouses are the sizes of the single-page endpoints.
	Clusters   int
	Warehouses int
	// PageSize is used when the client does not send a limit.
	PageSize int
	// RateMode is one of mockRate*.
	RateMode string
	// ListLatency / PermLatency add realistic per-request delay; handlers
	// honour request context cancellation while waiting.
	ListLatency time.Duration
	PermLatency time.Duration
	// IDBase offsets numeric job ids so concurrent queries against separate
	// mock servers get disjoint, identifiable datasets.
	IDBase int64
	// PermRateAlways makes every permission request return 429.
	PermRateAlways bool
}

func defaultMockConfig() mockUpstreamConfig {
	return mockUpstreamConfig{
		Jobs:       500,
		Clusters:   250,
		Warehouses: 200,
		PageSize:   DefaultPageSize,
		RateMode:   mockRatePerPage,
	}
}

// mockUpstream is an in-process HTTP server emulating the Databricks REST
// surface used by the three listing tables and their permission columns.
type mockUpstream struct {
	cfg    mockUpstreamConfig
	server *httptest.Server

	mu       sync.Mutex
	injected map[string]bool

	jobsRequests       atomic.Int64
	clustersRequests   atomic.Int64
	warehousesRequests atomic.Int64
	permRequests       atomic.Int64
	totalRequests      atomic.Int64
	inFlight           atomic.Int64
	openConns          atomic.Int64
}

func newMockUpstream(t *testing.T, cfg mockUpstreamConfig) *mockUpstream {
	t.Helper()
	if cfg.PageSize <= 0 {
		cfg.PageSize = DefaultPageSize
	}
	if cfg.Jobs < 0 {
		cfg.Jobs = 0
	}
	m := &mockUpstream{cfg: cfg, injected: map[string]bool{}}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(m.serve))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			m.openConns.Add(1)
		case http.StateClosed:
			m.openConns.Add(-1)
		}
	}
	srv.Start()
	t.Cleanup(func() { srv.Close() })
	m.server = srv
	return m
}

func (m *mockUpstream) URL() string { return m.server.URL }

// Reset clears request counters and rate-limit injection state so repeated
// measured iterations see the same "first hit per page" scenario.
func (m *mockUpstream) Reset() {
	m.jobsRequests.Store(0)
	m.clustersRequests.Store(0)
	m.warehousesRequests.Store(0)
	m.permRequests.Store(0)
	m.totalRequests.Store(0)
	m.mu.Lock()
	m.injected = map[string]bool{}
	m.mu.Unlock()
}

func (m *mockUpstream) JobsRequests() int64       { return m.jobsRequests.Load() }
func (m *mockUpstream) ClustersRequests() int64   { return m.clustersRequests.Load() }
func (m *mockUpstream) WarehousesRequests() int64 { return m.warehousesRequests.Load() }
func (m *mockUpstream) PermRequests() int64       { return m.permRequests.Load() }
func (m *mockUpstream) TotalRequests() int64      { return m.totalRequests.Load() }
func (m *mockUpstream) InFlight() int64           { return m.inFlight.Load() }
func (m *mockUpstream) OpenConns() int64          { return m.openConns.Load() }

func (m *mockUpstream) serve(w http.ResponseWriter, r *http.Request) {
	m.totalRequests.Add(1)
	m.inFlight.Add(1)
	defer m.inFlight.Add(-1)

	latency := m.cfg.ListLatency
	if strings.HasPrefix(r.URL.Path, "/api/2.0/permissions/") {
		latency = m.cfg.PermLatency
	}
	if latency > 0 {
		select {
		case <-time.After(latency):
		case <-r.Context().Done():
			// Client cancelled (or server shutting down): stop promptly.
			return
		}
	}

	switch {
	case r.URL.Path == "/api/2.1/jobs/list":
		m.handleJobsList(w, r)
	case r.URL.Path == "/api/2.0/clusters/list":
		m.handleClustersList(w, r)
	case r.URL.Path == "/api/2.0/sql/warehouses":
		m.handleWarehousesList(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/2.0/permissions/"):
		m.handlePermissions(w, r)
	default:
		http.NotFound(w, r)
	}
}

func writeMockJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(v)
}

func writeMockRateLimited(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Retry-After", "0")
	w.WriteHeader(http.StatusTooManyRequests)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error_code": "TOO_MANY_REQUESTS",
		"message":    "mock upstream: rate limit injected",
	})
}

// rateLimitDecision implements the configured injection. Page keys identify
// the logical page by kind and offset, so a retried request for the same page
// succeeds after the single injected 429.
func (m *mockUpstream) rateLimitDecision(kind string, r *http.Request) bool {
	switch m.cfg.RateMode {
	case mockRateAlways:
		return true
	case mockRatePerPage:
		offset := cursorOffset(r.URL.Query().Get("page_token"))
		key := kind + ":" + strconv.Itoa(offset)
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.injected[key] {
			return false
		}
		m.injected[key] = true
		return true
	default:
		return false
	}
}

func cursorOffset(token string) int {
	if token == "" {
		return 0
	}
	n, err := strconv.Atoi(token)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func queryLimit(r *http.Request, fallback int) int {
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

func (m *mockUpstream) handleJobsList(w http.ResponseWriter, r *http.Request) {
	m.jobsRequests.Add(1)
	if m.rateLimitDecision("jobs", r) {
		writeMockRateLimited(w)
		return
	}

	offset := cursorOffset(r.URL.Query().Get("page_token"))
	limit := queryLimit(r, m.cfg.PageSize)
	total := m.cfg.Jobs

	jobs := []map[string]any{}
	if offset < total {
		end := min(offset+limit, total)
		jobs = make([]map[string]any, 0, end-offset)
		for i := offset; i < end; i++ {
			id := m.cfg.IDBase + int64(i) + 1
			jobs = append(jobs, map[string]any{
				"job_id":            id,
				"created_time":      int64(1700000000000 + i*1000),
				"creator_user_name": "user@example.com",
				"run_as_user_name":  "user@example.com",
				"format":            "MULTI_TASK",
				"settings": map[string]any{
					"name":                fmt.Sprintf("job-%06d", id),
					"format":              "MULTI_TASK",
					"max_concurrent_runs": 1,
					"timeout_seconds":     3600,
				},
			})
		}
	}

	resp := map[string]any{"jobs": jobs}
	if offset+len(jobs) < total {
		resp["has_more"] = true
		resp["next_page_token"] = strconv.Itoa(offset + len(jobs))
	} else {
		resp["has_more"] = false
	}
	writeMockJSON(w, resp)
}

func (m *mockUpstream) handleClustersList(w http.ResponseWriter, r *http.Request) {
	m.clustersRequests.Add(1)
	if m.rateLimitDecision("clusters", r) {
		writeMockRateLimited(w)
		return
	}
	clusters := make([]map[string]any, 0, m.cfg.Clusters)
	for i := 0; i < m.cfg.Clusters; i++ {
		id := fmt.Sprintf("cluster-%06d", i+1)
		clusters = append(clusters, map[string]any{
			"cluster_id":        id,
			"cluster_name":      "cluster-" + id,
			"state":             "RUNNING",
			"creator_user_name": "user@example.com",
			"spark_version":     "14.3.x-scala2.12",
			"num_workers":       2,
			"cluster_cores":     8.0,
			"cluster_memory_mb": 16384,
		})
	}
	writeMockJSON(w, map[string]any{"clusters": clusters})
}

func (m *mockUpstream) handleWarehousesList(w http.ResponseWriter, r *http.Request) {
	m.warehousesRequests.Add(1)
	if m.rateLimitDecision("warehouses", r) {
		writeMockRateLimited(w)
		return
	}
	warehouses := make([]map[string]any, 0, m.cfg.Warehouses)
	for i := 0; i < m.cfg.Warehouses; i++ {
		id := fmt.Sprintf("wh-%06d", i+1)
		warehouses = append(warehouses, map[string]any{
			"id":                        id,
			"name":                      "warehouse-" + id,
			"state":                     "RUNNING",
			"creator_name":              "user@example.com",
			"cluster_size":              "Small",
			"auto_stop_mins":            10,
			"max_num_clusters":          1,
			"min_num_clusters":          1,
			"enable_photon":             true,
			"enable_serverless_compute": false,
		})
	}
	writeMockJSON(w, map[string]any{"warehouses": warehouses})
}

func (m *mockUpstream) handlePermissions(w http.ResponseWriter, r *http.Request) {
	m.permRequests.Add(1)
	if m.cfg.PermRateAlways {
		writeMockRateLimited(w)
		return
	}
	// Path: /api/2.0/permissions/{objectType}/{objectId}
	rest := strings.TrimPrefix(r.URL.Path, "/api/2.0/permissions/")
	parts := strings.Split(rest, "/")
	objectType, objectID := "", ""
	if len(parts) >= 2 {
		objectType, objectID = parts[0], parts[1]
	}
	writeMockJSON(w, map[string]any{
		"object_id":   objectID,
		"object_type": objectType,
		"access_control_list": []any{
			map[string]any{
				"user_name": "user@example.com",
				"all_permissions": []any{
					map[string]any{"permission_level": "CAN_MANAGE"},
				},
			},
		},
	})
}

// newTestUpstreamClient builds a production UpstreamClient pointed at the mock.
// A static bearer auth visitor is installed so the tests also exercise the
// adapter's auth header path.
func newTestUpstreamClient(m *mockUpstream, opts ...UpstreamOption) *UpstreamClient {
	auth := func(req *http.Request) error {
		req.Header.Set("Authorization", "Bearer mock-token")
		return nil
	}
	return NewUpstreamClient(m.URL(), auth, opts...)
}

// testContext returns a context carrying a real hclog logger under the SDK's
// logger context key. The production hydrate/client code calls
// plugin.Logger(ctx), which is an unchecked type assertion that panics on a
// bare context outside a running Steampipe server. Test logs are discarded to
// keep the acceptance output focused on pass/fail and budget evidence.
func testContext() context.Context {
	logger := hclog.New(&hclog.LoggerOptions{
		Name:   "databricks-acceptance",
		Level:  hclog.Error,
		Output: io.Discard,
	})
	return context.WithValue(context.Background(), context_key.Logger, logger)
}

// waitForCounter polls a mock counter until it reaches at least want or the
// deadline elapses. It is used by cancellation tests to synchronise on the
// first in-flight request.
func waitForCounter(t *testing.T, get func() int64, want int64, timeout time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if get() >= want {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return get() >= want
}

// percentile returns the p-th percentile (0..100) of durations using the
// nearest-rank method on a copy of the slice.
func percentileDurations(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sortDurations(sorted)
	rank := int(float64(len(sorted))*p/100 + 0.999999) // ceil
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

func sortDurations(ds []time.Duration) {
	for i := 1; i < len(ds); i++ {
		for j := i; j > 0 && ds[j] < ds[j-1]; j-- {
			ds[j], ds[j-1] = ds[j-1], ds[j]
		}
	}
}
