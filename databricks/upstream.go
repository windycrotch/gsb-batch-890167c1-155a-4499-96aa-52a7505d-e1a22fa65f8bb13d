package databricks

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/databricks/databricks-sdk-go/service/compute"
	"github.com/databricks/databricks-sdk-go/service/iam"
	"github.com/databricks/databricks-sdk-go/service/jobs"
	"github.com/databricks/databricks-sdk-go/service/sql"
)

// maxUpstreamBodyBytes bounds a single decoded response body. Listing pages
// are small (100 resources); the limit mainly protects against a misbehaving
// upstream streaming unbounded data into memory.
const maxUpstreamBodyBytes = 64 << 20 // 64 MiB

// UpstreamClient is the HTTP adapter used by the stable listing and
// permission path. It speaks the same Databricks REST protocols and decodes
// into the generated SDK types (identical JSON tags), while pagination,
// bounded rate-limit retries, cancellation and connection release are owned
// by this plugin instead of the SDK's long polling retry loop.
//
// Auth is supplied through an Authenticate function derived from the resolved
// databricks.Config (PAT, OAuth, profile or basic auth), so no credential
// handling is duplicated here.
type UpstreamClient struct {
	baseURL      string
	httpClient   *http.Client
	authenticate func(*http.Request) error
	userAgent    string

	// retry controls the bounded rate-limit policy for every GET.
	maxAttempts int
	baseBackoff time.Duration
	maxBackoff  time.Duration
	sleeper     Sleeper
}

// UpstreamOption customises an UpstreamClient (mainly used by tests).
type UpstreamOption func(*UpstreamClient)

// WithUpstreamHTTPClient replaces the underlying HTTP client.
func WithUpstreamHTTPClient(client *http.Client) UpstreamOption {
	return func(u *UpstreamClient) {
		if client != nil {
			u.httpClient = client
		}
	}
}

// WithUpstreamRetry overrides the bounded rate-limit policy.
func WithUpstreamRetry(maxAttempts int, baseBackoff, maxBackoff time.Duration, sleeper Sleeper) UpstreamOption {
	return func(u *UpstreamClient) {
		if maxAttempts > 0 {
			u.maxAttempts = maxAttempts
		}
		if baseBackoff > 0 {
			u.baseBackoff = baseBackoff
		}
		if maxBackoff > 0 {
			u.maxBackoff = maxBackoff
		}
		if sleeper != nil {
			u.sleeper = sleeper
		}
	}
}

// NewUpstreamClient builds an adapter for baseURL. authenticate may be nil for
// an unauthenticated local mock.
func NewUpstreamClient(baseURL string, authenticate func(*http.Request) error, opts ...UpstreamOption) *UpstreamClient {
	u := &UpstreamClient{
		baseURL:      strings.TrimRight(baseURL, "/"),
		httpClient:   &http.Client{Transport: newUpstreamTransport()},
		authenticate: authenticate,
		userAgent:    pluginName + "/0.1.0",
		maxAttempts:  DefaultMaxAttempts,
		baseBackoff:  DefaultBaseBackoff,
		maxBackoff:   DefaultMaxBackoff,
		sleeper:      defaultSleeper,
	}
	for _, opt := range opts {
		opt(u)
	}
	return u
}

func newUpstreamTransport() *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		// Reuse keep-alive connections across the pages and permission
		// requests of one query; tuned similarly to the generated SDK.
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       180 * time.Second,
		TLSHandshakeTimeout:   30 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// CloseIdleConnections releases pooled connections. It is safe to call after a
// cancelled query; in-flight requests are already bound to their context.
func (u *UpstreamClient) CloseIdleConnections() {
	if u.httpClient != nil {
		u.httpClient.CloseIdleConnections()
	}
}

// doJSONOnce performs a single GET request and decodes the JSON response into
// out. The response body is always fully read (up to the cap) and closed so
// the TCP connection can be reused or released promptly. Rate-limit retries
// are the caller's responsibility (the enumeration engine for pages,
// withRateLimitRetry for permission calls).
func (u *UpstreamClient) doJSONOnce(ctx context.Context, path string, query url.Values, out interface{}) error {
	requestURL := u.baseURL + path
	if len(query) > 0 {
		requestURL += "?" + query.Encode()
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if u.userAgent != "" {
		req.Header.Set("User-Agent", u.userAgent)
	}
	if u.authenticate != nil {
		if err := u.authenticate(req); err != nil {
			return fmt.Errorf("apply upstream auth: %w", err)
		}
	}

	resp, err := u.httpClient.Do(req)
	if err != nil {
		// A context cancellation surfaces here (or via body read); do not
		// retry cancellation.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBodyBytes+1))
	_ = resp.Body.Close()
	if readErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("read upstream response %s: %w", path, readErr)
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if out != nil {
			if err := json.Unmarshal(body, out); err != nil {
				return fmt.Errorf("decode upstream response %s: %w", path, err)
			}
		}
		return nil
	}

	return &UpstreamError{
		Method:     http.MethodGet,
		Path:       path,
		StatusCode: resp.StatusCode,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		Body:       string(body),
	}
}

// parseRetryAfter parses the Retry-After header as either delta-seconds or an
// HTTP date. Unparseable / absent values yield 0.
func parseRetryAfter(value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if secs, err := strconv.Atoi(value); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(value); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

// clampPageSize keeps the Databricks jobs page size within its documented
// (0,100] range.
func clampPageSize(requested, fallback int) int {
	if requested <= 0 {
		return fallback
	}
	if requested > DefaultPageSize {
		return DefaultPageSize
	}
	return requested
}

// ListJobsPage fetches one /api/2.1/jobs/list page.
func (u *UpstreamClient) ListJobsPage(ctx context.Context, req PageRequest, name string) (Page[jobs.BaseJob], error) {
	query := url.Values{}
	query.Set("limit", strconv.Itoa(clampPageSize(req.Limit, DefaultPageSize)))
	query.Set("expand_tasks", "true")
	if name != "" {
		query.Set("name", name)
	}
	if req.Cursor != "" {
		query.Set("page_token", req.Cursor)
	}

	var resp jobs.ListJobsResponse
	if err := u.doJSONOnce(ctx, "/api/2.1/jobs/list", query, &resp); err != nil {
		return Page[jobs.BaseJob]{}, err
	}
	return Page[jobs.BaseJob]{
		Items:      resp.Jobs,
		NextCursor: resp.NextPageToken,
		HasMore:    resp.HasMore && resp.NextPageToken != "",
	}, nil
}

// ListClustersPage fetches /api/2.0/clusters/list. This endpoint returns the
// full cluster set in one response in the supported SDK version; the engine
// still applies LIMIT, de-duplication and cancellation uniformly.
func (u *UpstreamClient) ListClustersPage(ctx context.Context, _ PageRequest) (Page[compute.ClusterDetails], error) {
	var resp compute.ListClustersResponse
	if err := u.doJSONOnce(ctx, "/api/2.0/clusters/list", nil, &resp); err != nil {
		return Page[compute.ClusterDetails]{}, err
	}
	return Page[compute.ClusterDetails]{Items: resp.Clusters}, nil
}

// ListWarehousesPage fetches /api/2.0/sql/warehouses.
func (u *UpstreamClient) ListWarehousesPage(ctx context.Context, _ PageRequest) (Page[sql.EndpointInfo], error) {
	var resp sql.ListWarehousesResponse
	if err := u.doJSONOnce(ctx, "/api/2.0/sql/warehouses", nil, &resp); err != nil {
		return Page[sql.EndpointInfo]{}, err
	}
	return Page[sql.EndpointInfo]{Items: resp.Warehouses}, nil
}

// GetPermissions fetches the permission set for one object, applying the same
// bounded rate-limit retry policy as page enumeration.
func (u *UpstreamClient) GetPermissions(ctx context.Context, objectType, objectID string) (*iam.ObjectPermissions, error) {
	path := "/api/2.0/permissions/" + url.PathEscape(objectType) + "/" + url.PathEscape(objectID)
	perm, _, _, err := withRateLimitRetry[*iam.ObjectPermissions](
		ctx, "permissions."+objectType, u.maxAttempts, u.baseBackoff, u.maxBackoff,
		u.sleeper, DefaultRateLimitClassifier,
		func(ctx context.Context) (*iam.ObjectPermissions, error) {
			var decoded iam.ObjectPermissions
			if err := u.doJSONOnce(ctx, path, nil, &decoded); err != nil {
				return nil, err
			}
			return &decoded, nil
		})
	if err != nil {
		return nil, err
	}
	return perm, nil
}

// ---- Production listing entry points shared by the table hydrates and the
// local-mock acceptance tests (so the tests exercise the exact production
// orchestration rather than a same-layer substitute). ----

// RunJobListing enumerates jobs through the stable engine and streams each
// distinct job via emit.
func RunJobListing(ctx context.Context, up *UpstreamClient, limit *int64, name string, emit func(jobs.BaseJob) error) (EnumerationStats, error) {
	cfg := DefaultEnumerateConfig(limit, DefaultPageSize)
	cfg.Scope = "jobs.list"
	return Enumerate(ctx, cfg,
		func(ctx context.Context, req PageRequest) (Page[jobs.BaseJob], error) {
			return up.ListJobsPage(ctx, req, name)
		},
		func(j jobs.BaseJob) string { return strconv.FormatInt(j.JobId, 10) },
		emit,
	)
}

// RunClusterListing enumerates clusters through the stable engine.
func RunClusterListing(ctx context.Context, up *UpstreamClient, limit *int64, emit func(compute.ClusterDetails) error) (EnumerationStats, error) {
	cfg := DefaultEnumerateConfig(limit, DefaultPageSize)
	cfg.Scope = "clusters.list"
	return Enumerate(ctx, cfg,
		up.ListClustersPage,
		func(c compute.ClusterDetails) string { return c.ClusterId },
		emit,
	)
}

// RunWarehouseListing enumerates SQL warehouses through the stable engine.
func RunWarehouseListing(ctx context.Context, up *UpstreamClient, limit *int64, emit func(sql.EndpointInfo) error) (EnumerationStats, error) {
	cfg := DefaultEnumerateConfig(limit, DefaultPageSize)
	cfg.Scope = "warehouses.list"
	return Enumerate(ctx, cfg,
		up.ListWarehousesPage,
		func(w sql.EndpointInfo) string { return w.Id },
		emit,
	)
}
