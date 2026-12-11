package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	errReset   = errors.New("read tcp 127.0.0.1:1234->127.0.0.1:80: read: connection reset by peer")
	errRefused = errors.New("dial tcp 127.0.0.1:1: connect: connection refused")
)

func immediateSleep(_ context.Context, _ time.Duration) error { return nil }

func fastRetryConfig(maxAttempts int) RetryConfig {
	return RetryConfig{
		MaxAttempts: maxAttempts,
		BaseDelay:   time.Millisecond,
		MaxDelay:    5 * time.Millisecond,
		MaxElapsed:  5 * time.Second,
		Sleep:       immediateSleep,
	}
}

func testRetryClient(t *testing.T, srv *httptest.Server) *RestApiClient {
	t.Helper()
	base, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return &RestApiClient{BaseURL: base, Client: srv.Client()}
}

func TestDoRequestWithRetry_SucceedsAfterTransient5xx(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"message":"temporarily unavailable"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	client := testRetryClient(t, srv)

	result := client.DoRequestWithRetry(context.Background(), http.MethodPost, "/api/mappings",
		[]byte(`{}`), "", "", fastRetryConfig(4))

	require.NotNil(t, result.Response)
	assert.Equal(t, http.StatusOK, result.Response.StatusCode)
	assert.Equal(t, int32(3), calls.Load(), "expected 3 HTTP attempts (2 failures + success)")
	assert.Equal(t, 3, result.Report.Attempts)
	assert.True(t, result.Report.Retried)
	assert.False(t, result.Report.Exhausted)

	apiErr := ErrorFromRetryResult(result, fastRetryConfig(4), http.MethodPost, "/api/mappings")
	assert.Nil(t, apiErr, "successful final response must not produce APIError")
}

func TestDoRequestWithRetry_ExhaustsOnPersistent500(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"message":"boom"}`))
	}))
	defer srv.Close()
	base, _ := url.Parse(srv.URL)
	client := &RestApiClient{BaseURL: base, Client: srv.Client()}

	cfg := fastRetryConfig(3)
	start := time.Now()
	result := client.DoRequestWithRetry(context.Background(), http.MethodDelete, "/api/m", nil, "", "", cfg)
	elapsed := time.Since(start)

	require.NotNil(t, result.Response)
	assert.Equal(t, http.StatusInternalServerError, result.Response.StatusCode)
	assert.Equal(t, int32(3), calls.Load())
	assert.Equal(t, 3, result.Report.Attempts)
	assert.True(t, result.Report.Exhausted)
	assert.Less(t, elapsed, 2*time.Second, "no-op sleeps must make exhaustion fast")

	apiErr := ErrorFromRetryResult(result, cfg, http.MethodDelete, "/api/m")
	require.NotNil(t, apiErr)
	assert.True(t, apiErr.Exhausted)
	assert.Contains(t, apiErr.Error(), "status 500")
	assert.Contains(t, apiErr.Error(), "retried 2 time(s)")
	assert.Contains(t, apiErr.Error(), "re-run the import to converge")
}

func TestDoRequestWithRetry_NonRetryable4xxNotRetried(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"message":"bad field"}`))
	}))
	defer srv.Close()
	base, _ := url.Parse(srv.URL)
	client := &RestApiClient{BaseURL: base, Client: srv.Client()}

	result := client.DoRequestWithRetry(context.Background(), http.MethodPost, "/api/m", []byte(`{}`), "", "", fastRetryConfig(5))

	require.NotNil(t, result.Response)
	assert.Equal(t, http.StatusBadRequest, result.Response.StatusCode)
	assert.Equal(t, int32(1), calls.Load(), "400 must not be retried")
	assert.False(t, result.Report.Retried)

	apiErr := ErrorFromRetryResult(result, fastRetryConfig(5), http.MethodPost, "/api/m")
	require.NotNil(t, apiErr)
	assert.Equal(t, "bad field", apiErr.Message)
}

func TestDoRequestWithRetry_404NotRetriedByDefault(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	base, _ := url.Parse(srv.URL)
	client := &RestApiClient{BaseURL: base, Client: srv.Client()}

	result := client.DoRequestWithRetry(context.Background(), http.MethodDelete, "/api/m", nil, "", "", fastRetryConfig(4))
	assert.Equal(t, http.StatusNotFound, result.Response.StatusCode)
	assert.Equal(t, int32(1), calls.Load())
}

func TestDoRequestWithRetry_ConnectionResetRetriedThenSucceeds(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("response writer does not support hijacking")
				return
			}
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_ = conn.Close() // abrupt close -> client sees reset/EOF
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	base, _ := url.Parse(srv.URL)
	client := &RestApiClient{BaseURL: base, Client: srv.Client()}

	result := client.DoRequestWithRetry(context.Background(), http.MethodPost, "/api/m", []byte(`{}`), "", "", fastRetryConfig(4))

	require.NotNil(t, result.Response, "second attempt should succeed after reset")
	assert.Equal(t, http.StatusOK, result.Response.StatusCode)
	assert.Equal(t, int32(2), calls.Load())
	assert.Equal(t, 2, result.Report.Attempts)
}

func TestDoRequestWithRetry_ConnectionResetPersistentExhausts(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("no hijack")
			return
		}
		conn, _, err := hj.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer srv.Close()
	base, _ := url.Parse(srv.URL)
	client := &RestApiClient{BaseURL: base, Client: srv.Client()}

	cfg := fastRetryConfig(3)
	result := client.DoRequestWithRetry(context.Background(), http.MethodGet, "/api/m", nil, "", "", cfg)

	assert.Nil(t, result.Response)
	require.NotNil(t, result.TransportErr)
	assert.Equal(t, 3, result.Report.Attempts)
	assert.True(t, result.Report.Retried)

	apiErr := ErrorFromRetryResult(result, cfg, http.MethodGet, "/api/m")
	require.NotNil(t, apiErr)
	assert.True(t, apiErr.Transport)
	assert.Contains(t, apiErr.Error(), "failed after 3 attempt(s)")
}

func TestDoRequestWithRetry_ElapsedBudgetBound(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	base, _ := url.Parse(srv.URL)
	client := &RestApiClient{BaseURL: base, Client: srv.Client()}

	cfg := RetryConfig{
		MaxAttempts: 100, // attempt cap is high; the elapsed budget must bind first
		BaseDelay:   10 * time.Millisecond,
		MaxDelay:    10 * time.Millisecond,
		MaxElapsed:  80 * time.Millisecond,
		// real (context-aware) sleep to exercise the budget
	}
	start := time.Now()
	result := client.DoRequestWithRetry(context.Background(), http.MethodGet, "/api/m", nil, "", "", cfg)
	elapsed := time.Since(start)

	assert.Less(t, elapsed, 2*time.Second, "must not hang beyond the bounded budget")
	assert.Less(t, result.Report.Attempts, 100, "elapsed budget should stop the loop before the attempt cap")
	assert.GreaterOrEqual(t, result.Report.Attempts, 1)
	assert.Less(t, int(calls.Load()), 100)
	// The loop ends either with the last 503 response (terminal return) or a
	// budget-cancellation error; both are bounded, explicit outcomes.
	if result.Response != nil {
		assert.Equal(t, http.StatusServiceUnavailable, result.Response.StatusCode)
	} else {
		require.NotNil(t, result.TransportErr)
		assert.Contains(t, result.TransportErr.Error(), "retry budget cancelled")
	}
}

func TestDoRequestWithRetry_ContextCancellationStopsLoop(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	base, _ := url.Parse(srv.URL)
	client := &RestApiClient{BaseURL: base, Client: srv.Client()}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled

	result := client.DoRequestWithRetry(ctx, http.MethodGet, "/api/m", nil, "", "", fastRetryConfig(5))
	assert.Equal(t, 0, int(calls.Load()), "no request should be sent with a cancelled context")
	assert.Nil(t, result.Response)
	require.NotNil(t, result.TransportErr)
}

func TestClassification(t *testing.T) {
	assert.True(t, IsRetryableHTTPStatus(500, nil))
	assert.True(t, IsRetryableHTTPStatus(502, nil))
	assert.True(t, IsRetryableHTTPStatus(503, nil))
	assert.True(t, IsRetryableHTTPStatus(504, nil))
	assert.True(t, IsRetryableHTTPStatus(429, nil))
	assert.False(t, IsRetryableHTTPStatus(400, nil))
	assert.False(t, IsRetryableHTTPStatus(404, nil))
	assert.False(t, IsRetryableHTTPStatus(409, nil))

	lockBody := []byte(`{"type":"ConcurrentModificationException","message":"concurrent modification"}`)
	assert.True(t, IsTransientLockConflict(400, lockBody))
	assert.True(t, IsTransientLockConflict(409, lockBody))
	assert.False(t, IsTransientLockConflict(409, []byte(`{"message":"already exists"}`)))

	existsBody := []byte(`{"message":"system mapping already exists"}`)
	assert.True(t, IsAlreadyExistsConflict(409, nil))
	assert.True(t, IsAlreadyExistsConflict(400, existsBody))
	assert.False(t, IsAlreadyExistsConflict(400, lockBody))
	assert.False(t, IsAlreadyExistsConflict(500, nil))

	assert.True(t, IsRetryableTransportError(errReset))
	assert.True(t, IsRetryableTransportError(errRefused))
	assert.False(t, IsRetryableTransportError(context.Canceled))
	assert.False(t, IsRetryableTransportError(context.DeadlineExceeded))
}

func TestBackoffDelay_RespectsCapsAndRetryAfter(t *testing.T) {
	cfg := NormalizeRetryConfig(RetryConfig{BaseDelay: 10 * time.Millisecond, MaxDelay: 100 * time.Millisecond})
	for attempt := 1; attempt <= 6; attempt++ {
		d := backoffDelay(cfg, attempt, nil)
		assert.GreaterOrEqual(t, d, time.Duration(0))
		assert.LessOrEqual(t, d, cfg.MaxDelay)
	}

	header := http.Header{}
	header.Set("Retry-After", "5")
	d := backoffDelay(cfg, 1, header)
	assert.GreaterOrEqual(t, d, 5*time.Second, "Retry-After must be honoured")

	headerDate := http.Header{}
	headerDate.Set("Retry-After", time.Now().Add(3*time.Second).UTC().Format(http.TimeFormat))
	d = backoffDelay(cfg, 1, headerDate)
	assert.GreaterOrEqual(t, d, 2*time.Second)
}
