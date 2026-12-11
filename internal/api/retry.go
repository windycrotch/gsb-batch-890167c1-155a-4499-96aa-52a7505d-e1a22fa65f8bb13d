package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-framework/diag"
)

// Bounded retry defaults for Cloud Connector mutations and reads.
//
// The budgets are deliberately small and finite: a single logical API call
// (including every retry and back-off sleep) is capped at DefaultRetryMaxElapsed
// so a flaky connector can never make a Terraform apply hang beyond 30s or
// retry forever.
const (
	// DefaultRetryMaxAttempts is the total number of HTTP attempts (first
	// attempt plus up to three retries).
	DefaultRetryMaxAttempts = 4
	// DefaultRetryBaseDelay is the back-off before the first retry.
	DefaultRetryBaseDelay = 200 * time.Millisecond
	// DefaultRetryMaxDelay caps the exponential back-off on its own.
	DefaultRetryMaxDelay = time.Second
	// DefaultRetryMaxElapsed is the hard wall-clock budget for one logical call.
	DefaultRetryMaxElapsed = 30 * time.Second

	// maxRetryBodyBytes caps how many bytes of a response body the retry layer
	// buffers for classification and caller decoding (64 MiB, same as the
	// helper layer's response cap).
	maxRetryBodyBytes = 64 << 20
)

// RetryConfig controls the bounded retry loop used by
// RestApiClient.DoRequestWithRetry. Zero values are replaced with the defaults
// by NormalizeRetryConfig.
type RetryConfig struct {
	// MaxAttempts is the total number of HTTP attempts (>=1).
	MaxAttempts int
	// BaseDelay is the initial exponential back-off.
	BaseDelay time.Duration
	// MaxDelay caps the per-retry back-off.
	MaxDelay time.Duration
	// MaxElapsed caps the total time spent in the retry loop, including sleeps.
	MaxElapsed time.Duration
	// Sleep waits between attempts. If nil, a context-aware timer is used.
	// Tests inject an immediate/no-op sleep to keep suites fast.
	Sleep func(ctx context.Context, d time.Duration) error
	// ShouldRetryStatus optionally overrides status-code retry classification.
	// The default retries 429 and 5xx responses.
	ShouldRetryStatus func(statusCode int, body []byte) bool
	// ShouldRetryTransportErr optionally overrides transport-error classification.
	// The default retries connection resets/refusals and truncated responses.
	ShouldRetryTransportErr func(err error) bool
}

// NormalizeRetryConfig returns a copy of cfg with zero fields filled by the
// provider defaults.
func NormalizeRetryConfig(cfg RetryConfig) RetryConfig {
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = DefaultRetryMaxAttempts
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = DefaultRetryBaseDelay
	}
	if cfg.MaxDelay <= 0 {
		cfg.MaxDelay = DefaultRetryMaxDelay
	}
	if cfg.MaxElapsed <= 0 {
		cfg.MaxElapsed = DefaultRetryMaxElapsed
	}
	if cfg.MaxDelay < cfg.BaseDelay {
		cfg.MaxDelay = cfg.BaseDelay
	}
	if cfg.Sleep == nil {
		cfg.Sleep = defaultRetrySleep
	}
	if cfg.ShouldRetryStatus == nil {
		cfg.ShouldRetryStatus = IsRetryableHTTPStatus
	}
	if cfg.ShouldRetryTransportErr == nil {
		cfg.ShouldRetryTransportErr = IsRetryableTransportError
	}
	return cfg
}

// DefaultRetryConfig is the production retry policy for system mapping calls.
func DefaultRetryConfig() RetryConfig {
	return NormalizeRetryConfig(RetryConfig{})
}

// NoRetryConfig disables retries (one attempt only) while keeping the 30s
// outer budget semantics available to callers that want raw behaviour.
func NoRetryConfig() RetryConfig {
	cfg := NormalizeRetryConfig(RetryConfig{MaxAttempts: 1, MaxElapsed: 0})
	cfg.MaxElapsed = 0
	return cfg
}

func defaultRetrySleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// CallReport describes the attempts made by one DoRequestWithRetry call.
type CallReport struct {
	// Attempts is the total number of HTTP requests actually sent.
	Attempts int
	// Retried is true when at least one additional attempt followed a failure.
	Retried bool
	// Exhausted is true when the last failure was retryable but the attempt or
	// elapsed budget ran out.
	Exhausted bool
}

// RetryResult is the outcome of a retry-aware call.
type RetryResult struct {
	// Response is the final HTTP response. When no HTTP response was ever
	// received (transport failure on the last attempt), Response is nil and
	// TransportErr carries the last error. The response body is buffered and
	// replaced with a readable NopCloser so callers can inspect/decode it.
	Response     *http.Response
	Report       CallReport
	TransportErr error
}

// IsRetryableHTTPStatus reports whether a status code represents a transient
// server-side condition worth retrying: rate limiting (429) and 5xx.
func IsRetryableHTTPStatus(statusCode int, _ []byte) bool {
	switch statusCode {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

// IsTransientLockConflict reports whether a 4xx response is the SCC internal
// mutation-lock contention (ConcurrentModificationException) or an equivalent
// transient "try again" condition. Such responses are safe to retry with
// back-off because the server did not apply the request. A bare 409 without a
// lock marker is left to the caller as an already-exists conflict.
func IsTransientLockConflict(statusCode int, body []byte) bool {
	if statusCode == http.StatusTooManyRequests {
		return true
	}
	if statusCode != http.StatusConflict && statusCode != http.StatusBadRequest {
		return false
	}
	lower := bytes.ToLower(body)
	for _, marker := range []string{
		"concurrentmodificationexception",
		"concurrent modification",
		"system is busy",
		"try again later",
		"lock is held",
		"internal lock",
	} {
		if bytes.Contains(lower, []byte(marker)) {
			return true
		}
	}
	return false
}

// IsAlreadyExistsConflict reports whether a non-retryable conflict response
// means the target mapping already exists server-side. The caller reconciles
// by reading the existing record instead of treating this as a hard failure.
func IsAlreadyExistsConflict(statusCode int, body []byte) bool {
	if statusCode == http.StatusConflict {
		return true
	}
	if statusCode != http.StatusBadRequest {
		return false
	}
	lower := bytes.ToLower(body)
	for _, marker := range []string{
		"already exists",
		"already present",
		"duplicate",
		"mapping exists",
		"systemmappingexists",
		"entity already exists",
	} {
		if bytes.Contains(lower, []byte(marker)) {
			return true
		}
	}
	return false
}

// IsRetryableTransportError classifies connection-level failures that are
// typically transient: reset by peer, refused connection, truncated frames and
// temporary network unavailability.
func IsRetryableTransportError(err error) bool {
	if err == nil {
		return false
	}
	if strings.Contains(err.Error(), "context deadline exceeded") {
		// A deadline is governed by the outer retry budget; do not classify a
		// budget expiry as a fresh retryable transport error.
		return false
	}
	if isContextCanceled(err) {
		return false
	}
	for _, marker := range []string{
		"connection reset by peer",
		"wsarecv: connection reset",
		"connection reset",
		"connection refused",
		"connect: connection refused",
		"connection aborted",
		"broken pipe",
		"eof",
		"unexpected eof",
		"server closed",
		"no such host", // DNS hiccups are often transient in containerised SCC deployments
		"network is unreachable",
		"a socket operation",
		"forcibly closed",
		"timeout",
		"deadline exceeded",
	} {
		if strings.Contains(strings.ToLower(err.Error()), marker) {
			return true
		}
	}
	return false
}

func isContextCanceled(err error) bool {
	return strings.Contains(err.Error(), context.Canceled.Error())
}

// DoRequestWithRetry executes one HTTP request with bounded retries for
// transient server/transport failures. It is the retry-aware counterpart of
// DoRequest and does not emit Terraform diagnostics itself; callers inspect
// the final response (or TransportErr) and convert failures to diagnostics or
// domain errors.
func (c *RestApiClient) DoRequestWithRetry(
	ctx context.Context,
	method string,
	endpoint string,
	body []byte,
	acceptType string,
	contentType string,
	cfg RetryConfig,
) RetryResult {
	cfg = NormalizeRetryConfig(cfg)

	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.MaxElapsed > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.MaxElapsed)
		defer cancel()
	}

	endpointURL, err := buildEndpointURL(c.BaseURL, endpoint)
	if err != nil {
		return RetryResult{
			TransportErr: fmt.Errorf("invalid endpoint URL %s: %w", endpoint, err),
			Report:       CallReport{Attempts: 0},
		}
	}

	var lastTransportErr error
	report := CallReport{}

	for attempt := 1; attempt <= cfg.MaxAttempts; attempt++ {
		report.Attempts = attempt
		if attempt > 1 {
			report.Retried = true
		}

		if err := ctx.Err(); err != nil {
			report.Exhausted = attempt > 1 || cfg.MaxAttempts > 1
			return RetryResult{
				Report:       report,
				TransportErr: fmt.Errorf("retry budget cancelled before attempt %d for %s %s: %w", attempt, method, endpointURL, err),
			}
		}

		req, err := http.NewRequestWithContext(ctx, method, endpointURL, bytes.NewReader(body))
		if err != nil {
			return RetryResult{
				Report:       report,
				TransportErr: fmt.Errorf("failed to create request for %s %s: %w", method, endpointURL, err),
			}
		}

		if acceptType != "" {
			req.Header.Set("Accept", acceptType)
		} else {
			req.Header.Set("Accept", "*/*")
		}
		if body != nil {
			if contentType != "" {
				req.Header.Set("Content-Type", contentType)
			} else {
				req.Header.Set("Content-Type", "application/json")
			}
		}
		if c.Username != "" && c.Password != "" {
			req.SetBasicAuth(c.Username, c.Password)
		}

		resp, err := c.Client.Do(req)
		if err != nil {
			lastTransportErr = err
			// Do not retry a context cancellation/deadline: the outer budget is
			// exhausted or the caller cancelled.
			if ctx.Err() != nil || !cfg.ShouldRetryTransportErr(err) || attempt == cfg.MaxAttempts {
				report.Exhausted = attempt > 1 && cfg.ShouldRetryTransportErr(err) && attempt == cfg.MaxAttempts
				return RetryResult{Report: report, TransportErr: err}
			}
			if waitErr := cfg.Sleep(ctx, backoffDelay(cfg, attempt, nil)); waitErr != nil {
				return RetryResult{Report: report, TransportErr: fmt.Errorf("retry wait cancelled: %w", waitErr)}
			}
			continue
		}

		// Buffer the body so retry classification and the caller's decode
		// can both use it; cap reads like the rest of the client.
		bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRetryBodyBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			lastTransportErr = fmt.Errorf("failed to read response body: %w", readErr)
			if ctx.Err() != nil || attempt == cfg.MaxAttempts {
				report.Exhausted = attempt > 1
				return RetryResult{Report: report, TransportErr: lastTransportErr}
			}
			if waitErr := cfg.Sleep(ctx, backoffDelay(cfg, attempt, nil)); waitErr != nil {
				return RetryResult{Report: report, TransportErr: fmt.Errorf("retry wait cancelled: %w", waitErr)}
			}
			continue
		}
		resp.Body = io.NopCloser(bytes.NewReader(bodyBytes))

		if isSuccessStatus(resp.StatusCode) {
			return RetryResult{Response: resp, Report: report}
		}

		retryable := cfg.ShouldRetryStatus(resp.StatusCode, bodyBytes)
		if retryable && attempt < cfg.MaxAttempts && ctx.Err() == nil {
			delay := backoffDelay(cfg, attempt, resp.Header)
			if waitErr := cfg.Sleep(ctx, delay); waitErr != nil {
				return RetryResult{Response: resp, Report: report}
			}
			continue
		}

		// Terminal response (non-retryable, or retry budget exhausted).
		report.Exhausted = retryable && attempt == cfg.MaxAttempts
		return RetryResult{Response: resp, Report: report}
	}

	// Unreachable in practice, but keep a defensive explicit failure.
	return RetryResult{
		Report:       report,
		TransportErr: fmt.Errorf("retry loop ended without a result for %s %s after %d attempts", method, endpointURL, cfg.MaxAttempts),
	}
}

func isSuccessStatus(code int) bool {
	return code == http.StatusOK || code == http.StatusCreated || code == http.StatusNoContent
}

// backoffDelay computes the delay after the failed attempt numbered `attempt`
// (1-based). Exponential growth with full jitter avoids synchronized retry
// storms when many Terraform resources hit the SCC mutation lock at once.
// A Retry-After header (seconds or HTTP date) is honoured when it asks for
// longer than the computed back-off.
func backoffDelay(cfg RetryConfig, attempt int, header http.Header) time.Duration {
	exp := attempt
	if exp > 6 {
		exp = 6
	}
	base := cfg.BaseDelay * time.Duration(1<<(exp-1))
	if base > cfg.MaxDelay {
		base = cfg.MaxDelay
	}
	// Full jitter: uniform in [0, base].
	jittered := time.Duration(rand.Int63n(int64(base) + 1))
	delay := jittered

	if header != nil {
		if ra := header.Get("Retry-After"); ra != "" {
			if secs, err := parseRetryAfterSeconds(ra); err == nil {
				retryAfter := time.Duration(secs) * time.Second
				if retryAfter > delay {
					delay = retryAfter
				}
			}
		}
	}
	if cfg.MaxElapsed > 0 && delay > cfg.MaxElapsed {
		delay = cfg.MaxElapsed
	}
	return delay
}

func parseRetryAfterSeconds(value string) (int, error) {
	value = strings.TrimSpace(value)
	if n, err := parseIntSimple(value); err == nil {
		return n, nil
	}
	if t, err := http.ParseTime(value); err == nil {
		d := time.Until(t)
		if d < 0 {
			return 0, nil
		}
		secs := int(d.Seconds())
		if secs < 1 {
			secs = 1
		}
		return secs, nil
	}
	return 0, fmt.Errorf("unparseable Retry-After %q", value)
}

func parseIntSimple(s string) (int, error) {
	n := 0
	if s == "" {
		return 0, fmt.Errorf("empty")
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0, fmt.Errorf("not an integer")
		}
		n = n*10 + int(r-'0')
	}
	return n, nil
}

// RetryDiagnosticDetail builds an explicit, operator-facing suffix describing
// retry exhaustion for a failed call. It is appended to the standard API error
// diagnostic so the failure names the attempt count and bounded policy.
func RetryDiagnosticDetail(report CallReport, cfg RetryConfig) string {
	if report.Attempts <= 1 {
		return ""
	}
	if report.Exhausted {
		return fmt.Sprintf(" The request was retried %d time(s) (max %d attempts) because the Cloud Connector kept returning a retryable error; giving up after the bounded retry budget (max elapsed %s). The mapping may already exist on the server — re-run the import to converge instead of recreating.",
			report.Attempts-1, cfg.MaxAttempts, cfg.MaxElapsed)
	}
	return fmt.Sprintf(" The request failed after %d attempt(s).", report.Attempts)
}

// APIError is the structured, retry-aware failure returned by the system
// mapping synchronization layer (and any caller of DoRequestWithRetry that uses
// ErrorFromRetryResult). It preserves the server's message while scrubbing
// credentials and records how many HTTP attempts were made.
type APIError struct {
	Method     string
	URL        string
	StatusCode int
	Message    string
	Body       string
	// Attempts is the number of HTTP attempts for the single logical call that
	// failed.
	Attempts int
	// Requests is the cumulative number of HTTP requests for the whole
	// high-level operation (e.g. create-plus-reconcile GET); callers/sync
	// layers populate it.
	Requests  int
	Retried   bool
	Exhausted bool
	Transport bool
	// Hint carries the bounded-retry explanation (empty when no retry).
	Hint string
	// Err is the underlying transport error when Transport is true.
	Err error
}

func (e *APIError) Error() string {
	if e == nil {
		return "unknown API error"
	}
	if e.Transport {
		msg := fmt.Sprintf("HTTP %s %s failed after %d attempt(s): %v", e.Method, e.URL, e.Attempts, e.Err)
		if e.Hint != "" {
			msg += e.Hint
		}
		return msg
	}
	msg := fmt.Sprintf("HTTP %s %s failed with status %d", e.Method, e.URL, e.StatusCode)
	if e.Message != "" {
		msg += ": " + e.Message
	} else if e.Body != "" {
		msg += ". Response: " + redactCredentials(e.Body)
	}
	if e.Hint != "" {
		msg += e.Hint
	}
	return msg
}

// Unwrap exposes the underlying transport error for errors.Is/As.
func (e *APIError) Unwrap() error {
	return e.Err
}

// ErrorFromRetryResult converts a terminal RetryResult into an *APIError. It
// returns nil when the final response is a success status. The response body
// has already been buffered by DoRequestWithRetry and is read here for error
// message extraction only.
func ErrorFromRetryResult(result RetryResult, cfg RetryConfig, method, endpoint string) *APIError {
	if result.Response != nil {
		if isSuccessStatus(result.Response.StatusCode) {
			return nil
		}
		bodyBytes, _ := io.ReadAll(result.Response.Body)
		apiErr := &APIError{
			Method:     method,
			URL:        endpoint,
			StatusCode: result.Response.StatusCode,
			Body:       string(bodyBytes),
			Attempts:   result.Report.Attempts,
			Retried:    result.Report.Retried,
			Exhausted:  result.Report.Exhausted,
		}
		var errorResp ErrorResponse
		if err := json.Unmarshal(bodyBytes, &errorResp); err == nil && errorResp.Message != "" {
			apiErr.Message = redactCredentials(errorResp.Message)
		}
		if result.Report.Retried {
			apiErr.Hint = RetryDiagnosticDetail(result.Report, cfg)
		}
		return apiErr
	}

	return &APIError{
		Method:    method,
		URL:       endpoint,
		Attempts:  result.Report.Attempts,
		Retried:   result.Report.Retried,
		Exhausted: result.Report.Exhausted,
		Transport: true,
		Err:       result.TransportErr,
		Hint:      RetryDiagnosticDetail(result.Report, cfg),
	}
}

// DiagnosticsFromRetryResult converts a terminal RetryResult into Terraform
// diagnostics using the same error formatting as validateResponse.
func DiagnosticsFromRetryResult(result RetryResult, cfg RetryConfig, method, endpoint string) diag.Diagnostics {
	var diags diag.Diagnostics
	if result.Response != nil {
		diags = append(diags, validateResponse(result.Response)...)
		if diags.HasError() && result.Report.Retried {
			diags.AddError("Retry Budget Exhausted", RetryDiagnosticDetail(result.Report, cfg))
		}
		return diags
	}

	detail := fmt.Sprintf("Error sending %s request to %s after %d attempt(s): %v",
		method, endpoint, result.Report.Attempts, result.TransportErr)
	if result.Report.Exhausted {
		detail += RetryDiagnosticDetail(result.Report, cfg)
	}
	diags.AddError("Request Failed", detail)
	return diags
}
