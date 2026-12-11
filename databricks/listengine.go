package databricks

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/databricks/databricks-sdk-go/apierr"
)

// Stable listing layer.
//
// The three workspace listing tables (jobs, compute clusters and SQL
// warehouses) used to drive their own pagination loops directly against the
// generated SDK. That produced three classes of instability:
//
//   - the per-request page size was derived from the query LIMIT and reused
//     for every page, while the early-stop check happened inside the item
//     loop; the number of streamed rows therefore moved with LIMIT and the
//     page boundary;
//   - a missing/empty next-page token with HasMore set could restart the
//     first page, duplicating resources;
//   - a 429 from the upstream was either retried by the SDK's long
//     polling back-off (up to its 300s retry timeout) or failed the whole
//     query through the plugin retry predicate;
//   - cancellation / LIMIT satisfaction was only observed after a full page
//     had been fetched.
//
// Enumerate is the single, generic implementation of the safe contract:
//
//   - a non-positive LIMIT is a hard boundary: no upstream request is made;
//   - exactly LIMIT distinct resources are emitted when the upstream has
//     enough data (otherwise every distinct resource is emitted);
//   - resources are de-duplicated by stable ID, so overlapping pages can
//     never produce duplicate rows and a missing cursor can never restart a
//     page;
//   - rate-limit responses are retried a bounded number of times with
//     context-aware back-off and then surface as the recognizable
//     ErrRateLimitExhausted (never as an empty result);
//   - every await point observes ctx, and the page fetcher is expected to
//     bind the request to ctx so in-flight HTTP calls and connections are
//     released promptly on cancellation or LIMIT satisfaction.

// ErrRateLimitExhausted is the sentinel wrapped by *RateLimitError when the
// upstream keeps signalling rate limiting past the bounded retry budget.
// Callers can use errors.Is(err, ErrRateLimitExhausted) to distinguish this
// hard, explainable failure from a successful (possibly short) listing.
var ErrRateLimitExhausted = errors.New("databricks: upstream rate limit persisted beyond the retry budget")

const (
	// DefaultPageSize is the Databricks jobs API maximum page size. The
	// clusters and warehouses list endpoints return a single page, but using
	// the same hint keeps the engine behaviour uniform.
	DefaultPageSize = 100

	// DefaultMaxAttempts is the total number of attempts for one page
	// (initial attempt plus up to three retries).
	DefaultMaxAttempts = 4

	// DefaultBaseBackoff is the delay before the first rate-limit retry; it
	// doubles per subsequent retry and is capped by DefaultMaxBackoff.
	DefaultBaseBackoff = 50 * time.Millisecond

	// DefaultMaxBackoff caps a single rate-limit retry wait.
	DefaultMaxBackoff = 2 * time.Second
)

// RateLimitError describes a rate-limit failure that survived the bounded
// retry budget. It wraps both ErrRateLimitExhausted and the underlying
// upstream error so callers can classify with errors.Is/errors.As.
type RateLimitError struct {
	// Scope identifies the operation that was rate limited, e.g. "jobs.list"
	// or "jobs.permissions".
	Scope string
	// Attempts is the total number of attempts made.
	Attempts int
	// StatusCode is the observed HTTP status (typically 429).
	StatusCode int
	// RetryAfter is the upstream Retry-After hint, when parseable.
	RetryAfter time.Duration
	// Cause is the last classifier-recognised upstream error.
	Cause error
}

func (e *RateLimitError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "databricks: rate limit exhausted for %s after %d attempts (status=%d",
		e.Scope, e.Attempts, e.StatusCode)
	if e.RetryAfter > 0 {
		fmt.Fprintf(&b, ", retry_after=%s", e.RetryAfter)
	}
	b.WriteString(")")
	if e.Cause != nil {
		fmt.Fprintf(&b, ": %s", e.Cause.Error())
	}
	return b.String()
}

// Unwrap exposes both the sentinel and the causal upstream error.
func (e *RateLimitError) Unwrap() []error {
	return []error{ErrRateLimitExhausted, e.Cause}
}

// IsRateLimitExhausted reports whether err is a bounded-retry rate-limit
// exhaustion failure.
func IsRateLimitExhausted(err error) bool {
	return errors.Is(err, ErrRateLimitExhausted)
}

// UpstreamError is the transport-level error returned by UpstreamClient for
// non-2xx responses. It carries the status and the parsed Retry-After hint.
type UpstreamError struct {
	Method     string
	Path       string
	StatusCode int
	RetryAfter time.Duration
	Body       string
}

func (e *UpstreamError) Error() string {
	body := strings.TrimSpace(e.Body)
	if len(body) > 512 {
		body = body[:512] + "..."
	}
	if body != "" {
		return fmt.Sprintf("databricks upstream %s %s: HTTP %d: %s", e.Method, e.Path, e.StatusCode, body)
	}
	return fmt.Sprintf("databricks upstream %s %s: HTTP %d", e.Method, e.Path, e.StatusCode)
}

// RateLimitClassifier decides whether an error is a rate-limit response and
// extracts an optional Retry-After delay.
type RateLimitClassifier func(err error) (rateLimited bool, retryAfter time.Duration)

// DefaultRateLimitClassifier understands the adapter's *UpstreamError and the
// Databricks SDK's *apierr.APIError (including the plugin's historical
// string-based 429 / TOO_MANY_REQUESTS conventions).
func DefaultRateLimitClassifier(err error) (bool, time.Duration) {
	if err == nil {
		return false, 0
	}
	var upstreamErr *UpstreamError
	if errors.As(err, &upstreamErr) && upstreamErr.StatusCode == 429 {
		return true, upstreamErr.RetryAfter
	}
	var apiErr *apierr.APIError
	if errors.As(err, &apiErr) {
		if apiErr.StatusCode == 429 ||
			strings.EqualFold(apiErr.ErrorCode, "TOO_MANY_REQUESTS") ||
			strings.Contains(apiErr.ErrorCode, "RATE_LIMIT") ||
			strings.Contains(strconv.Itoa(apiErr.StatusCode), "429") {
			return true, 0
		}
	}
	// Defensive fallback for errors that only expose the status text.
	msg := err.Error()
	if strings.Contains(msg, "429") || strings.Contains(strings.ToLower(msg), "too many requests") {
		return true, 0
	}
	return false, 0
}

// PageRequest is passed to a PageFetcher for one upstream page.
type PageRequest struct {
	// Cursor is the opaque pagination token; "" requests the first page.
	Cursor string
	// Limit is the page size the adapter should request. It is already
	// capped so the final page never asks for more rows than remain to
	// satisfy the query LIMIT.
	Limit int
}

// Page is one decoded upstream page.
type Page[T any] struct {
	Items      []T
	NextCursor string
	// HasMore is only honoured when NextCursor is non-empty, so a malformed
	// "has_more=true" without a token can never restart pagination.
	HasMore bool
}

// PageFetcher fetches a single page. Implementations MUST bind the HTTP
// request (or equivalent upstream call) to ctx so cancellation aborts the
// request and releases the connection.
type PageFetcher[T any] func(ctx context.Context, req PageRequest) (Page[T], error)

// Sleeper waits for backoff d or until ctx is cancelled.
type Sleeper func(ctx context.Context, d time.Duration) error

func defaultSleeper(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// EnumerateConfig tunes the stable listing engine. Zero values are replaced
// with the production defaults by withDefaults.
type EnumerateConfig struct {
	// Limit is the maximum number of distinct resources to emit. A nil
	// pointer means no limit. A non-nil value <= 0 triggers the boundary
	// rule: Enumerate returns immediately without any upstream request.
	Limit *int64

	// PageSize is the preferred number of items per page (default 100).
	PageSize int

	// MaxAttempts per page including the initial attempt (default 4).
	MaxAttempts int

	// BaseBackoff is the first retry delay; it doubles per attempt and is
	// capped at MaxBackoff.
	BaseBackoff time.Duration
	MaxBackoff  time.Duration

	// Sleeper defaults to a context-aware timer. Tests inject a fast or
	// recording sleeper.
	Sleeper Sleeper

	// ClassifyRateLimit defaults to DefaultRateLimitClassifier.
	ClassifyRateLimit RateLimitClassifier

	// Scope is used in the recognizable RateLimitError.
	Scope string
}

func (c EnumerateConfig) withDefaults() EnumerateConfig {
	if c.PageSize <= 0 {
		c.PageSize = DefaultPageSize
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = DefaultMaxAttempts
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = DefaultBaseBackoff
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = DefaultMaxBackoff
	}
	if c.Sleeper == nil {
		c.Sleeper = defaultSleeper
	}
	if c.ClassifyRateLimit == nil {
		c.ClassifyRateLimit = DefaultRateLimitClassifier
	}
	if c.Scope == "" {
		c.Scope = "listing"
	}
	return c
}

// DefaultEnumerateConfig returns the production policy for a table listing.
func DefaultEnumerateConfig(limit *int64, pageSize int) EnumerateConfig {
	cfg := EnumerateConfig{Limit: limit, PageSize: pageSize}
	return cfg.withDefaults()
}

// EnumerationStats reports what one Enumerate run did; useful for logs and
// for the acceptance counters.
type EnumerationStats struct {
	// Pages is the number of pages successfully processed.
	Pages int
	// Attempts is the total number of page fetch attempts, including
	// rate-limit retries.
	Attempts int
	// RateLimitRetries is the number of retries performed after 429s.
	RateLimitRetries int
	// Duplicates is the number of items skipped because their stable ID was
	// already emitted from an earlier page.
	Duplicates int
	// Emitted is the number of distinct items handed to emit.
	Emitted int
}

// Enumerate walks a cursor-paginated upstream through fetch, deduplicates
// items by idOf, enforces Limit exactly, applies bounded rate-limit retries
// and stops as soon as the limit is satisfied or ctx is cancelled.
//
// The emit callback is invoked for each distinct item that should be streamed
// to the caller. A non-nil error from emit aborts the enumeration.
func Enumerate[T any](
	ctx context.Context,
	cfg EnumerateConfig,
	fetch PageFetcher[T],
	idOf func(T) string,
	emit func(T) error,
) (EnumerationStats, error) {
	stats := EnumerationStats{}
	if fetch == nil {
		return stats, errors.New("enumerate: nil page fetcher")
	}
	if idOf == nil {
		return stats, errors.New("enumerate: nil id function")
	}
	if emit == nil {
		return stats, errors.New("enumerate: nil emit callback")
	}

	// Boundary contract: LIMIT 0 / negative means "return zero rows" and must
	// not touch the upstream at all.
	if cfg.Limit != nil && *cfg.Limit <= 0 {
		return stats, nil
	}

	cfg = cfg.withDefaults()
	seen := make(map[string]struct{})
	var emitted int64
	cursor := ""

	for {
		// Cancellation is observed before every upstream page request.
		if err := ctx.Err(); err != nil {
			return stats, err
		}

		pageSize := cfg.PageSize
		if cfg.Limit != nil {
			remaining := *cfg.Limit - emitted
			if remaining <= 0 {
				return stats, nil
			}
			if int64(pageSize) > remaining {
				pageSize = int(remaining)
			}
		}

		page, attempts, retries, err := fetchPageWithRetry(ctx, cfg, PageRequest{
			Cursor: cursor,
			Limit:  pageSize,
		}, fetch)
		stats.Attempts += attempts
		stats.RateLimitRetries += retries
		if err != nil {
			return stats, err
		}
		stats.Pages++
		for _, item := range page.Items {
			if err := ctx.Err(); err != nil {
				return stats, err
			}

			if id := idOf(item); id != "" {
				if _, ok := seen[id]; ok {
					stats.Duplicates++
					continue
				}
				seen[id] = struct{}{}
			}

			if cfg.Limit != nil && emitted >= *cfg.Limit {
				return stats, nil
			}

			if err := emit(item); err != nil {
				return stats, err
			}
			emitted++
			stats.Emitted = int(emitted)

			// LIMIT satisfied inside this page: do not request the next page.
			if cfg.Limit != nil && emitted >= *cfg.Limit {
				return stats, nil
			}
		}

		// Data exhausted (or the upstream omitted a usable cursor). Never
		// restart from the first page on a missing token.
		if !page.HasMore || page.NextCursor == "" {
			return stats, nil
		}
		cursor = page.NextCursor
	}
}

// fetchPageWithRetry performs one logical page fetch with the bounded
// rate-limit policy. It returns the number of fetch attempts made and the
// number of retry fetch attempts (attempts after the first) made.
func fetchPageWithRetry[T any](
	ctx context.Context,
	cfg EnumerateConfig,
	req PageRequest,
	fetch PageFetcher[T],
) (Page[T], int, int, error) {
	return withRateLimitRetry(ctx, cfg.Scope, cfg.MaxAttempts, cfg.BaseBackoff, cfg.MaxBackoff, cfg.Sleeper, cfg.ClassifyRateLimit,
		func(ctx context.Context) (Page[T], error) { return fetch(ctx, req) })
}

// withRateLimitRetry is the shared bounded rate-limit loop used by page
// enumeration and by single-call permission requests. call performs one
// upstream attempt; it must bind its request to ctx.
func withRateLimitRetry[T any](
	ctx context.Context,
	scope string,
	maxAttempts int,
	baseBackoff, maxBackoff time.Duration,
	sleeper Sleeper,
	classify RateLimitClassifier,
	call func(context.Context) (T, error),
) (T, int, int, error) {
	var zero T
	var lastErr error
	var lastRetryAfter time.Duration
	statusCode := 0
	attemptsMade := 0
	retriesMade := 0

	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}
	if sleeper == nil {
		sleeper = defaultSleeper
	}
	if classify == nil {
		classify = DefaultRateLimitClassifier
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, attemptsMade, retriesMade, err
		}

		result, err := call(ctx)
		attemptsMade++
		if attempt > 1 {
			retriesMade++
		}
		if err == nil {
			return result, attemptsMade, retriesMade, nil
		}
		lastErr = err

		rateLimited, retryAfter := classify(err)
		if !rateLimited {
			return zero, attemptsMade, retriesMade, err
		}
		lastRetryAfter = retryAfter
		var upstreamErr *UpstreamError
		if errors.As(err, &upstreamErr) {
			statusCode = upstreamErr.StatusCode
		} else {
			var apiErr *apierr.APIError
			if errors.As(err, &apiErr) {
				statusCode = apiErr.StatusCode
			} else {
				statusCode = 429
			}
		}

		// Budget exhausted: fail loudly and recognizably.
		if attempt == maxAttempts {
			return zero, attemptsMade, retriesMade, &RateLimitError{
				Scope:      scope,
				Attempts:   attemptsMade,
				StatusCode: statusCode,
				RetryAfter: retryAfter,
				Cause:      err,
			}
		}
		if ctx.Err() != nil {
			return zero, attemptsMade, retriesMade, ctx.Err()
		}

		delay := backoffDelay(baseBackoff, maxBackoff, attempt, retryAfter)
		if sleepErr := sleeper(ctx, delay); sleepErr != nil {
			return zero, attemptsMade, retriesMade, sleepErr
		}
	}

	// Unreachable in practice; keeps the compiler happy.
	return zero, attemptsMade, retriesMade,
		&RateLimitError{Scope: scope, Attempts: attemptsMade, StatusCode: statusCode, RetryAfter: lastRetryAfter, Cause: lastErr}
}

// backoffDelay computes the exponential delay for the given failed attempt
// (1-based), honouring and clamping an upstream Retry-After hint.
func backoffDelay(base, max time.Duration, attempt int, retryAfter time.Duration) time.Duration {
	delay := base
	for i := 1; i < attempt; i++ {
		delay *= 2
		if delay >= max {
			delay = max
			break
		}
	}
	if retryAfter > delay {
		delay = retryAfter
	}
	if delay > max {
		delay = max
	}
	if delay < 0 {
		return 0
	}
	return delay
}
