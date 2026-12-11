package nebula

import (
	"fmt"
	"net/http"
	"time"
)

// AuthMode selects how the API key is sent.
type AuthMode string

const (
	// AuthModeAPIKey sends X-API-Key: <key> (default).
	AuthModeAPIKey AuthMode = "api_key"
	// AuthModeBearer sends Authorization: Bearer <key>. Never combined with
	// X-API-Key unless the caller explicitly configures both.
	AuthModeBearer AuthMode = "bearer"
)

// LocaleMode selects whether a configured locale is sent as the
// X-Nebula-Locale header (default) or the `locale` query parameter.
type LocaleMode string

const (
	// LocaleModeHeader sends X-Nebula-Locale.
	LocaleModeHeader LocaleMode = "header"
	// LocaleModeQuery sends ?locale=.
	LocaleModeQuery LocaleMode = "query"
)

// RetryPolicy configures automatic retries of idempotent GET requests.
// Retries happen only on transient transport errors, HTTP 429, and HTTP 503
// (and other 5xx marked transient by the server contract). POST requests and
// deterministic 4xx failures are never retried automatically.
//
// A call has a hard retry budget: MaxAttempts caps the number of tries and
// MaxElapsed caps the total time spent waiting between them. Both are enforced
// together with the call's overall timeout, so a server hint such as
// Retry-After cannot stretch one call beyond either limit. A wait is clamped to
// whatever budget and deadline remain, and once either is exhausted the call
// stops and returns its last failure.
type RetryPolicy struct {
	// MaxAttempts is the total number of tries including the first. 1 disables
	// retries; values < 1 are normalized to 1.
	MaxAttempts int
	// BaseDelay is the first backoff delay; each attempt doubles it up to
	// MaxDelay, with +/-25% jitter.
	BaseDelay time.Duration
	// MaxDelay caps the computed backoff including jitter, but not server hints.
	// Server hints are bounded by MaxElapsed and the overall deadline instead.
	MaxDelay time.Duration
	// MaxElapsed is the total time one call may spend waiting between attempts.
	// It bounds Retry-After and RateLimit-Reset hints: a longer hint is clamped
	// to the remaining budget and deadline. Zero (or negative) keeps the
	// default of 500 ms.
	MaxElapsed time.Duration
}

// defaultRetryBudget is the total backoff time allowed per call when
// RetryPolicy.MaxElapsed is unset. It keeps a failing call well inside the
// acceptance latency envelope while still allowing one exponential retry.
const defaultRetryBudget = 500 * time.Millisecond

func (p RetryPolicy) normalized() RetryPolicy {
	if p.MaxAttempts < 1 {
		p.MaxAttempts = 1
	}
	if p.BaseDelay <= 0 {
		p.BaseDelay = 250 * time.Millisecond
	}
	if p.MaxDelay <= 0 {
		p.MaxDelay = 5 * time.Second
	}
	if p.MaxElapsed <= 0 {
		p.MaxElapsed = defaultRetryBudget
	}
	return p
}

// Option configures a Client at New() time.
type Option func(*config) error

type config struct {
	baseURL    string
	httpClient *http.Client
	timeout    time.Duration
	retry      RetryPolicy
	authMode   AuthMode
	locale     Locale
	localeMode LocaleMode
	userAgent  string
	x402Mode   bool
	logger     Logger
}

func defaultConfig() *config {
	return &config{
		baseURL:    BaseURL,
		timeout:    30 * time.Second,
		retry:      RetryPolicy{MaxAttempts: 3, BaseDelay: 250 * time.Millisecond, MaxDelay: 5 * time.Second},
		authMode:   AuthModeAPIKey,
		localeMode: LocaleModeHeader,
		userAgent:  "nebula-go/" + Version,
	}
}

// WithBaseURL overrides the account API base URL (testing / gateways).
// The URL must be absolute; it is joined with endpoint paths safely.
func WithBaseURL(u string) Option {
	return func(c *config) error {
		if u == "" {
			return fmt.Errorf("nebula: WithBaseURL: empty URL")
		}
		c.baseURL = u
		return nil
	}
}

// WithHTTPClient supplies the *http.Client used for requests. Pass an
// x402-wrapped client (see the x402 adapter package) or a custom-instrumented
// client here; nil keeps a default client.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *config) error {
		if hc != nil {
			c.httpClient = hc
		}
		return nil
	}
}

// WithTimeout sets the overall request timeout. The deadline covers all retry
// attempts and response-body reading of one call, including streams. Zero keeps
// the 30-second default; negative durations are rejected.
func WithTimeout(d time.Duration) Option {
	return func(c *config) error {
		if d < 0 {
			return fmt.Errorf("nebula: WithTimeout: negative duration")
		}
		if d > 0 {
			c.timeout = d
		}
		return nil
	}
}

// WithRetry configures automatic retries of idempotent GET requests.
// maxAttempts is the total tries including the first (1 = no retries);
// base is the initial backoff, max the cap. The delay honors the server's
// Retry-After and RateLimit-Reset hints only while they fit the call's retry
// budget and overall deadline; use WithRetryPolicy to set that budget.
func WithRetry(maxAttempts int, base, max time.Duration) Option {
	return func(c *config) error {
		if maxAttempts < 1 {
			return fmt.Errorf("nebula: WithRetry: maxAttempts must be >= 1")
		}
		if base < 0 || max < 0 {
			return fmt.Errorf("nebula: WithRetry: negative delay")
		}
		c.retry = RetryPolicy{MaxAttempts: maxAttempts, BaseDelay: base, MaxDelay: max}
		return nil
	}
}

// WithRetryPolicy installs a fully specified retry policy. Unset zero values
// fall back to the documented defaults; negative durations are rejected.
func WithRetryPolicy(p RetryPolicy) Option {
	return func(c *config) error {
		if p.BaseDelay < 0 || p.MaxDelay < 0 || p.MaxElapsed < 0 {
			return fmt.Errorf("nebula: WithRetryPolicy: negative duration")
		}
		c.retry = p.normalized()
		return nil
	}
}

// WithAuthMode switches between X-API-Key (default) and
// Authorization: Bearer <key>. The two are never sent together.
func WithAuthMode(m AuthMode) Option {
	return func(c *config) error {
		switch m {
		case AuthModeAPIKey, AuthModeBearer:
			c.authMode = m
			return nil
		}
		return fmt.Errorf("nebula: WithAuthMode: unknown mode %q", m)
	}
}

// WithLocale sets the global generated-text locale (X-Nebula-Locale by
// default; see WithLocaleMode for the ?locale= variant).
func WithLocale(l Locale) Option {
	return func(c *config) error {
		c.locale = l
		return nil
	}
}

// WithLocaleMode selects header or query transport for the locale.
func WithLocaleMode(m LocaleMode) Option {
	return func(c *config) error {
		switch m {
		case LocaleModeHeader, LocaleModeQuery:
			c.localeMode = m
			return nil
		}
		return fmt.Errorf("nebula: WithLocaleMode: unknown mode %q", m)
	}
}

// WithUserAgent overrides the User-Agent header. The SDK still defaults to
// nebula-go/<version> when unset.
func WithUserAgent(ua string) Option {
	return func(c *config) error {
		if ua != "" {
			c.userAgent = ua
		}
		return nil
	}
}

// WithLogger installs a debug logger. Transport logs redact API keys, bearer
// tokens and payment headers.
func WithLogger(l Logger) Option {
	return func(c *config) error {
		c.logger = l
		return nil
	}
}

// Logger is the minimal debug sink. nil disables logging.
type Logger interface {
	Printf(format string, args ...any)
}

// LoggerFunc adapts a function to Logger.
type LoggerFunc func(format string, args ...any)

// Printf implements Logger.
func (f LoggerFunc) Printf(format string, args ...any) { f(format, args...) }
