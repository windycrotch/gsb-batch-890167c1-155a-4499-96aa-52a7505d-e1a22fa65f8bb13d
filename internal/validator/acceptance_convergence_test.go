package validator_test

// Acceptance tests for key-rotation convergence, the per-issuer forced-refetch
// budget and the distinguishable throttle result (task: 凭证签发链路的密钥轮换与
// 配置代际收敛). They exercise the real TokenValidator over loopback HTTP.

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/boogy/aws-oidc-warden/internal/cache"
	"github.com/boogy/aws-oidc-warden/internal/config"
	"github.com/boogy/aws-oidc-warden/internal/types"
	"github.com/boogy/aws-oidc-warden/internal/validator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// acceptSwitchServer serves discovery and a switchable JWKS body while counting
// every /jwks hit. outage makes /jwks answer 500.
type acceptSwitchServer struct {
	*httptest.Server
	jwksHits atomic.Int64
	outage   atomic.Bool
	mu       sync.Mutex
	body     []byte
}

func newAcceptSwitchServer(t *testing.T, body []byte) *acceptSwitchServer {
	t.Helper()
	s := &acceptSwitchServer{body: body}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(struct {
				Issuer  string `json:"issuer"`
				JwksURI string `json:"jwks_uri"`
			}{Issuer: s.URL, JwksURI: s.URL + "/jwks"})
		case "/jwks":
			s.jwksHits.Add(1)
			if s.outage.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			s.mu.Lock()
			b := s.body
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *acceptSwitchServer) setBody(b []byte) {
	s.mu.Lock()
	s.body = b
	s.mu.Unlock()
}

func acceptJWKSBody(t *testing.T, kids ...types.JSONWebKey) []byte {
	t.Helper()
	b, err := json.Marshal(&types.JWKS{Keys: kids})
	require.NoError(t, err)
	return b
}

// acceptForgedToken builds a structurally valid JWT whose header carries an
// arbitrary kid; its signature is never checked because the kid lookup misses.
func acceptForgedToken(kid, issuer, audience string) string {
	header, _ := json.Marshal(map[string]any{"alg": "RS256", "kid": kid, "typ": "JWT"})
	now := time.Now().Unix()
	claims, _ := json.Marshal(map[string]any{
		"iss": issuer, "aud": audience, "sub": "forged",
		"iat": now, "exp": now + 3600,
	})
	return base64.RawURLEncoding.EncodeToString(header) + "." +
		base64.RawURLEncoding.EncodeToString(claims) + ".AA"
}

func acceptPercentile(durations []time.Duration, p float64) time.Duration {
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted))*p+0.999999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// TestRefetch_ConcurrentRotationWaveCoalesces proves the core rotation
// guarantee under contention: 64 concurrent requests carrying the SAME new kid
// all pass after exactly one controlled upstream refetch.
func TestRefetch_ConcurrentRotationWaveCoalesces(t *testing.T) {
	oldKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	newKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	srv := newAcceptSwitchServer(t, acceptJWKSBody(t, jwkFromKey("k-old", &oldKey.PublicKey)))
	cfg := githubIssuer(srv.URL, "aud")
	cfg.Cache = &config.Cache{TTL: time.Hour}
	require.NoError(t, cfg.Validate())
	v := staticValidator(cfg, cache.NewMemoryCache())

	oldToken := signToken(t, oldKey, "k-old", srv.URL, "aud")
	_, err = v.Validate(context.Background(), oldToken)
	require.NoError(t, err, "pre-rotation token warms the cache")

	srv.setBody(acceptJWKSBody(t, jwkFromKey("k-new", &newKey.PublicKey)))
	newToken := signToken(t, newKey, "k-new", srv.URL, "aud")

	const n = 64
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, n)
	wg.Add(n)
	for i := range n {
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = v.Validate(context.Background(), newToken)
		}(i)
	}
	hitsBefore := srv.jwksHits.Load()
	close(start)
	wg.Wait()
	hitsAfter := srv.jwksHits.Load()

	for i, err := range errs {
		require.NoError(t, err, "concurrent new-kid request %d must pass via the one coalesced refetch", i)
	}
	assert.EqualValues(t, 1, hitsAfter-hitsBefore,
		"the whole wave must trigger exactly one forced JWKS fetch, got %d", hitsAfter-hitsBefore)
}

// TestScale_RotationWave200MeetsLatencyAndFetchBudget is the A5 scale probe:
// 200 concurrent mixed-wave validations of a rotated-in kid must clear
// P95<=50ms / P99<=150ms and force at most one JWKS refetch for the issuer.
func TestScale_RotationWave200MeetsLatencyAndFetchBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("scale budget test")
	}
	oldKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	newKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	srv := newAcceptSwitchServer(t, acceptJWKSBody(t, jwkFromKey("k-old", &oldKey.PublicKey)))
	cfg := githubIssuer(srv.URL, "aud")
	cfg.Cache = &config.Cache{TTL: time.Hour}
	require.NoError(t, cfg.Validate())
	v := staticValidator(cfg, cache.NewMemoryCache())

	_, err = v.Validate(context.Background(), signToken(t, oldKey, "k-old", srv.URL, "aud"))
	require.NoError(t, err)

	srv.setBody(acceptJWKSBody(t, jwkFromKey("k-new", &newKey.PublicKey)))
	newToken := signToken(t, newKey, "k-new", srv.URL, "aud")

	const n = 200
	var wg sync.WaitGroup
	start := make(chan struct{})
	latencies := make([]time.Duration, n)
	errs := make([]error, n)
	wg.Add(n)
	for i := range n {
		go func(i int) {
			defer wg.Done()
			<-start
			begin := time.Now()
			_, errs[i] = v.Validate(context.Background(), newToken)
			latencies[i] = time.Since(begin)
		}(i)
	}
	hitsBefore := srv.jwksHits.Load()
	waveBegin := time.Now()
	close(start)
	wg.Wait()
	waveElapsed := time.Since(waveBegin)
	hitsAfter := srv.jwksHits.Load()

	var failed int
	for i, err := range errs {
		if err != nil {
			failed++
			t.Errorf("wave request %d failed: %v", i, err)
		}
	}
	require.Zero(t, failed, "all 200 legitimate rotated-kid requests must succeed")

	p95 := acceptPercentile(latencies, 0.95)
	p99 := acceptPercentile(latencies, 0.99)
	t.Logf("200-wave elapsed=%s P50=%s P95=%s P99=%s forcedJWKSHits=%d",
		waveElapsed, acceptPercentile(latencies, 0.50), p95, p99, hitsAfter-hitsBefore)
	assert.LessOrEqual(t, p95, 50*time.Millisecond, "P95 valid-token latency budget")
	assert.LessOrEqual(t, p99, 150*time.Millisecond, "P99 valid-token latency budget")
	assert.EqualValues(t, 1, hitsAfter-hitsBefore, "one issuer must force at most one refetch per rotation wave")
}

// TestScale_ForgedKidFloodIsDistinguishableAndBounded drives a sustained flood
// of distinct forged kids at 200 concurrency: the upstream sees <= ~1 forced
// refetch per second, and throttled requests return ErrJWKSRefetchRateLimited
// rather than a signature/key error.
func TestScale_ForgedKidFloodIsDistinguishableAndBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("scale flood test")
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	srv := newAcceptSwitchServer(t, acceptJWKSBody(t, jwkFromKey("k1", &key.PublicKey)))
	cfg := githubIssuer(srv.URL, "aud")
	require.NoError(t, cfg.Validate())
	v := staticValidator(cfg, cache.NewMemoryCache())

	_, err = v.Validate(context.Background(), signToken(t, key, "k1", srv.URL, "aud"))
	require.NoError(t, err)

	runtime.GC()
	debug.FreeOSMemory()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	const workers = 200
	const window = 2500 * time.Millisecond
	deadline := time.Now().Add(window)
	var kidSeq atomic.Int64
	var limited, genuineKeyMissing, succeeded, other atomic.Int64
	var firstOther atomic.Pointer[string]
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				kid := fmt.Sprintf("forged-%d", kidSeq.Add(1))
				_, verr := v.Validate(context.Background(), acceptForgedToken(kid, srv.URL, "aud"))
				switch {
				case verr == nil:
					succeeded.Add(1)
				case errors.Is(verr, validator.ErrJWKSRefetchRateLimited):
					limited.Add(1)
				case errors.Is(verr, validator.ErrKeyNotFound):
					genuineKeyMissing.Add(1)
				default:
					other.Add(1)
					if firstOther.CompareAndSwap(nil, ptrString(verr.Error())) {
						// captured for the diagnostic assertion below
					}
				}
			}
		}()
	}
	hitsBefore := srv.jwksHits.Load()
	wg.Wait()
	hitsAfter := srv.jwksHits.Load()
	elapsed := time.Since(deadline.Add(-window))

	runtime.GC()
	debug.FreeOSMemory()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	forcedHits := hitsAfter - hitsBefore
	t.Logf("flood elapsed=%s forcedJWKSHits=%d limited=%d genuineKeyMissing=%d success=%d other=%d heapBefore=%dMB heapAfter=%dMB",
		elapsed, forcedHits, limited.Load(), genuineKeyMissing.Load(), succeeded.Load(), other.Load(),
		memBefore.HeapAlloc>>20, memAfter.HeapAlloc>>20)

	assert.Zero(t, succeeded.Load(), "forged kids must never validate")
	assert.Zero(t, other.Load(), "unexpected error class: %v", firstOther.Load())
	assert.Greater(t, limited.Load(), int64(100), "most flood requests must receive the distinguishable throttle result")
	// The gate grants at most one forced refetch per second per issuer; allow
	// boundary slack for the window edges and scheduler delays.
	assert.LessOrEqual(t, forcedHits, int64(elapsed.Seconds())+2,
		"forced JWKS refetches must stay at <=1/s per issuer (got %d over %s)", forcedHits, elapsed)
	// Every throttle result must be the dedicated sentinel and never the raw
	// key-not-found/signature chain the handler maps to 401.
	assert.False(t, errors.Is(validator.ErrJWKSRefetchRateLimited, validator.ErrKeyNotFound))
	assert.Less(t, memAfter.HeapAlloc-memBefore.HeapAlloc, uint64(64<<20),
		"live heap growth under the flood must stay under the 64MB budget")
}

func ptrString(s string) *string { return &s }

// TestJWKS_RecoveryConvergesWithinFiveSeconds pins the recovery contract with
// the injected clock (no wall-clock sleep): a failed fetch memoizes for the
// 5s window without spending the kid slot; once the window passes and the
// endpoint is restored, the rotated legal token succeeds and no failure state
// remains.
func TestJWKS_RecoveryConvergesWithinFiveSeconds(t *testing.T) {
	oldKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	newKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	srv := newAcceptSwitchServer(t, acceptJWKSBody(t, jwkFromKey("k-old", &oldKey.PublicKey)))
	cfg := githubIssuer(srv.URL, "aud")
	cfg.Cache = &config.Cache{TTL: time.Hour}
	require.NoError(t, cfg.Validate())
	v, advance := clockedValidator(cfg, cache.NewMemoryCache())

	_, err = v.Validate(context.Background(), signToken(t, oldKey, "k-old", srv.URL, "aud"))
	require.NoError(t, err)

	// Upstream outage AND rotation land together: the first new-kid refetch
	// reaches a 500 and records the failure memo.
	srv.outage.Store(true)
	srv.setBody(acceptJWKSBody(t, jwkFromKey("k-new", &newKey.PublicKey)))
	rotated := signToken(t, newKey, "k-new", srv.URL, "aud")
	_, err = v.Validate(context.Background(), rotated)
	require.ErrorIs(t, err, validator.ErrJWKSUnavailable)

	// Within the 5s memo the retries are suppressed (and do not spend slots).
	advance(4 * time.Second)
	_, err = v.Validate(context.Background(), rotated)
	require.Error(t, err)
	assert.ErrorContains(t, err, "skipped after recent failure")

	// Recovery arrives; after the memo window elapses the same token succeeds.
	srv.outage.Store(false)
	advance(2 * time.Second) // total 6s > jwksFailureMemoTTL
	claims, err := v.Validate(context.Background(), rotated)
	require.NoError(t, err, "legal rotated token must recover after the outage window")
	assert.Equal(t, "owner/repo", claims.Subject)

	// The success cleared every failure state: a repeat validates from cache.
	again, err := v.Validate(context.Background(), rotated)
	require.NoError(t, err)
	assert.Equal(t, claims.Subject, again.Subject)
}
