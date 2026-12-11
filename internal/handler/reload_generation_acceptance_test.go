package handler_test

// Acceptance tests for config-generation convergence and the distinguishable
// JWKS refetch throttle result at the processor seam (task acceptance A3/A4
// and the rate-limit edge). The real TokenValidator + SelfExtractor run here,
// so the per-request pinned config is the one that routes, checks audience and
// required claims.

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/boogy/aws-oidc-warden/internal/cache"
	"github.com/boogy/aws-oidc-warden/internal/config"
	"github.com/boogy/aws-oidc-warden/internal/handler"
	"github.com/boogy/aws-oidc-warden/internal/types"
	"github.com/boogy/aws-oidc-warden/internal/validator"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	reloadRoleA = "arn:aws:iam::123456789012:role/RoleA"
	reloadRoleB = "arn:aws:iam::123456789012:role/RoleB"
)

func reloadJSONString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// reloadOverlay builds a remote config overlay pinning one issuer generation:
// audience set, required claims and the subject->role mapping all move together.
func reloadOverlay(t *testing.T, issuer, aud string, required []string, role string) []byte {
	t.Helper()
	req, err := json.Marshal(required)
	require.NoError(t, err)
	return []byte(`{
  "issuers":[{"issuer":` + reloadJSONString(issuer) + `,"provider":"github","audiences":[` + reloadJSONString(aud) + `],"required_claims":` + string(req) + `}],
  "role_mappings":[{"subject":"owner/repo","issuer":` + reloadJSONString(issuer) + `,"roles":[` + reloadJSONString(role) + `]}]
}`)
}

func reloadBaseCfg(issuer, aud string, required []string) *config.Config {
	return &config.Config{
		Issuers: []config.IssuerConfig{{
			Issuer: issuer, Provider: "github", Audiences: []string{aud}, RequiredClaims: required,
		}},
		RoleSessionName:      "test",
		Cache:                &config.Cache{TTL: time.Hour},
		AllowInsecureIssuers: true,
	}
}

func reloadRSAKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return key
}

func reloadJWKSServer(t *testing.T, key *rsa.PrivateKey) *httptest.Server {
	t.Helper()
	return driftOIDCServer(t, &types.JWKS{Keys: []types.JSONWebKey{driftJWK("k1", &key.PublicKey)}})
}

// reloadSignWithClaims signs the standard owner/repo token and merges extra
// claims (e.g. a newly required run_id).
func reloadSignWithClaims(t *testing.T, key *rsa.PrivateKey, kid, issuer, audience string, extra map[string]any) string {
	t.Helper()
	claims := jwt.MapClaims{
		"iss": issuer, "sub": "owner/repo", "aud": jwt.ClaimStrings{audience},
		"exp":        jwt.NewNumericDate(time.Now().Add(10 * time.Minute)),
		"iat":        jwt.NewNumericDate(time.Now()),
		"repository": "owner/repo", "ref": "refs/heads/main",
	}
	for k, v := range extra {
		claims[k] = v
	}
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = kid
	signed, err := token.SignedString(key)
	require.NoError(t, err)
	return signed
}

// reloadHarness wires the real validator/extractor behind a processor with a
// reloadable provider whose overlay bytes come from payload.
type reloadHarness struct {
	proc     *handler.RequestProcessor
	provider *config.Provider
	consumer *driftConsumer
	payload  *atomic.Pointer[[]byte]
}

func newReloadHarness(t *testing.T, cfg *config.Config) *reloadHarness {
	t.Helper()
	payload := &atomic.Pointer[[]byte]{}
	h := &reloadHarness{consumer: &driftConsumer{}, payload: payload}
	h.provider = config.NewProvider(cfg, 0, "json", func(context.Context) ([]byte, error) {
		data := payload.Load()
		if data == nil {
			return nil, errors.New("reload harness payload not set")
		}
		return *data, nil
	})
	v := validator.NewTokenValidator(h.provider, cache.NewMemoryCache())
	h.proc = handler.NewRequestProcessor(h.provider, h.consumer, validator.NewSelfExtractor(v), &fakeAuditSink{}, "test")
	return h
}

func (h *reloadHarness) setPayload(b []byte) { h.payload.Store(&b) }

func (h *reloadHarness) refresh(t *testing.T) error {
	t.Helper()
	return h.provider.Refresh(context.Background())
}

func (h *reloadHarness) request(t *testing.T, token, role string) error {
	t.Helper()
	_, err := h.proc.ProcessRequest(context.Background(),
		&handler.RequestData{Role: role},
		validator.ExtractionInput{Token: token}, "req-reload-accept", noopLogger())
	return err
}

// reloadForgedToken is a structurally valid JWT with an arbitrary kid and a
// dummy signature; the kid lookup fails before any signature verification.
func reloadForgedToken(kid, issuer string) string {
	header, _ := json.Marshal(map[string]any{"alg": "RS256", "kid": kid, "typ": "JWT"})
	now := time.Now().Unix()
	claims, _ := json.Marshal(map[string]any{"iss": issuer, "aud": "aud-a", "sub": "forged", "iat": now, "exp": now + 3600})
	return base64.RawURLEncoding.EncodeToString(header) + "." +
		base64.RawURLEncoding.EncodeToString(claims) + ".AA"
}

// TestReload_FailedRefreshKeepsLastGoodGeneration proves A4: a rejected reload
// leaves the previous generation (routing, audience set, required claims and
// mapping) fully serving, and a later valid reload moves every dimension of one
// request to the new generation together.
func TestReload_FailedRefreshKeepsLastGoodGeneration(t *testing.T) {
	silenceDefaultLogger(t)
	key := reloadRSAKey(t)
	srv := reloadJWKSServer(t, key)

	h := newReloadHarness(t, reloadBaseCfg(srv.URL, "aud-a", []string{"repository"}))
	genA := reloadOverlay(t, srv.URL, "aud-a", []string{"repository"}, reloadRoleA)
	h.setPayload(genA)
	require.NoError(t, h.refresh(t))
	goodGen := h.provider.Get()

	tokA := driftSignToken(t, key, "k1", srv.URL, "aud-a")
	tokB := driftSignToken(t, key, "k1", srv.URL, "aud-b")
	tokBRequired := reloadSignWithClaims(t, key, "k1", srv.URL, "aud-b", map[string]any{"run_id": "123"})

	// Generation A serves the aud-a token and grants RoleA.
	require.NoError(t, h.request(t, tokA, reloadRoleA))
	h.consumer.mu.Lock()
	require.Equal(t, []driftCall{{role: reloadRoleA}}, h.consumer.calls)
	h.consumer.mu.Unlock()

	// A broken overlay (universal subject pattern rejected by Validate) must
	// fail the refresh and keep serving generation A unchanged.
	broken := []byte(`{"role_mappings":[{"subject":".*","issuer":` + reloadJSONString(srv.URL) + `,"roles":[` + reloadJSONString(reloadRoleA) + `]}]}`)
	h.setPayload(broken)
	require.Error(t, h.refresh(t))
	assert.Same(t, goodGen, h.provider.Get(), "failed reload must keep the previous config generation")

	require.NoError(t, h.request(t, tokA, reloadRoleA), "last-good generation keeps serving after a rejected reload")
	h.consumer.mu.Lock()
	require.Len(t, h.consumer.calls, 2)
	assert.Equal(t, reloadRoleA, h.consumer.calls[1].role)
	h.consumer.mu.Unlock()

	// The rejected overlay did not widen audience or mappings: aud-b is still
	// rejected by generation A before authorization.
	err := h.request(t, tokB, reloadRoleB)
	require.ErrorIs(t, err, handler.ErrTokenValidationFailed)
	assert.False(t, errors.Is(err, handler.ErrRoleNotPermitted))

	// Generation B moves audience, the required-claim set and the role mapping
	// in one atomic swap.
	genB := reloadOverlay(t, srv.URL, "aud-b", []string{"repository", "run_id"}, reloadRoleB)
	h.setPayload(genB)
	require.NoError(t, h.refresh(t))

	err = h.request(t, tokA, reloadRoleA)
	require.ErrorIs(t, err, handler.ErrTokenValidationFailed, "old audience must be rejected by generation B")

	// aud-b without the new required run_id claim is rejected by B.
	err = h.request(t, tokB, reloadRoleB)
	require.ErrorIs(t, err, handler.ErrTokenValidationFailed, "new required claim must be enforced from generation B")

	// The complete generation-B token passes validation and is authorized only
	// for RoleB; RoleA is no longer mapped.
	require.NoError(t, h.request(t, tokBRequired, reloadRoleB))
	h.consumer.mu.Lock()
	last := h.consumer.calls[len(h.consumer.calls)-1]
	h.consumer.mu.Unlock()
	assert.Equal(t, reloadRoleB, last.role)

	err = h.request(t, tokBRequired, reloadRoleA)
	require.ErrorIs(t, err, handler.ErrRoleNotPermitted, "generation B withdrew RoleA")
}

// TestReload_ConcurrentSwapsKeepRequestCoherent hammers the processor with
// requests while generations swap concurrently; every request must be decided
// by one pinned generation (no cross-generation splice, no internal error).
func TestReload_ConcurrentSwapsKeepRequestCoherent(t *testing.T) {
	silenceDefaultLogger(t)
	key := reloadRSAKey(t)
	srv := reloadJWKSServer(t, key)

	h := newReloadHarness(t, reloadBaseCfg(srv.URL, "aud-a", []string{"repository"}))
	genA := reloadOverlay(t, srv.URL, "aud-a", []string{"repository"}, reloadRoleA)
	genB := reloadOverlay(t, srv.URL, "aud-b", []string{"repository"}, reloadRoleB)
	h.setPayload(genA)
	require.NoError(t, h.refresh(t))

	tokA := driftSignToken(t, key, "k1", srv.URL, "aud-a")
	tokB := driftSignToken(t, key, "k1", srv.URL, "aud-b")

	var wg sync.WaitGroup
	var ok, deniedToken, deniedRole, unexpected atomic.Int64
	var unexpectedMu sync.Mutex
	var firstUnexpected string
	workers := 64
	perWorker := 8
	wg.Add(workers)
	for w := range workers {
		go func(w int) {
			defer wg.Done()
			for i := range perWorker {
				var tok, role string
				if (w+i)%2 == 0 {
					tok, role = tokA, reloadRoleA
				} else {
					tok, role = tokB, reloadRoleB
				}
				err := h.request(t, tok, role)
				switch {
				case err == nil:
					ok.Add(1)
				case errors.Is(err, handler.ErrTokenValidationFailed):
					deniedToken.Add(1)
				case errors.Is(err, handler.ErrRoleNotPermitted):
					deniedRole.Add(1)
				default:
					unexpected.Add(1)
					unexpectedMu.Lock()
					if firstUnexpected == "" {
						firstUnexpected = err.Error()
					}
					unexpectedMu.Unlock()
				}
			}
		}(w)
	}

	reloadDone := make(chan struct{})
	go func() {
		defer close(reloadDone)
		for i := range 40 {
			if i%2 == 0 {
				h.setPayload(genA)
			} else {
				h.setPayload(genB)
			}
			_ = h.provider.Refresh(context.Background())
		}
	}()

	wg.Wait()
	<-reloadDone

	assert.Zero(t, unexpected.Load(), "cross-generation splice or internal fault: %s", firstUnexpected)
	assert.Greater(t, ok.Load()+deniedToken.Load()+deniedRole.Load(), int64(0))

	// Settle on generation B and verify the deterministic end state.
	h.setPayload(genB)
	require.NoError(t, h.refresh(t))
	require.NoError(t, h.request(t, tokB, reloadRoleB))
	require.ErrorIs(t, h.request(t, tokA, reloadRoleA), handler.ErrTokenValidationFailed)
}

// TestConfig_JWKSRateLimitedRejectionIsDistinct verifies through the processor
// that the second distinct forged kid inside the issuer budget returns the
// dedicated 429-class sentinel, never ErrTokenValidationFailed.
func TestConfig_JWKSRateLimitedRejectionIsDistinct(t *testing.T) {
	silenceDefaultLogger(t)
	key := reloadRSAKey(t)
	srv := reloadJWKSServer(t, key)

	h := newReloadHarness(t, reloadBaseCfg(srv.URL, "aud-a", []string{"repository"}))
	h.setPayload(reloadOverlay(t, srv.URL, "aud-a", []string{"repository"}, reloadRoleA))
	require.NoError(t, h.refresh(t))

	// First forged kid wins the controlled refetch and is a genuine unknown key.
	err := h.request(t, reloadForgedToken("forged-1", srv.URL), reloadRoleA)
	require.Error(t, err)
	assert.True(t, errors.Is(err, handler.ErrTokenValidationFailed), "winner miss is a validation denial: %v", err)
	assert.False(t, errors.Is(err, handler.ErrJWKSRefetchRateLimited))

	// Second distinct forged kid within the one-second issuer budget is throttled
	// and must surface the distinguishable rate-limit result.
	err = h.request(t, reloadForgedToken("forged-2", srv.URL), reloadRoleA)
	require.Error(t, err)
	assert.True(t, errors.Is(err, handler.ErrJWKSRefetchRateLimited), "want rate-limited sentinel, got %v", err)
	assert.False(t, errors.Is(err, handler.ErrTokenValidationFailed), "throttle must not masquerade as a signature/token error")
}
