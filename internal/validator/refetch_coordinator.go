package validator

import (
	"context"
	"fmt"
	"sync"

	"github.com/boogy/aws-oidc-warden/internal/types"
)

// refetchSignal is one in-flight controlled JWKS refetch for a cache key.
// Concurrent kid-miss requests coalesce onto it instead of each consuming the
// per-issuer rate budget or storming the upstream endpoint.
type refetchSignal struct {
	done chan struct{}
	jwks *types.JWKS
	err  error
}

// refetchCoordinator pairs the rate decision with flight registration so the
// "rate denied" path can always either join the winner's refresh or read the
// set that refresh published — never a stale pre-rotation set with no retry.
type refetchCoordinator struct {
	mu      sync.Mutex
	signals map[string]*refetchSignal
}

func newRefetchCoordinator() *refetchCoordinator {
	return &refetchCoordinator{signals: make(map[string]*refetchSignal)}
}

// resolveKidMiss returns the JWKS a kid-miss token must be re-verified
// against. initiated reports whether THIS call won the rate gate and ran the
// controlled fetch; callers use it to distinguish a genuine unknown kid (the
// refresh ran and the kid is absent) from a throttled/coalesced rejection.
//
// Ordering is load-bearing: the failure memo is consulted before the rate
// gate so a suppressed fetch never spends the (issuer,kid) slot, and the
// signal check plus gate grant plus registration happen under one lock so a
// denied caller cannot miss the winner's flight.
func (t *TokenValidator) resolveKidMiss(ctx context.Context, spec *issuerSpec, kid string) (*types.JWKS, bool, error) {
	key := jwksCacheKey(spec)

	if serr := t.fetchSuppressed(ctx, spec); serr != nil {
		return nil, false, serr
	}

	t.refetchCoord.mu.Lock()
	if sig := t.refetchCoord.signals[key]; sig != nil {
		t.refetchCoord.mu.Unlock()
		return t.waitRefetchSignal(ctx, sig)
	}

	granted := t.refetch.allow(spec.Issuer, kid)
	if !granted {
		t.refetchCoord.mu.Unlock()
		// No flight is registered: the granted refresh for this issuer has
		// settled and published (or the cache never received it). Re-read the
		// freshest set; the caller re-parses once against it.
		if cached, ok := t.cache.Get(ctx, key); ok && cached != nil {
			return cached, false, nil
		}
		return nil, false, fmt.Errorf("%w: issuer %q kid %q", ErrJWKSRefetchRateLimited, spec.Issuer, kid)
	}

	sig := &refetchSignal{done: make(chan struct{})}
	t.refetchCoord.signals[key] = sig
	t.refetchCoord.mu.Unlock()

	jwks, err := t.fetchJWKS(ctx, spec, true)

	t.refetchCoord.mu.Lock()
	if current := t.refetchCoord.signals[key]; current == sig {
		delete(t.refetchCoord.signals, key)
	}
	t.refetchCoord.mu.Unlock()

	sig.jwks, sig.err = jwks, err
	close(sig.done)

	if err != nil {
		// The fetch failed and published no new key set; do not let the
		// per-kid cooldown pin this kid past the outage-recovery window.
		t.refetch.releaseKey(spec.Issuer, kid)
		return nil, true, err
	}
	return jwks, true, nil
}

// waitRefetchSignal joins the winner's controlled refresh, honoring the
// waiter's own cancellation while the shared fetch runs detached.
func (t *TokenValidator) waitRefetchSignal(ctx context.Context, sig *refetchSignal) (*types.JWKS, bool, error) {
	select {
	case <-sig.done:
		if sig.err != nil {
			return nil, false, sig.err
		}
		return sig.jwks, false, nil
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}
