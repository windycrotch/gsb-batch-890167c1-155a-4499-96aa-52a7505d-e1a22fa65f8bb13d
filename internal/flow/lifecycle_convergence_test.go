package flow_test

// Lifecycle-convergence tests at the flow layer. They exercise the three
// moments the persisted connection status must arbitrate — start, finish,
// redeem — plus the adapter cache and long-churn behavior, without going
// through HTTP.

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
	"keyway/internal/normalize"
)

// TestActivateThenStartLogin pins that an activation persisted before a
// login is visible to that login immediately, with no stale read and no
// adapter cache serving an old refusal.
func TestActivateThenStartLogin(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if _, err := svc.StartLogin(ctx, "acme", "https://app.example/callback", "conn-oidc", ""); err == nil {
		t.Fatalf("start on disabled connection: expected rejection, got nil error")
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusActive); err != nil {
		t.Fatalf("activate: %v", err)
	}
	loginURL, err := svc.StartLogin(ctx, "acme", "https://app.example/callback", "conn-oidc", "")
	if err != nil {
		t.Fatalf("start immediately after activate: %v", err)
	}
	if loginURL == "" {
		t.Fatalf("start returned empty login URL")
	}
}

// TestDisableDuringInflightLogin pins that a login started while active but
// whose connection is disabled before finish produces no code, and that any
// code it had already produced cannot be redeemed after the disable.
func TestDisableDuringInflightLogin(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	now := time.Now()
	req, err := flow.NewAuthRequest(flow.NewAuthRequestParams{TenantID: "acme",
		ConnectionID: "conn-oidc", Protocol: connection.ConnectionTypeOIDC,
		State: "state-inflight", Nonce: "nonce-inflight",
		RedirectURI: "https://app.example/callback", Now: now})
	if err != nil {
		t.Fatalf("NewAuthRequest: %v", err)
	}
	if err := store.SaveAuthRequest(ctx, req); err != nil {
		t.Fatalf("SaveAuthRequest: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}

	if _, err := svc.FinishOIDC(ctx, "conn-oidc", "code", "state-inflight"); err == nil {
		t.Fatalf("finish after disable: expected rejection, got nil error")
	} else if !errors.Is(err, flow.ErrConnectionNotActive) {
		t.Errorf("finish error = %v, want ErrConnectionNotActive", err)
	}

	// A code minted while the connection was active must not redeem once the
	// connection is disabled. Re-enable, mint bound to the current epoch, issue
	// while active, then disable and confirm redemption is refused.
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusActive); err != nil {
		t.Fatalf("re-activate: %v", err)
	}
	current, err := store.GetConnection(ctx, "conn-oidc")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	lateCode, err := flow.NewConnectionAuthCode("acme", current.ID, current.Epoch,
		normalize.Identity{Email: "ada@example.com"}, "https://app.example/callback", now)
	if err != nil {
		t.Fatalf("NewConnectionAuthCode: %v", err)
	}
	if err := store.IssueCode(ctx, lateCode); err != nil {
		t.Fatalf("IssueCode while active: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if _, err := svc.Redeem(ctx, lateCode.Code, "https://app.example/callback"); err == nil {
		t.Fatalf("redeem after disable: expected rejection, got nil error")
	} else if !errors.Is(err, flow.ErrConnectionNotActive) {
		t.Errorf("redeem error = %v, want ErrConnectionNotActive", err)
	}
}

// TestDisableIdempotentCacheDrop pins that a disabled connection never serves
// a cached adapter: after a successful login cached the OIDC adapter, a
// disable must make the very next start refusal, and repeat disables stay
// idempotent while keeping the refusal.
func TestDisableIdempotentCacheDrop(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	issuer := testOIDCIssuer(t)
	seedOIDC(t, store, "conn-oidc", issuer)
	svc := testService(t, store)

	// Warm the adapter cache with a successful start.
	if _, err := svc.StartLogin(ctx, "acme", "https://app.example/callback", "conn-oidc", ""); err != nil {
		t.Fatalf("warm start: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}
	svc.Invalidate("conn-oidc") // admin path also invalidates; must not matter
	for i := 0; i < 3; i++ {
		if _, err := svc.StartLogin(ctx, "acme", "https://app.example/callback", "conn-oidc", ""); err == nil {
			t.Fatalf("start after disable (attempt %d): expected rejection, got nil error", i)
		}
		if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
			t.Fatalf("re-disable (attempt %d): %v", i, err)
		}
	}
	// Even without an explicit Invalidate, a re-enable then start must work and
	// a disabled start must fail purely on persisted status.
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusActive); err != nil {
		t.Fatalf("activate: %v", err)
	}
	if _, err := svc.StartLogin(ctx, "acme", "https://app.example/callback", "conn-oidc", ""); err != nil {
		t.Fatalf("start after activate without invalidate: %v", err)
	}
}

// TestLifecycleChurnMemory pins that hundreds of status toggles keep status
// reads and login decisions consistent with the final state, and that the
// adapter cache does not grow without bound (one adapter per connection).
func TestLifecycleChurnMemory(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	const churn = 500
	wantActive := true
	for i := 0; i < churn; i++ {
		status := connection.ConnectionStatusDisabled
		if wantActive {
			status = connection.ConnectionStatusActive
		}
		if err := store.UpdateConnectionStatus(ctx, "conn-oidc", status); err != nil {
			t.Fatalf("churn %d: %v", i, err)
		}
		// Every read must reflect exactly the status just written; a stale or
		// torn value here would be the symptom the task fixes.
		got, err := store.GetConnection(ctx, "conn-oidc")
		if err != nil {
			t.Fatalf("churn %d read: %v", i, err)
		}
		if got.Status != status {
			t.Fatalf("churn %d: read status = %q, want %q", i, got.Status, status)
		}
		wantActive = !wantActive
	}
	// Loop ends having toggled an even number of times; force a known final
	// state and verify reads and login agree.
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusActive); err != nil {
		t.Fatalf("final activate: %v", err)
	}
	final, err := store.GetConnection(ctx, "conn-oidc")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if final.Status != connection.ConnectionStatusActive {
		t.Fatalf("final status = %q, want active", final.Status)
	}
	if _, err := svc.StartLogin(ctx, "acme", "https://app.example/callback", "conn-oidc", ""); err != nil {
		t.Fatalf("start on final active state: %v", err)
	}
	// Flipping to disabled must make the very next start refuse — the login
	// decision tracks the persisted status, not any cached view.
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("final disable: %v", err)
	}
	if _, err := svc.StartLogin(ctx, "acme", "https://app.example/callback", "conn-oidc", ""); err == nil {
		t.Fatalf("start on final disabled state: expected rejection")
	}

	var after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&after)
	grown := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	const budget = 32 << 20
	if grown > budget {
		t.Errorf("heap grew %d bytes over %d toggles, want <= %d", grown, churn, budget)
	}
}

// TestConnectionErrorCodes pins that refusal paths report the stable sentinel
// rather than a generic error, and that no credential material leaks into
// the message.
func TestConnectionErrorCodes(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}
	_, err := svc.StartLogin(ctx, "acme", "https://app.example/callback", "conn-oidc", "")
	if err == nil {
		t.Fatalf("disabled start: expected rejection")
	}
	if !errors.Is(err, flow.ErrConnectionNotActive) {
		t.Errorf("start error = %v, want ErrConnectionNotActive", err)
	}
	if containsSecret(err.Error()) {
		t.Errorf("error leaks credential material: %v", err)
	}
}

func containsSecret(s string) bool {
	for _, needle := range []string{"secret-1", "client_secret", "ClientSecret"} {
		if strings.Contains(s, needle) {
			return true
		}
	}
	return false
}

// TestDisableReenableDuringInflightLogin pins the fence's hardest case: a login
// started while active, with the connection disabled AND re-enabled before the
// callback arrives. A bare "is it active now?" check would let this through;
// the epoch comparison is what refuses it. It also confirms a code bound to the
// old epoch cannot be issued or redeemed once the epoch has moved.
func TestDisableReenableDuringInflightLogin(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	active, err := store.GetConnection(ctx, "conn-oidc")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	req, err := flow.NewAuthRequest(flow.NewAuthRequestParams{TenantID: "acme",
		ConnectionID: "conn-oidc", ConnectionEpoch: active.Epoch,
		Protocol: connection.ConnectionTypeOIDC, State: "s", Nonce: "n",
		RedirectURI: "https://app.example/callback", Now: time.Now()})
	if err != nil {
		t.Fatalf("NewAuthRequest: %v", err)
	}
	if err := store.SaveAuthRequest(ctx, req); err != nil {
		t.Fatalf("SaveAuthRequest: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusActive); err != nil {
		t.Fatalf("re-enable: %v", err)
	}

	if _, err := svc.FinishOIDC(ctx, "conn-oidc", "code", "s"); err == nil {
		t.Fatalf("finish after disable+re-enable: expected rejection")
	} else if !errors.Is(err, flow.ErrConnectionNotActive) {
		t.Fatalf("finish error = %v, want ErrConnectionNotActive", err)
	}

	stale, err := flow.NewConnectionAuthCode("acme", "conn-oidc", active.Epoch,
		normalize.Identity{Email: "ada@example.com"}, "https://app.example/callback", time.Now())
	if err != nil {
		t.Fatalf("NewConnectionAuthCode: %v", err)
	}
	if err := store.IssueCode(ctx, stale); err == nil {
		// If storage's guard let it through, redemption must still refuse it.
		if _, err := svc.Redeem(ctx, stale.Code, "https://app.example/callback"); err == nil {
			t.Fatalf("redeem stale-epoch code: expected rejection")
		}
	} else if !errors.Is(err, flow.ErrConnectionNotActive) {
		t.Fatalf("IssueCode with stale epoch = %v, want ErrConnectionNotActive", err)
	}
}
