// SPDX-License-Identifier: Apache-2.0

package authkit_test

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gopherium/gouncer"
	"github.com/gopherium/gouncer/authkit/testkit"
)

// racers is how many requests the concurrency tests fire at one account at once.
const racers = 50

// liveInviteTokens counts the unexpired invite tokens the store currently holds for Maria.
func liveInviteTokens(t *testing.T, store *testkit.Store, maria gouncer.User) int {
	t.Helper()
	now := time.Now().UTC()
	count := 0
	for _, tok := range store.Tokens {
		if tok.UserID == maria.ID && tok.Purpose == gouncer.PurposeInvite && tok.ExpiresAt.After(now) {
			count++
		}
	}
	return count
}

// mariaFromStore returns the account the store holds for Maria.
func mariaFromStore(t *testing.T, store *testkit.Store) gouncer.User {
	t.Helper()
	u, err := store.UserByEmail(t.Context(), "maria@example.com")
	if err != nil {
		t.Fatalf("UserByEmail(maria) error = %v", err)
	}
	return u
}

// resendOnce fires one resend and returns the recorder.
func resendOnce(t *testing.T, srv http.Handler) *httptest.ResponseRecorder {
	t.Helper()
	return resendTo(t, srv, "maria@example.com")
}

// TestFiftyConcurrentResendsLeaveExactlyOneWorkingLink mixes resends on one pending account and
// requires the store to hold at most one live invite when the dust settles, with every older link dead.
func TestFiftyConcurrentResendsLeaveAtMostOneWorkingLink(t *testing.T) {
	t.Parallel()

	store, routes, first := invitedMaria(t, sendingTo(nil))
	recorders := make([]*httptest.ResponseRecorder, racers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range racers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			recorders[i] = resendOnce(t, routes.admin)
		}(i)
	}
	close(start)
	wg.Wait()

	maria := mariaFromStore(t, store)
	if maria.Confirmed {
		t.Fatal("a resend confirmed the pending account")
	}
	if got := liveInviteTokens(t, store, maria); got != 1 {
		t.Fatalf("live invite tokens = %d, want exactly one after the concurrent resends", got)
	}

	// Every resend answered 200, and the original link no longer activates.
	links := map[string]bool{first: true}
	for _, rec := range recorders {
		if rec.Code != http.StatusOK {
			t.Errorf("resend status = %d, want 200, body %s", rec.Code, rec.Body)
		}
		if link := decodeBody[map[string]any](t, rec)["activation_link"]; link != nil {
			links[tokenOf(t, link.(string))] = true
		}
	}
	wantRefused(t, activate(t, routes.public, first, testPassword),
		http.StatusUnprocessableEntity, "token_invalid")

	// Exactly one of every link ever handed out still activates, and it works once.
	working := 0
	for token := range links {
		rec := activate(t, routes.public, token, testPassword)
		if rec.Code == http.StatusOK {
			working++
			wantRefused(t, activate(t, routes.public, token, testPassword),
				http.StatusUnprocessableEntity, "token_invalid")
		} else {
			wantRefused(t, rec, http.StatusUnprocessableEntity, "token_invalid")
		}
	}
	if working != 1 {
		t.Errorf("working links after the resends = %d, want exactly one", working)
	}
}

// TestMixedConcurrentResendsAndActivationsLeaveZeroOrOneValidLink fires resends and activations of
// the original link together, requiring that no two links ever activate and that the final state
// holds either one working link (still pending) or none (activated once).
func TestMixedConcurrentResendsAndActivationsLeaveZeroOrOneValidLink(t *testing.T) {
	t.Parallel()

	store, routes, first := invitedMaria(t, sendingTo(nil))
	type outcome struct {
		status int
		link   string
	}
	outcomes := make([]outcome, racers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range racers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			if i%2 == 0 {
				// A resend answers 200, carrying a link only when it renewed.
				rec := resendOnce(t, routes.admin)
				link := ""
				if rec.Code == http.StatusOK {
					if carried := decodeBody[map[string]any](t, rec)["activation_link"]; carried != nil {
						link = tokenOf(t, carried.(string))
					}
				}
				outcomes[i] = outcome{status: rec.Code, link: link}
				return
			}
			// An activation answers 200 only when it is the one that spends the link.
			rec := activate(t, routes.public, first, testPassword)
			outcomes[i] = outcome{status: rec.Code}
		}(i)
	}
	close(start)
	wg.Wait()

	activated, refused := 0, 0
	links := map[string]bool{first: true}
	for i, got := range outcomes {
		if i%2 == 0 {
			if got.status != http.StatusOK {
				t.Errorf("resend racer %d answered status %d, want 200", i, got.status)
			}
			if got.link != "" {
				links[got.link] = true
			}
			continue
		}
		switch got.status {
		case http.StatusOK:
			activated++
		case http.StatusUnprocessableEntity:
			refused++
		default:
			t.Errorf("activation racer %d answered status %d, want 200 or 422", i, got.status)
		}
	}
	if activated > 1 {
		t.Fatalf("activations that landed = %d, want at most one", activated)
	}
	if activated+refused != racers/2 {
		t.Errorf("activation outcomes = %d landed and %d refused, want %d accounted for", activated, refused, racers/2)
	}

	maria := mariaFromStore(t, store)
	live := liveInviteTokens(t, store, maria)
	switch {
	case maria.Confirmed:
		if live != 0 {
			t.Errorf("live invite tokens = %d for a confirmed account, want 0", live)
		}
		if activated != 1 {
			t.Errorf("confirmed account but activation successes = %d, want 1", activated)
		}
	default:
		if live != 1 {
			t.Fatalf("live invite tokens = %d for the still-pending account, want exactly one", live)
		}
	}

	// No link handed out at any point activates twice, and a confirmed account admits none at all.
	working := 0
	for token := range links {
		rec := activate(t, routes.public, token, "another password entirely")
		if rec.Code == http.StatusOK {
			working++
			wantRefused(t, activate(t, routes.public, token, "yet another password"),
				http.StatusUnprocessableEntity, "token_invalid")
		} else {
			wantRefused(t, rec, http.StatusUnprocessableEntity, "token_invalid")
		}
	}
	switch {
	case maria.Confirmed:
		if working != 0 {
			t.Errorf("working links against the confirmed account = %d, want none", working)
		}
	default:
		if working != 1 {
			t.Errorf("working links = %d, want the single surviving link", working)
		}
	}
}

// TestConcurrentResendsActivationsAndDisablesNeverHandTheDisabledAccountAWorkingLinkOrSession
// mixes admin disables (and re-enables) into the resend/activation race and requires every session
// and token a disable revoked to stay dead through any later re-enable.
func TestConcurrentResendsActivationsAndDisablesNeverHandTheDisabledAccountAWorkingLinkOrSession(t *testing.T) {
	t.Parallel()

	store, routes, first := invitedMaria(t, sendingTo(nil))
	maria := mariaFromStore(t, store)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range racers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			switch i % 4 {
			case 0, 1:
				resendOnce(t, routes.admin)
			case 2:
				activate(t, routes.public, first, testPassword)
			case 3:
				if err := store.SetUserDisabled(t.Context(), maria.ID, true); err != nil {
					t.Errorf("disable error = %v", err)
					return
				}
				if err := store.SetUserDisabled(t.Context(), maria.ID, false); err != nil {
					t.Errorf("re-enable error = %v", err)
				}
			}
		}(i)
	}
	close(start)
	wg.Wait()

	// A final disable settles the race: every session and token created while the requests flew must go.
	if err := store.SetUserDisabled(t.Context(), maria.ID, true); err != nil {
		t.Fatalf("the final disable error = %v", err)
	}
	for hash, sess := range store.Sessions {
		if sess.UserID == maria.ID {
			t.Errorf("session %s survived the disables, want every session revoked", hash)
		}
	}
	if got := len(store.Tokens); got != 0 {
		t.Errorf("tokens = %d, want the final disable to revoke every token", got)
	}
	if err := store.SetUserDisabled(t.Context(), maria.ID, false); err != nil {
		t.Fatalf("the final re-enable error = %v", err)
	}

	after := mariaFromStore(t, store)
	live := liveInviteTokens(t, store, after)
	if live > 1 {
		t.Fatalf("live invite tokens = %d, want 0 or 1", live)
	}
	wantRefused(t, activate(t, routes.public, first, testPassword),
		http.StatusUnprocessableEntity, "token_invalid")

	switch {
	case after.Confirmed:
		if live != 0 {
			t.Errorf("live invite tokens = %d for the confirmed account, want 0", live)
		}
		// The activated account can log in afresh; the new session must work while a disabled state rejects it.
		login := doLogin(t, routes.public, `{"email":"maria@example.com","password":"`+testPassword+`"}`)
		wantOK(t, login)
		session := doRequest(t, cookiedServer(routes.public, sessionCookie(t, login, testCookieName)),
			http.MethodGet, "/api/auth/session", "")
		wantOK(t, session)
		if err := store.SetUserDisabled(t.Context(), maria.ID, true); err != nil {
			t.Fatalf("disable error = %v", err)
		}
		dead := doRequest(t, cookiedServer(routes.public, sessionCookie(t, login, testCookieName)),
			http.MethodGet, "/api/auth/session", "")
		wantRefused(t, dead, http.StatusUnauthorized, "session_absent")
		if err := store.SetUserDisabled(t.Context(), maria.ID, false); err != nil {
			t.Fatalf("re-enable error = %v", err)
		}
		stillDead := doRequest(t, cookiedServer(routes.public, sessionCookie(t, login, testCookieName)),
			http.MethodGet, "/api/auth/session", "")
		wantRefused(t, stillDead, http.StatusUnauthorized, "session_absent")
	default:
		// A disable revoked every link the pending account held; the re-enable must not bring any back.
		if live != 0 {
			t.Errorf("live invite tokens = %d for the pending account after a disable, want none revived", live)
		}
		wantRefused(t, activate(t, routes.public, first, testPassword),
			http.StatusUnprocessableEntity, "token_invalid")
	}
}

// TestAResendAfterAnActivationHandsOutNoLink requires a resend aimed at an activated account to
// answer the same delivered report as an unknown address, never minting a new link.
func TestAResendAfterAnActivationHandsOutNoLink(t *testing.T) {
	t.Parallel()

	t.Run("link answered to the caller", func(t *testing.T) {
		t.Parallel()

		store, routes, token := invitedMaria(t, sendingTo(nil))
		wantActivates(t, routes.public, token)

		wantDelivered(t, resendTo(t, routes.admin, "maria@example.com"))
		if got := len(store.Tokens); got != 0 {
			t.Errorf("stored tokens = %d, want no link minted for an activated account", got)
		}
		wantRefused(t, activate(t, routes.public, token, testPassword),
			http.StatusUnprocessableEntity, "token_invalid")
	})

	t.Run("link mailed through a sender", func(t *testing.T) {
		t.Parallel()

		store := testkit.NewStore()
		sender := &recordingSender{}
		routes := invitationServer(t, store, "admin", sendingTo(sender))
		wantDelivered(t, inviteMaria(t, routes.admin, "member"))
		token := tokenOf(t, sender.invites()[0].link)
		wantActivates(t, routes.public, token)
		before := len(sender.invites())

		wantDelivered(t, resendTo(t, routes.admin, "maria@example.com"))
		if got := len(sender.invites()); got != before {
			t.Errorf("sender received %d invitations after the resend, want no new one (still %d)", got, before)
		}
		if got := len(store.Tokens); got != 0 {
			t.Errorf("stored tokens = %d, want no link minted for an activated account", got)
		}
		wantRefused(t, activate(t, routes.public, token, testPassword),
			http.StatusUnprocessableEntity, "token_invalid")
	})
}

// TestAResendForADisabledOrBeyondReachAccountHandsOutNoLink requires the same silent answer for
// every account the actor cannot renew.
func TestAResendForADisabledOrBeyondReachAccountHandsOutNoLink(t *testing.T) {
	t.Parallel()

	t.Run("disabled", func(t *testing.T) {
		t.Parallel()

		store, routes, _ := invitedMaria(t, sendingTo(nil))
		maria := mariaFromStore(t, store)
		if err := store.SetUserDisabled(t.Context(), maria.ID, true); err != nil {
			t.Fatalf("disable error = %v", err)
		}

		wantDelivered(t, resendTo(t, routes.admin, "maria@example.com"))
		if got := liveInviteTokens(t, store, maria); got != 0 {
			t.Errorf("live invite tokens = %d, want the disable to have revoked the link", got)
		}
	})

	t.Run("beyond reach", func(t *testing.T) {
		t.Parallel()

		store := testkit.NewStore()
		routes := invitationServer(t, store, "moderator", sendingTo(nil))
		first := pendingMariaLink(t, store, "admin")

		wantDelivered(t, resendTo(t, routes.admin, "maria@example.com"))
		wantActivates(t, routes.public, first)
	})
}

// TestAReplacedLinkIsRefusedAsInvalidAndCounted requires the link a resend replaced to answer the
// same 422 token_invalid as a spent or expired one and to count once against the client budget.
func TestAReplacedLinkIsRefusedAsInvalidAndCounted(t *testing.T) {
	t.Parallel()

	limiter := newCountingLimiter(5)
	_, routes, first := invitedMaria(t, limitedBy(limiter))
	wantLink(t, resendTo(t, routes.admin, "maria@example.com"))

	wantRefused(t, activate(t, routes.public, first, testPassword),
		http.StatusUnprocessableEntity, "token_invalid")
	if got := limiter.count(testClientAddr); got != 1 {
		t.Errorf("failures for %s = %d, want the replaced link counted once", testClientAddr, got)
	}
}

// mariaSessions counts the sessions the store holds for Maria.
func mariaSessions(store *testkit.Store, maria gouncer.User) int {
	count := 0
	for _, sess := range store.Sessions {
		if sess.UserID == maria.ID {
			count++
		}
	}
	return count
}

// TestAnActivationLandsWholeOrNotAtAll requires the password write, the confirmation and the
// session to roll back together when the session write cannot land.
func TestAnActivationLandsWholeOrNotAtAll(t *testing.T) {
	t.Parallel()

	store, routes, token := invitedMaria(t, sendingTo(nil))
	maria := mariaFromStore(t, store)
	before := mariaSessions(store, maria)
	store.CreateSessionErr = errLookupFailed

	wantRefused(t, activate(t, routes.public, token, testPassword),
		http.StatusInternalServerError, "internal")

	maria = mariaFromStore(t, store)
	if maria.Confirmed || maria.PasswordHash != "" {
		t.Errorf("account = confirmed %t with password %q, want the failed activation to change neither",
			maria.Confirmed, maria.PasswordHash)
	}
	if got := mariaSessions(store, maria); got != before {
		t.Errorf("Maria's sessions = %d, want none added by the rolled-back activation", got)
	}
	if got := liveInviteTokens(t, store, maria); got != 1 {
		t.Fatalf("live invite tokens = %d, want the link unspent so the holder can retry", got)
	}

	store.CreateSessionErr = nil
	wantActivates(t, routes.public, token)
	maria = mariaFromStore(t, store)
	if !maria.Confirmed || maria.PasswordHash == "" {
		t.Error("the retried activation did not confirm the account with its password")
	}
	if got := mariaSessions(store, maria); got != before+1 {
		t.Errorf("Maria's sessions = %d, want the one activation session added", got)
	}
}

// TestADisableTakesEffectBeforeTheNextRequest requires a session and every token a disable revokes
// to be rejected on the next request, and a re-enable not to bring either back.
func TestADisableTakesEffectBeforeTheNextRequest(t *testing.T) {
	t.Parallel()

	store, routes, token := invitedMaria(t, sendingTo(nil))
	recorder := activate(t, routes.public, token, testPassword)
	wantOK(t, recorder)
	cookie := sessionCookie(t, recorder, testCookieName)
	maria := mariaFromStore(t, store)

	session := doRequest(t, cookiedServer(routes.public, cookie),
		http.MethodGet, "/api/auth/session", "")
	wantOK(t, session)

	if err := store.SetUserDisabled(t.Context(), maria.ID, true); err != nil {
		t.Fatalf("disable error = %v", err)
	}
	wantRefused(t, doRequest(t, cookiedServer(routes.public, cookie),
		http.MethodGet, "/api/auth/session", ""), http.StatusUnauthorized, "session_absent")
	wantRefused(t, activate(t, routes.public, token, testPassword),
		http.StatusUnprocessableEntity, "token_invalid")
	if got := len(store.Tokens); got != 0 {
		t.Errorf("tokens = %d, want the disable to revoke every token", got)
	}

	if err := store.SetUserDisabled(t.Context(), maria.ID, false); err != nil {
		t.Fatalf("re-enable error = %v", err)
	}
	wantRefused(t, doRequest(t, cookiedServer(routes.public, cookie),
		http.MethodGet, "/api/auth/session", ""), http.StatusUnauthorized, "session_absent")
	wantRefused(t, activate(t, routes.public, token, testPassword),
		http.StatusUnprocessableEntity, "token_invalid")

	// The re-enabled, already activated account logs in with its password and receives a fresh session.
	login := doLogin(t, routes.public, `{"email":"maria@example.com","password":"`+testPassword+`"}`)
	wantOK(t, login)
	fresh := sessionCookie(t, login, testCookieName)
	if fresh.Value == cookie.Value {
		t.Error("the re-enable resurrected the old session token, want a fresh one")
	}
	wantOK(t, doRequest(t, cookiedServer(routes.public, fresh),
		http.MethodGet, "/api/auth/session", ""))
}

// TestFiftyConcurrentActivationsOfOneLinkSignInAtMostOneAccount fires the same link at the
// activate route from every racer and requires exactly one activation, the rest counted as dead links.
func TestFiftyConcurrentActivationsOfOneLinkSignInAtMostOneAccount(t *testing.T) {
	t.Parallel()

	limiter := newCountingLimiter(racers + 1)
	_, routes, token := invitedMaria(t, limitedBy(limiter))
	statuses := make([]int, racers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range racers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			statuses[i] = activate(t, routes.public, token, testPassword).Code
		}(i)
	}
	close(start)
	wg.Wait()

	ok, refused := 0, 0
	for _, status := range statuses {
		switch status {
		case http.StatusOK:
			ok++
		case http.StatusUnprocessableEntity:
			refused++
		default:
			t.Errorf("status = %d, want 200 or 422", status)
		}
	}
	if ok != 1 {
		t.Errorf("activations that landed = %d, want exactly one", ok)
	}
	if refused != racers-1 {
		t.Errorf("refused activations = %d, want %d", refused, racers-1)
	}
	if got := limiter.count(testClientAddr); got != racers-1 {
		t.Errorf("dead-link failures = %d, want %d counted", got, racers-1)
	}
}
