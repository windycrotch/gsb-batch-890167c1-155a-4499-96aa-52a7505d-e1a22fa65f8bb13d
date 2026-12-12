// SPDX-License-Identifier: Apache-2.0

package authkit_test

import (
	"context"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/gopherium/gouncer"
	"github.com/gopherium/gouncer/authkit"
	"github.com/gopherium/gouncer/authkit/testkit"
)

func TestResendRouteEndsTheOldLink(t *testing.T) {
	t.Parallel()

	_, routes, first := invitedMaria(t, sendingTo(nil))

	second := wantLink(t, resendTo(t, routes.admin, "maria@example.com"))

	wantRefused(t, activate(t, routes.public, first, testPassword), http.StatusUnprocessableEntity, "token_invalid")
	wantActivates(t, routes.public, second)
}

func TestResendRouteSendsTheNewLinkToTheStoredAddress(t *testing.T) {
	t.Parallel()

	store := testkit.NewStore()
	sender := &recordingSender{}
	routes := invitationServer(t, store, "admin", sendingTo(sender))
	wantDelivered(t, inviteMaria(t, routes.admin, "member"))

	wantDelivered(t, resendTo(t, routes.admin, " Maria@Example.com "))

	sent := sender.invites()
	want := []string{"maria@example.com Maria Perez", "maria@example.com Maria Perez"}
	if got := recipients(sent); !slices.Equal(got, want) {
		t.Fatalf("sent to %q, want a second invitation to the stored address", got)
	}
	if sent[1].link == sent[0].link {
		t.Error("the resend carried the first link again")
	}
}

func TestResendRouteAnswersDeliveredForAnAddressWithNoInvitationToRenew(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		actor string
		email string
		hold  func(*testing.T, *testkit.Store)
	}{
		{name: "an unknown address", actor: "admin", email: "nobody@example.com", hold: holdNothing},
		{name: "an active account", actor: "admin", email: "ada@example.com", hold: holdNothing},
		{name: "a disabled invitation", actor: "admin", email: "maria@example.com", hold: addDisabledPendingMaria},
		{name: "an invitation beyond reach", actor: "moderator", email: "maria@example.com", hold: addPendingAdminMaria},
		{name: "an unconfirmed account holding a password", actor: "admin", email: "maria@example.com",
			hold: addUnconfirmedMariaWithPassword},
	}
	for _, tc := range cases {
		for _, sender := range []*recordingSender{{}, nil} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				store := testkit.NewStore()
				routes := invitationServer(t, store, tc.actor, sendingThrough(sender))
				tc.hold(t, store)

				wantDelivered(t, resendTo(t, routes.admin, tc.email))
				wantNothingSent(t, sender)
				if len(store.Tokens) != 0 {
					t.Errorf("stored tokens = %d, want no link written for an address with nothing to renew", len(store.Tokens))
				}
			})
		}
	}
}

func TestResendRouteTellsNothingAndKeepsTheOldLinkWhenTheStoreHoldsNoReplaceableAccount(t *testing.T) {
	t.Parallel()

	store := testkit.NewStore()
	cfg := sendingTo(nil)
	cfg.Invites = authkit.NewInvites(authkit.InvitesConfig{Store: unreplaceableStore{store}, Roles: ladder()})
	routes := invitationServer(t, store, "admin", cfg)
	first := pendingMariaLink(t, store, "member")

	wantDelivered(t, resendTo(t, routes.admin, "maria@example.com"))
	if len(store.Tokens) != 1 {
		t.Errorf("stored tokens = %d, want the refused replacement to leave the standing link alone", len(store.Tokens))
	}
	wantActivates(t, routes.public, first)
}

// unreplaceableStore refuses every replacement as a store whose account left the transaction, changing nothing else.
type unreplaceableStore struct {
	*testkit.Store
}

// ReplaceToken answers ErrUserNotFound without deleting the tokens the account holds.
func (s unreplaceableStore) ReplaceToken(context.Context, gouncer.Token) error {
	return gouncer.ErrUserNotFound
}

func TestResendRouteKeepsTheOldLinkWhenTheReplacementWriteFails(t *testing.T) {
	t.Parallel()

	store := testkit.NewStore()
	failing := &failingReplacementStore{Store: store}
	failing.fail.Store(true)
	cfg := sendingTo(nil)
	cfg.Invites = authkit.NewInvites(authkit.InvitesConfig{Store: failing, Roles: ladder()})
	routes := invitationServer(t, store, "admin", cfg)
	first := pendingMariaLink(t, store, "member")

	wantRefused(t, resendTo(t, routes.admin, "maria@example.com"), http.StatusInternalServerError, "internal")
	wantActivates(t, routes.public, first)
}

// failingReplacementStore fails the replacement write while every other store call keeps working.
type failingReplacementStore struct {
	*testkit.Store
	fail atomic.Bool
}

// ReplaceToken answers the lookup failure while fail is set, leaving the tokens the account holds untouched.
func (s *failingReplacementStore) ReplaceToken(ctx context.Context, t gouncer.Token) error {
	if s.fail.Load() {
		return errLookupFailed
	}
	return s.Store.ReplaceToken(ctx, t)
}

func TestResendRouteRenewsAfterAResendThatFailedMidway(t *testing.T) {
	t.Parallel()

	store := testkit.NewStore()
	failing := &failingReplacementStore{Store: store}
	failing.fail.Store(true)
	cfg := sendingTo(nil)
	cfg.Invites = authkit.NewInvites(authkit.InvitesConfig{Store: failing, Roles: ladder()})
	routes := invitationServer(t, store, "admin", cfg)
	first := pendingMariaLink(t, store, "member")
	wantRefused(t, resendTo(t, routes.admin, "maria@example.com"), http.StatusInternalServerError, "internal")

	failing.fail.Store(false)
	second := wantLink(t, resendTo(t, routes.admin, "maria@example.com"))

	wantRefused(t, activate(t, routes.public, first, testPassword), http.StatusUnprocessableEntity, "token_invalid")
	wantActivates(t, routes.public, second)
}

func TestResendRouteStoresTheNewLinkWithoutItsSecret(t *testing.T) {
	t.Parallel()

	store, routes, _ := invitedMaria(t, sendingTo(nil))

	wantLink(t, resendTo(t, routes.admin, "maria@example.com"))

	if len(store.Tokens) != 1 {
		t.Fatalf("stored tokens = %d, want the new link alone", len(store.Tokens))
	}
	for _, tok := range store.Tokens {
		if tok.Token != "" {
			t.Error("the new link reached the store carrying its secret, want the hash alone")
		}
	}
}

func TestResendRouteTellsNothingForAnInvitationActivatedMeanwhile(t *testing.T) {
	t.Parallel()

	store := testkit.NewStore()
	cfg := sendingTo(nil)
	cfg.Invites = authkit.NewInvites(authkit.InvitesConfig{Store: activatingReplacement{store}, Roles: ladder()})
	routes := invitationServer(t, store, "admin", cfg)
	addPendingMariaAs(t, store, "member")

	wantDelivered(t, resendTo(t, routes.admin, "maria@example.com"))
}

// activatingReplacement confirms the account before storing the replacement, as its holder activating meanwhile.
type activatingReplacement struct {
	*testkit.Store
}

// ReplaceToken confirms the account first, so the underlying store then refuses the replacement for a confirmed one.
func (s activatingReplacement) ReplaceToken(ctx context.Context, t gouncer.Token) error {
	confirmed := s.Users[t.UserID]
	confirmed.Confirmed = true
	s.Users[t.UserID] = confirmed
	return s.Store.ReplaceToken(ctx, t)
}

func TestResendRouteRefusesAReaderWithoutAPrivilegedRole(t *testing.T) {
	t.Parallel()

	store := testkit.NewStore()
	routes := invitationServer(t, store, "member", sendingTo(nil))
	addPendingMariaAs(t, store, "member")

	wantRefused(t, resendTo(t, routes.admin, "maria@example.com"), http.StatusForbidden, "role_insufficient")
}

func TestResendRouteAnswersAFailedLookup(t *testing.T) {
	t.Parallel()

	store := testkit.NewStore()
	routes := invitationServer(t, store, "admin", sendingTo(nil))
	store.LookupErr = errLookupFailed

	wantRefused(t, resendTo(t, routes.admin, "maria@example.com"), http.StatusInternalServerError, "internal")
}

func TestResendRouteAnswersAFailedLinkWrite(t *testing.T) {
	t.Parallel()

	store := testkit.NewStore()
	routes := invitationServer(t, store, "admin", sendingTo(nil))
	addPendingMariaAs(t, store, "member")
	store.TokenErr = errLookupFailed

	wantRefused(t, resendTo(t, routes.admin, "maria@example.com"), http.StatusInternalServerError, "internal")
}
