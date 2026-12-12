// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package authentication

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	gooidc "github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/user"
	ctrl "sigs.k8s.io/controller-runtime"

	authenticationv1alpha1 "github.com/gardener/oidc-webhook-authenticator/apis/authentication/v1alpha1"
)

// handlerSnapshot is an immutable, point-in-time view of every registered
// authenticator. It is never mutated in place: every registration, update or
// deletion produces a new snapshot which is then published atomically.
// Consequently, an in-flight AuthenticateToken call always observes a single,
// complete version of the configuration and can never see a mixture of fields
// coming from different reconciliation generations.
type handlerSnapshot struct {
	// issuerHandlers maps an issuer URL to all handlers (keyed by the
	// OpenIDConnect resource name) accepting tokens from that issuer.
	issuerHandlers map[string]map[string]*authenticatorInfo
	// nameIssuerMapping maps the OpenIDConnect resource name to the issuer URL
	// under which its handler is currently registered.
	nameIssuerMapping map[string]string
}

func newEmptyHandlerSnapshot() *handlerSnapshot {
	return &handlerSnapshot{
		issuerHandlers:    map[string]map[string]*authenticatorInfo{},
		nameIssuerMapping: map[string]string{},
	}
}

// clone returns a deep-enough copy that the caller can modify the map
// structure without affecting the snapshot it was cloned from. The contained
// authenticatorInfo values are immutable and shared.
func (s *handlerSnapshot) clone() *handlerSnapshot {
	next := &handlerSnapshot{
		issuerHandlers:    make(map[string]map[string]*authenticatorInfo, len(s.issuerHandlers)),
		nameIssuerMapping: make(map[string]string, len(s.nameIssuerMapping)),
	}

	for issuer, handlers := range s.issuerHandlers {
		clonedHandlers := make(map[string]*authenticatorInfo, len(handlers))
		for key, info := range handlers {
			clonedHandlers[key] = info
		}
		next.issuerHandlers[issuer] = clonedHandlers
	}

	for name, issuer := range s.nameIssuerMapping {
		next.nameIssuerMapping[name] = issuer
	}

	return next
}

// unionAuthTokenHandler authenticates tokens using a chain of
// authenticator.Token objects.
//
// All state is kept inside immutable snapshots exchanged through an atomic
// pointer. Readers (token authentications) never take a lock and are never
// blocked by a concurrent registration; writers serialize against each other
// to make sure each published snapshot is based on the previous one.
type unionAuthTokenHandler struct {
	snapshot  atomic.Pointer[handlerSnapshot]
	writeMu   sync.Mutex
	log       logr.Logger
	readiness *readinessTracker
}

// NewUnionAuthTokenHandler creates an empty unionAuthTokenHandler.
func NewUnionAuthTokenHandler() *unionAuthTokenHandler {
	handler := newUnionAuthTokenHandler()
	handler.readiness = newReadinessTracker()
	return handler
}

func newUnionAuthTokenHandler() *unionAuthTokenHandler {
	u := &unionAuthTokenHandler{
		log: ctrl.Log.WithName("unionAuthTokenHandler"),
	}
	u.snapshot.Store(newEmptyHandlerSnapshot())
	return u
}

// reconciliationFinished forwards reconciliation completion events to the
// readiness tracker.
func (u *unionAuthTokenHandler) reconciliationFinished(key types.NamespacedName) {
	if u.readiness != nil {
		u.readiness.reconciliationFinished(key)
	}
}

// AuthenticateToken authenticates the token using a chain of
// authenticator.Token objects.
//
// The snapshot is captured once at the beginning of the call. All handlers
// consulted during the call therefore belong to the same complete
// configuration version, even if registrations or deletions happen while the
// authentication is in progress.
func (u *unionAuthTokenHandler) AuthenticateToken(ctx context.Context, token string) (*authenticator.Response, bool, error) {
	iss, err := getIssuerURL(token)
	if err != nil {
		u.log.V(10).Info("Failed retrieving issuer URL from token", "error", err)
		return nil, false, err
	}

	snapshot := u.snapshot.Load()

	handlers, ok := snapshot.issuerHandlers[iss]
	if !ok {
		u.log.V(10).Info(fmt.Sprintf("No available handlers for issuer %s", iss))
		return nil, false, nil
	}

	for _, h := range handlers {
		fulfilled, err := areExpirationRequirementsFulfilled(token, h.maxTokenValiditySeconds)
		if err != nil {
			// keep iterating over the handlers
			// since the requirements can be met for a different handler
			u.log.V(10).Info("Token expiration requirements are not fulfilled", "error", err)
			continue
		}
		if !fulfilled {
			// keep iterating over the handlers
			// since the requirements can be met for a different handler
			u.log.V(10).Info("Token expiration requirements are not fulfilled")
			continue
		}

		resp, authenticated, err := h.AuthenticateToken(ctx, token)

		if !authenticated && err != nil {
			u.log.V(10).Info("Authentication error", "error", err)
		}

		if err == nil && authenticated {
			userName := resp.User.GetName()
			// Mark token as invalid when userName has "system:" prefix.
			if strings.HasPrefix(userName, authenticationv1alpha1.SystemPrefix) {
				return nil, false, nil
			}

			filteredGroups := []string{}
			for _, group := range resp.User.GetGroups() {
				// ignore groups with "system:" prefix
				if !strings.HasPrefix(group, authenticationv1alpha1.SystemPrefix) {
					filteredGroups = append(filteredGroups, group)
				}
			}

			extra := map[string][]string{
				"gardener.cloud/authenticator/name": {h.name},
				"gardener.cloud/authenticator/uid":  {string(h.uid)},
			}

			extraClaims, err := extractClaims(token, h.extraClaims)
			if err != nil {
				u.log.V(10).Info("Loading extra claims failed", "error", err)
				continue
			}

			for key, val := range extraClaims {
				extra["gardener.cloud/user/"+strings.ToLower(key)] = val
			}

			info := &authenticator.Response{
				User: &user.DefaultInfo{
					Name:   userName,
					Extra:  extra,
					Groups: filteredGroups,
					UID:    resp.User.GetUID(),
				},
			}

			return info, true, nil
		}
	}

	return nil, false, nil
}

// registerHandler publishes a new snapshot containing authInfo for the given
// issuer and resource name. When the resource points to a different issuer
// than before, the handler is removed from the old issuer in the same
// snapshot, so that tokens issued by the old identity can no longer be
// accepted as soon as the new snapshot is visible.
func (u *unionAuthTokenHandler) registerHandler(issuerURL string, handlerKey string, authInfo *authenticatorInfo) {
	u.writeMu.Lock()
	defer u.writeMu.Unlock()

	next := u.snapshot.Load().clone()

	// remove previous location of the handler if issuer url differs
	if previousIssuer, ok := next.nameIssuerMapping[handlerKey]; ok && previousIssuer != issuerURL {
		if handlers, ok := next.issuerHandlers[previousIssuer]; ok {
			delete(handlers, handlerKey)
			if len(handlers) == 0 {
				delete(next.issuerHandlers, previousIssuer)
			}
		}
	}

	handlers, ok := next.issuerHandlers[issuerURL]
	if !ok {
		handlers = map[string]*authenticatorInfo{}
		next.issuerHandlers[issuerURL] = handlers
	}
	handlers[handlerKey] = authInfo
	next.nameIssuerMapping[handlerKey] = issuerURL

	u.snapshot.Store(next)
}

// deleteHandler publishes a new snapshot in which the handler identified by
// handlerKey is no longer present. Old snapshots still referenced by in-flight
// requests keep working until those requests finish, but every request
// starting after the swap can no longer use the deleted identity.
func (u *unionAuthTokenHandler) deleteHandler(handlerKey string) {
	u.writeMu.Lock()
	defer u.writeMu.Unlock()

	next := u.snapshot.Load().clone()

	if issuerURL, ok := next.nameIssuerMapping[handlerKey]; ok {
		if handlers, ok := next.issuerHandlers[issuerURL]; ok {
			delete(handlers, handlerKey)
			if len(handlers) == 0 {
				delete(next.issuerHandlers, issuerURL)
			}
		}
		delete(next.nameIssuerMapping, handlerKey)
	}

	u.snapshot.Store(next)
}

// getHandler returns the currently registered authenticator for the given
// resource name and the issuer it is registered under. The second return
// value is false when no handler is registered for that name.
func (u *unionAuthTokenHandler) getHandler(handlerKey string) (*authenticatorInfo, string, bool) {
	snapshot := u.snapshot.Load()

	issuerURL, ok := snapshot.nameIssuerMapping[handlerKey]
	if !ok {
		return nil, "", false
	}

	handlers, ok := snapshot.issuerHandlers[issuerURL]
	if !ok {
		return nil, "", false
	}

	info, ok := handlers[handlerKey]
	return info, issuerURL, ok
}

type authenticatorInfo struct {
	authenticator.Token
	name                    string
	uid                     types.UID
	generation              int64
	maxTokenValiditySeconds *int64
	extraClaims             []string
	// remoteKeySet is set for remotely discovered providers. It keeps the
	// last successfully fetched JWKS in memory and refreshes it in the
	// background, tolerating temporary provider outages.
	remoteKeySet *gooidc.RemoteKeySet
}
