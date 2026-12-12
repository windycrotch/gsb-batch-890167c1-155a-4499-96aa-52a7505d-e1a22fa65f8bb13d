package betterauth

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
)

type signOutRequest struct {
	CallbackURL     string `json:"callbackURL,omitempty"`
	DisableRedirect bool   `json:"disableRedirect,omitempty"`
	State           string `json:"state,omitempty"`
}

func (s *Server) handleSession(w http.ResponseWriter, r *http.Request) error {
	session, user, _, err := s.sessionFromRequest(r.Context(), r)
	if err != nil {
		var authErr *Error
		if errors.As(err, &authErr) && authErr.Code == CodeUnauthorized {
			writeJSON(w, http.StatusOK, nil)
			return nil
		}
		return err
	}
	if err := s.ensureCSRFCookie(w, r); err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"session": session, "user": user})
	return nil
}

// handleSignOut is the lane-serialized sign-out entry point. Sign-out is
// idempotent: a missing, expired, revoked or otherwise unusable session still
// returns success and clears the browser session cookie.
func (s *Server) handleSignOut(w http.ResponseWriter, r *http.Request) error {
	if err := s.requireCSRF(r); err != nil {
		return err
	}
	var input signOutRequest
	if r.ContentLength != 0 {
		if err := s.decodeJSON(w, r, &input); err != nil {
			return err
		}
	}
	if len(input.State) > 1024 {
		return publicError(CodeBadRequest, "Logout state is invalid.", http.StatusBadRequest, nil)
	}
	callbackURL, err := s.allowedRedirect(input.CallbackURL)
	if err != nil {
		return err
	}
	hookContext := hookContextFromContext(r.Context())
	return s.runSessionTransition(transitionSignOut, hookContext,
		func(w http.ResponseWriter, r *http.Request) error {
			return s.signOutCore(w, r, input, callbackURL)
		}, w, r)
}

// signOutCore performs local revocation and cookie clearing. Third-party
// end-session discovery is best effort and runs before local revocation, but
// every discovery failure is swallowed so it can never block local session
// revocation or fail the request.
func (s *Server) signOutCore(
	w http.ResponseWriter,
	r *http.Request,
	input signOutRequest,
	callbackURL string,
) error {
	_, user, raw, sessionErr := s.sessionFromRequest(r.Context(), r)
	providerLogoutURL := s.discoverProviderLogoutURL(r, sessionErr, user, input, callbackURL)

	// Local revocation is unconditional and idempotent. When the presented
	// session was valid at lane entry, revoke exactly that token; the store
	// treats an already-revoked row as success. A failed or absent session
	// still falls through to the success response and cookie clearing.
	if sessionErr == nil {
		_ = s.store.RevokeSession(r.Context(), HashToken(raw), s.cfg.Clock.Now().UTC())
	}
	s.clearSessionCookie(w)
	response := map[string]any{"success": true}
	if providerLogoutURL != "" {
		response["url"] = providerLogoutURL
		response["redirect"] = !input.DisableRedirect
		if !input.DisableRedirect {
			w.Header().Set("Location", providerLogoutURL)
		}
	}
	writeJSON(w, http.StatusOK, response)
	return nil
}

// discoverProviderLogoutURL returns the validated RP-initiated logout URL of
// an OAuth provider linked to the session's user. Any lookup, decryption,
// provider or validation failure means no URL is returned; the caller must
// not let those failures affect local revocation.
func (s *Server) discoverProviderLogoutURL(
	r *http.Request,
	sessionErr error,
	user User,
	input signOutRequest,
	callbackURL string,
) string {
	if sessionErr != nil {
		return ""
	}
	accounts, listErr := s.store.ListAccounts(r.Context(), user.ID)
	if listErr != nil {
		return ""
	}
	for index := len(accounts) - 1; index >= 0; index-- {
		account := accounts[index]
		provider, configured := s.cfg.SocialProviders[account.Provider]
		logoutProvider, supported := provider.(OAuthEndSessionProvider)
		if !configured || !supported {
			continue
		}
		stored, tokenErr := s.store.OAuthAccountTokens(
			r.Context(), user.ID, account.Provider, account.ProviderAccountID,
		)
		if tokenErr != nil {
			continue
		}
		tokens, tokenErr := s.decryptProviderTokens(r.Context(), stored.Tokens)
		if tokenErr != nil {
			continue
		}
		candidate, logoutErr := logoutProvider.EndSessionURL(OAuthEndSessionRequest{
			IDToken: tokens.IDToken, PostLogoutRedirectURI: callbackURL,
			State: input.State,
		})
		if logoutErr != nil || candidate == "" {
			continue
		}
		parsed, parseErr := url.Parse(candidate)
		if parseErr != nil || parsed == nil || parsed.Scheme != "https" ||
			parsed.Host == "" || parsed.User != nil || strings.Contains(parsed.Host, "@") {
			continue
		}
		return parsed.String()
	}
	return ""
}

// handleRefreshSession is the lane-serialized refresh entry point. Concurrent
// refreshes carrying the same token collapse to one committed rotation: the
// loser revalidates inside the same lane after the winner committed and
// receives the same generic unauthorized result as any other invalid
// session, without creating an orphan replacement record.
func (s *Server) handleRefreshSession(w http.ResponseWriter, r *http.Request) error {
	if err := s.requireCSRF(r); err != nil {
		return err
	}
	hookContext := hookContextFromContext(r.Context())
	return s.runSessionTransition(transitionRefresh, hookContext,
		func(w http.ResponseWriter, r *http.Request) error {
			return s.refreshSessionCore(w, r)
		}, w, r)
}

func (s *Server) refreshSessionCore(w http.ResponseWriter, r *http.Request) error {
	// Revalidate inside the lane. The lane snapshot taken before the before
	// hooks already performed these checks, but repeating them here makes the
	// token state authoritative at the moment of the conditional write: a
	// revocation committed by an earlier lane holder cannot be resurrected.
	current, user, raw, err := s.sessionFromRequest(r.Context(), r)
	if err != nil {
		return err
	}
	replacement, replacementRaw, err := s.newSession(user.ID, s.cfg.SessionDuration)
	if err != nil {
		return err
	}
	replacement.ImpersonatorID = current.ImpersonatorID
	replacement.ImpersonationID = current.ImpersonationID
	replacement, err = s.store.RotateSession(r.Context(), HashToken(raw), replacement)
	if err != nil {
		// ErrReplay means the conditional update found no active row: another
		// lane holder already rotated or revoked the token. The replacement
		// record was never created because rotation is one transaction, so no
		// orphan session exists. Every storage failure maps to the same
		// generic unauthorized destination.
		return publicError(CodeUnauthorized, "Authentication required.", http.StatusUnauthorized, err)
	}
	s.setSessionCookie(w, replacementRaw, replacement.ExpiresAt)
	if hookContext := hookContextFromContext(r.Context()); hookContext != nil {
		hookContext.publishSessionTransition(SessionResult{Session: replacement, User: user})
	}
	writeJSON(w, http.StatusOK, map[string]any{"session": replacement, "user": user})
	return nil
}
