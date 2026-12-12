//go:build !agentonly

package passlet

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const InvitationLifetime = 10 * time.Minute

type pairedAgent struct {
	Name      string `json:"name"`
	PublicKey string `json:"public_key"`
}
type pairingState struct {
	Agents     map[string]pairedAgent `json:"agents"`
	Revoked    map[string]bool        `json:"revoked,omitempty"`
	Invitation string                 `json:"invitation,omitempty"`
	Expires    time.Time              `json:"expires,omitempty"`
}

// A process lock also serializes the CLI's invitation/revocation with service approvals.
func withPairingState(update bool, fn func(*pairingState) error) error {
	dir := StateDir()
	if err := PrivateDir(dir); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "pairing.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil { // coverage-ignore: Requires an OS locking failure on the successfully opened private regular file.
		return err
	}
	defer func() { _ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN) }()
	path := filepath.Join(dir, "pairings.json")
	s := pairingState{Agents: map[string]pairedAgent{}}
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if err == nil && (len(data) > 1024*1024 || strictJSON(data, &s) != nil || s.Agents == nil) {
		return errors.New("invalid saved pairings")
	}
	if err := fn(&s); err != nil {
		return err
	}
	if !update {
		return nil
	}
	data, _ = json.Marshal(s)
	return writePairingKey(path, append(data, '\n'), true)
}

func CreateInvitation() (string, error) {
	private, err := LoadOrCreatePairingKey(filepath.Join(StateDir(), "approver.pem"), filepath.Join(StateDir(), "approver.pub"))
	if err != nil {
		return "", err
	}
	secret := make([]byte, 32)
	_, _ = rand.Read(secret)
	hash := sha256.Sum256(secret)
	err = withPairingState(true, func(s *pairingState) error {
		s.Invitation = hex.EncodeToString(hash[:])
		s.Expires = time.Now().Add(InvitationLifetime)
		return nil
	})
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(private.Public().(ed25519.PublicKey)) + "." + base64.RawURLEncoding.EncodeToString(secret), nil
}

func PairingAgents() (map[string]string, error) {
	agents := map[string]string{}
	err := withPairingState(false, func(s *pairingState) error {
		for id, a := range s.Agents {
			agents[id] = a.Name
		}
		return nil
	})
	return agents, err
}

func RevokeAgent(name string) error {
	return withPairingState(true, func(s *pairingState) error {
		for id, a := range s.Agents {
			if a.Name == name {
				if s.Revoked == nil {
					s.Revoked = map[string]bool{}
				}
				s.Revoked[id] = true
				delete(s.Agents, id)
				return nil
			}
		}
		return errors.New("no paired Agent with that name")
	})
}

func (p *Pairing) enroll(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != "POST" || r.Header.Get("Origin") != "" {
		apiError(w, 400, "invalid pairing request")
		return
	}
	key, err := peerKey(*r.TLS)
	if err != nil {
		apiError(w, 403, "invalid Agent identity")
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2048))
	var req enrollmentRequest
	if err != nil || strictJSON(data, &req) != nil || req.Name == "" || len(req.Name) > 100 || req.Name != safeLabel(req.Name) || strings.TrimSpace(req.Name) != req.Name {
		apiError(w, 400, "invalid pairing request")
		return
	}
	secret, err := base64.RawURLEncoding.DecodeString(req.Secret)
	if err != nil || len(secret) != 32 {
		apiError(w, 403, "invalid or expired pairing code")
		return
	}
	hash := sha256.Sum256(secret)
	// Validate without consuming: a denied, timed out, or disconnected pairing
	// keeps the code usable until a pairing actually succeeds or the 10-minute
	// invitation expires.
	if err := p.validateInvitation(hash[:]); err != nil {
		apiError(w, 403, "invalid or expired pairing code")
		return
	}
	_ = http.NewResponseController(w).SetReadDeadline(time.Time{})
	// Queue behind any in-progress human confirmation. The invitation is not
	// consumed while waiting, so a disconnect or a queue timeout leaves the code
	// valid for another attempt.
	var ctx context.Context
	if p.gate != nil {
		gateCtx, cancel, err := p.gate.Acquire(r.Context(), QueueTimeout)
		if err != nil {
			apiError(w, terminalStatus(err), terminalError(err))
			return
		}
		defer p.gate.Release()
		defer cancel()
		ctx = gateCtx
	} else {
		gateCtx, cancel := context.WithCancel(r.Context())
		defer cancel()
		ctx = gateCtx
	}
	confirmCtx, confirmCancel := context.WithTimeout(ctx, ServerDeadline)
	defer confirmCancel()
	// Re-validate after taking the gate. A concurrent submission may already
	// have spent this invitation; that loser must fail here without ever raising
	// a confirmation prompt, so only one human confirmation happens per code.
	if err := p.validateInvitation(hash[:]); err != nil {
		apiError(w, 403, "invalid or expired pairing code")
		return
	}
	prompt := fmt.Sprintf("pair Agent %s.\n\nOnly approve if you started this pairing", req.Name)
	if err := p.confirm(confirmCtx, prompt); err != nil {
		if errors.Is(context.Cause(confirmCtx), ErrApproverStopping) {
			apiError(w, 503, "approver_stopping")
			return
		}
		apiError(w, 403, "pairing was not approved; create a new pairing code")
		return
	}
	if confirmCtx.Err() != nil {
		apiError(w, http.StatusRequestTimeout, "pairing cancelled")
		return
	}
	// Consume the invitation and persist the Agent in one locked transaction.
	// Concurrent submissions of the same code serialize here: the first one to
	// save wins, every other attempt fails because the invitation is gone.
	err = withPairingState(true, func(s *pairingState) error {
		if !time.Now().Before(s.Expires) || subtle.ConstantTimeCompare([]byte(s.Invitation), []byte(hex.EncodeToString(hash[:]))) != 1 {
			return errors.New("invalid or expired pairing code")
		}
		for id, a := range s.Agents {
			if a.Name == req.Name && id != keyID(key) {
				return errors.New("agent name already paired; revoke it before replacing it")
			}
		}
		delete(s.Revoked, keyID(key))
		s.Agents[keyID(key)] = pairedAgent{Name: req.Name, PublicKey: base64.RawURLEncoding.EncodeToString(key)}
		s.Invitation = ""
		s.Expires = time.Time{}
		return nil
	})
	if err != nil {
		apiError(w, 409, "could not save pairing; check for an existing Agent with that name")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"paired":true}`)
}

func (p *Pairing) validateInvitation(hash []byte) error {
	return withPairingState(false, func(s *pairingState) error {
		if !time.Now().Before(s.Expires) || subtle.ConstantTimeCompare([]byte(s.Invitation), []byte(hex.EncodeToString(hash))) != 1 {
			return errors.New("invalid or expired pairing code")
		}
		return nil
	})
}

func PairLocalAgent() error {
	name, err := localAgentName()
	if err != nil { // coverage-ignore: Requires OS account or hostname lookup failure.
		return err
	}
	agent, err := LoadOrCreatePairingKey(filepath.Join(StateDir(), "agent.pem"), filepath.Join(StateDir(), "agent.pub"))
	if err != nil {
		return err
	}
	approver, err := LoadOrCreatePairingKey(filepath.Join(StateDir(), "approver.pem"), filepath.Join(StateDir(), "approver.pub"))
	if err != nil {
		return err
	}
	key := agent.Public().(ed25519.PublicKey)
	if err := withPairingState(true, func(s *pairingState) error {
		if s.Revoked[keyID(key)] {
			return errors.New("local Agent was revoked; pair it explicitly with `passlet approver pair` and `passlet pair`")
		}
		for id, a := range s.Agents {
			if a.Name == name && id != keyID(key) {
				return errors.New("local Agent name already paired; revoke it before replacing it")
			}
		}
		s.Agents[keyID(key)] = pairedAgent{Name: name, PublicKey: base64.RawURLEncoding.EncodeToString(key)}
		return nil
	}); err != nil {
		return err
	}
	data, _ := json.Marshal(savedConnection{Endpoint: "unix://" + DefaultSocket(), Approver: base64.RawURLEncoding.EncodeToString(approver.Public().(ed25519.PublicKey))})
	return writePairingKey(connectionPath(), append(data, '\n'), true)
}

func (p *Pairing) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil {
			apiError(w, 403, "agent_authentication_required")
			return
		}
		key, err := peerKey(*r.TLS)
		if err != nil {
			apiError(w, 403, "agent_authentication_failed")
			return
		}
		if p.confirm != nil && r.URL.Path == "/v1/pair" {
			p.enroll(w, r)
			return
		}
		agents := p.agents
		if p.confirm != nil {
			agents, err = PairingAgents()
			if err != nil {
				apiError(w, 503, "pairing state unavailable")
				return
			}
		}
		agent, ok := agents[keyID(key)]
		if !ok {
			apiError(w, 403, "agent_not_trusted")
			return
		}
		caller := Caller{Transport: "paired", Name: agent, KeyID: keyID(key)}
		ctx := context.WithValue(r.Context(), callerKey{}, caller)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
