package auth

import (
	"context"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"github.com/descope/go-sdk/descope"
	"github.com/descope/go-sdk/descope/api"
	"github.com/descope/go-sdk/descope/internal/utils"
	"github.com/descope/go-sdk/descope/logger"
	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/lestrrat-go/jwx/v3/jws"
)

const (
	// keySetTTL is how long a successfully fetched key set is used before another scheduled refresh
	keySetTTL = 10 * time.Minute
	// keyFetchCooldown limits demand driven fetches for unknown key ids and retries after a failed fetch
	keyFetchCooldown = 30 * time.Second
	// keyMaxStaleAge is how long a cached key may still validate after it was last served by a successful fetch
	keyMaxStaleAge = time.Hour
)

// keyEntry is a cached key together with the last successful fetch that served it
type keyEntry struct {
	key      jwk.Key
	lastSeen time.Time
}

// keySetSnapshot is an immutable view of the cached keys, swapped atomically
type keySetSnapshot struct {
	keys      map[string]keyEntry
	fetchedAt time.Time // last successful fetch, zero before the first one
}

// refreshCycle is one in-flight key set refresh, shared by every caller that needs its outcome
type refreshCycle struct {
	done chan struct{}
	err  error
}

type Provider struct {
	client         *api.Client
	conf           *AuthParams
	providedKey    jwk.Key
	providedKeyErr error
	providedOnce   sync.Once
	keySet         atomic.Pointer[keySetSnapshot]
	now            func() time.Time
	encryptionKeys map[string]jwk.Key
	holdsMLDSAKey  atomic.Bool

	mu          sync.Mutex    // guards the refresh state below, never held during the HTTP request
	refreshing  *refreshCycle // in-flight refresh, nil when idle
	attemptedAt time.Time     // end of the last fetch attempt, zero before the first one
	attemptFail bool          // whether the last fetch attempt failed, guarded by mu
}

func NewProvider(client *api.Client, conf *AuthParams) *Provider {
	p := &Provider{client: client, conf: conf, now: time.Now}
	p.keySet.Store(&keySetSnapshot{keys: map[string]keyEntry{}})
	return p
}

func (p *Provider) snapshot() *keySetSnapshot {
	return p.keySet.Load()
}

// cachedKey returns the key from the last successfully fetched set, as long as the set is not older
// than keySetTTL and the key itself is still inside the keyMaxStaleAge window
func (p *Provider) cachedKey(kid string) (jwk.Key, bool) {
	snap := p.snapshot()
	now := p.now()
	if snap.fetchedAt.IsZero() || now.Sub(snap.fetchedAt) >= keySetTTL {
		return nil, false
	}
	entry, ok := snap.keys[kid]
	if !ok || now.Sub(entry.lastSeen) >= keyMaxStaleAge {
		return nil, false
	}
	return entry.key, true
}

// usableKey returns a cached key while it is inside the keyMaxStaleAge window, without waiting for any refresh
func (p *Provider) usableKey(kid string) (jwk.Key, bool) {
	entry, ok := p.snapshot().keys[kid]
	if !ok {
		return nil, false
	}
	if stale := p.now().Sub(entry.lastSeen); stale >= keyMaxStaleAge {
		return nil, false
	}
	return entry.key, true
}

func (p *Provider) publicKeyExists() bool {
	return len(p.snapshot().keys) > 0 || p.providedKey != nil
}

func (p *Provider) selectKey(sink jws.KeySink, key jwk.Key, tokenAlg jwa.SignatureAlgorithm) error {
	if usage, _ := key.KeyUsage(); usage != "" && usage != jwk.ForSignature.String() {
		return nil // notest
	}

	if keyAlg, ok := key.Algorithm(); ok && keyAlg.String() != "" {
		alg, ok := jwa.LookupSignatureAlgorithm(keyAlg.String())
		if !ok {
			return descope.ErrPublicKey.WithMessage("Invalid signature algorithm %s", keyAlg.String())
		}
		if alg != tokenAlg {
			return descope.ErrPublicKey.WithMessage("Token algorithm %s does not match key algorithm %s", tokenAlg.String(), alg.String())
		}

		if mk, ok := key.(*mldsaKey); ok {
			sink.Key(alg, mk.publicKey)
			return nil
		}
		sink.Key(alg, key)
		return nil
	}

	return descope.ErrPublicKey.WithMessage("Algorithm in the message does not match") // notest
}

func (p *Provider) requestKeys() error {
	projectID := p.conf.ProjectID
	keysWrapper := map[string][]map[string]any{}
	res, err := p.client.DoGetRequest(context.Background(), path.Join(api.Routes.GetKeysV3(), projectID), &api.HTTPRequest{}, "")
	servesKeySet := err == nil && utils.Unmarshal([]byte(res.BodyStr), &keysWrapper) == nil && keysWrapper["keys"] != nil
	if descope.IsNotFoundError(err) || (err == nil && !servesKeySet) {
		logger.LogDebug("Keys not served on v3, falling back to v2 [%s]", err)
		keysWrapper = map[string][]map[string]any{}
		_, err = p.client.DoGetRequest(context.Background(), path.Join(api.Routes.GetKeys(), projectID), &api.HTTPRequest{ResBodyObj: &keysWrapper}, "")
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	keys := keysWrapper["keys"]
	tempKeySet := map[string]jwk.Key{}
	holdsMLDSAKey := false
	for i := range keys {
		b, err := utils.Marshal(keys[i])
		if err != nil { // notest
			logger.LogDebug("Validate failed to marshal key to bytes [%s]", err)
			continue
		}

		set, err := jwk.Parse([]byte(`{"keys":[`+string(b)+`]}`), jwk.WithStrictKeySetParsing(false))
		if err != nil || set.Len() != 1 { // notest
			logger.LogDebug("Validate failed to parse key [%s]", err)
			continue
		}
		jk, _ := set.Key(0)

		var pk jwk.Key
		if jwk.IsUnsupportedKey(jk) {
			pk, err = parseMLDSAKey(jk)
		} else if jk.KeyType() == jwa.OctetSeq() {
			err = descope.ErrPublicKey.WithMessage("Symmetric key in key set")
		} else {
			pk, err = jk.PublicKey()
		}
		if err != nil {
			logger.LogDebug("Validate failed to parse public key [%s]", err)
			continue
		}

		kid, _ := pk.KeyID()
		tempKeySet[kid] = pk
		if _, ok := pk.(*mldsaKey); ok {
			holdsMLDSAKey = true
		}
	}

	if len(tempKeySet) == 0 {
		// an empty or fully unparsable response is a failed refresh: keep the keys already served
		return descope.ErrPublicKey.WithMessage("No public keys in key set response")
	}

	logger.LogDebug("Refresh keys set with %d key(s)", len(tempKeySet))
	now := p.now()
	previous := p.snapshot()
	entries := make(map[string]keyEntry, len(tempKeySet))
	for kid, key := range tempKeySet {
		entries[kid] = keyEntry{key: key, lastSeen: now}
	}
	// a key dropped from the served set keeps validating until keyMaxStaleAge after it was last served
	for kid, entry := range previous.keys {
		if _, ok := entries[kid]; ok {
			continue
		}
		if now.Sub(entry.lastSeen) < keyMaxStaleAge {
			entries[kid] = entry
		}
	}
	p.keySet.Store(&keySetSnapshot{keys: entries, fetchedAt: now})
	p.holdsMLDSAKey.Store(holdsMLDSAKey)
	return nil
}

func (p *Provider) HoldsMLDSAKey() bool {
	return p.holdsMLDSAKey.Load()
}

func (p *Provider) providedPublicKey() (jwk.Key, error) {
	p.providedOnce.Do(func() {
		if p.conf.PublicKey == "" {
			return
		}
		jk, err := jwk.ParseKey([]byte(p.conf.PublicKey))
		if err != nil {
			logger.LogDebug("Unable to parse key")
			p.providedKeyErr = err
			return
		}
		p.providedKey, _ = jk.PublicKey()
	})
	return p.providedKey, p.providedKeyErr
}

// pullAllowedLocked reports whether a demand driven fetch for an unknown key id may start now
func (p *Provider) pullAllowedLocked(now time.Time) bool {
	if p.attemptFail {
		return now.Sub(p.attemptedAt) >= keyFetchCooldown
	}
	// A zero fetchedAt (nothing fetched yet) is always allowed.
	return now.Sub(p.snapshot().fetchedAt) >= keyFetchCooldown
}

func (p *Provider) startRefreshLocked() *refreshCycle {
	c := &refreshCycle{done: make(chan struct{})}
	p.refreshing = c
	go p.runRefresh(c)
	return c
}

func (p *Provider) runRefresh(c *refreshCycle) {
	err := p.requestKeys()
	p.mu.Lock()
	p.attemptedAt = p.now()
	p.attemptFail = err != nil
	p.refreshing = nil
	p.mu.Unlock()
	c.err = err
	if err != nil {
		logger.LogError("Failed to retrieve public keys from API", err)
	}
	close(c.done)
}

// refreshInBackground starts a refresh for a caller that was served a key past keySetTTL, without
// waiting for it. Verification keeps serving cached keys meanwhile.
func (p *Provider) refreshInBackground() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.refreshing != nil {
		return
	}
	// the caller already saw a key past keySetTTL, so a refresh is due unless the last attempt
	// failed inside its cooldown
	if p.attemptFail && p.now().Sub(p.attemptedAt) < keyFetchCooldown {
		return
	}
	p.startRefreshLocked()
}

// awaitRefresh joins an in-flight refresh or starts one, and returns its outcome. Only callers that
// have no usable cached key take this path, so they do not slow down cached verification.
func (p *Provider) awaitRefresh() error {
	p.mu.Lock()
	c := p.refreshing
	if c == nil {
		if !p.pullAllowedLocked(p.now()) {
			p.mu.Unlock()
			return nil
		}
		c = p.startRefreshLocked()
	}
	p.mu.Unlock()
	<-c.done
	return c.err
}

func (p *Provider) findKey(kid string) (jwk.Key, error) {
	key, err := p.providedPublicKey()
	if err != nil {
		return nil, err
	}
	if key != nil {
		if providedKid, _ := key.KeyID(); providedKid == kid {
			return key, nil
		}
		err = descope.ErrPublicKey.WithMessage("Provided public key does not match required public key")
		logger.LogInfo("Provided public key does not match required public key")
		return nil, err
	}

	// a freshly cached key is served directly; a key past keySetTTL but inside keyMaxStaleAge is served
	// as well, while a refresh for the newer set runs in the background without blocking the caller
	if key, ok := p.cachedKey(kid); ok {
		return key, nil
	}
	if key, ok := p.usableKey(kid); ok {
		p.refreshInBackground()
		return key, nil
	}

	// no key inside its window: verification needs the outcome of a refresh, so join the in-flight
	// one or start it. This is the only path that waits, and it already has nothing cached to serve.
	err = p.awaitRefresh()
	if key, ok := p.usableKey(kid); ok {
		return key, nil
	}
	if err != nil {
		return nil, descope.ErrPublicKey.WithMessage("Failed to refresh public keys: %s", err.Error())
	}
	logger.LogInfo("Required public key does not exist in key set (key set size [%d])", len(p.snapshot().keys))
	return nil, descope.ErrPublicKey.WithMessage("Required public key does not exist in key set")
}

func (p *Provider) FetchKeys(_ context.Context, sink jws.KeySink, sig *jws.Signature, _ *jws.Message) error {
	wantedKid, _ := sig.ProtectedHeaders().KeyID()
	tokenAlg, _ := sig.ProtectedHeaders().Algorithm()
	v, ok := p.cachedKey(wantedKid)
	if !ok {
		logger.LogDebug("Key was not found, looking for key id [%s]", wantedKid)
		if key, err := p.findKey(wantedKid); key != nil {
			v = key
		} else {
			return err
		}
	}
	return p.selectKey(sink, v, tokenAlg)
}
