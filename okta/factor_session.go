package okta

import (
	"context"
	"fmt"

	"github.com/okta/okta-sdk-golang/v2/okta"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// factorSessionCacheKey is the ConnectionCache key for the v2 Okta client used
// by okta_factor. It is separate from the shared "OktaSession" key used by the
// other tables so a cancelled or rate-limited factor listing can invalidate
// only its own session.
const factorSessionCacheKey = "OktaSessionFactors"

// factorScopes are the OAuth scopes requested for private-key authentication;
// factor reads only need the factors scope but the full read set matches the
// rest of the plugin.
var factorScopes = []string{
	"okta.users.read",
	"okta.groups.read",
	"okta.roles.read",
	"okta.apps.read",
	"okta.policies.read",
	"okta.authorizationServers.read",
	"okta.trustedOrigins.read",
	"okta.factors.read",
}

// connectFactorClient returns the cached v2 Okta client for this connection,
// creating and caching one on first use. The client is built with the SDK's
// HTTP response cache disabled so every page and every rate-limit retry is a
// genuine request and a cancelled/failed exchange cannot leave a cached
// partial response behind.
func connectFactorClient(ctx context.Context, d *plugin.QueryData) (*okta.Client, error) {
	if d != nil && d.ConnectionCache != nil {
		if cached, ok := d.ConnectionCache.Get(ctx, factorSessionCacheKey); ok {
			if client, ok := cached.(*okta.Client); ok && client != nil {
				return client, nil
			}
			// Unexpected cached value (e.g. a partially initialised session):
			// discard it and rebuild.
			d.ConnectionCache.Delete(context.Background(), factorSessionCacheKey)
		}
	}

	client, err := newFactorOktaClient(d)
	if err != nil {
		return nil, err
	}

	if d != nil && d.ConnectionCache != nil {
		// Store with a background context: the triggering query context may
		// already be cancelled or be cancelled moments later, and cache
		// persistence must not be tied to it. ConnectionCache.Set waits for
		// the underlying ristretto buffer, so the value is visible on return.
		_ = d.ConnectionCache.Set(context.Background(), factorSessionCacheKey, client)
		releaseFactorSessionOnCancel(ctx, d, client)
	}

	return client, nil
}

// newFactorOktaClient constructs the factor v2 client from the connection
// configuration / environment, applying the configured request timeout and
// rate-limit retry policy. Construction uses a detached background context so
// the session is never bound to the lifetime of one query.
func newFactorOktaClient(d *plugin.QueryData) (*okta.Client, error) {
	domain, token, clientID, privateKey, requestTimeout, maxBackoff, maxRetries, err := getOktaConfigValues(d)
	if err != nil {
		return nil, fmt.Errorf("error in retrieving config or environment values: %w", err)
	}

	baseOpts := []okta.ConfigSetter{
		okta.WithCache(false),
		okta.WithRequestTimeout(requestTimeout),
		okta.WithRateLimitMaxRetries(maxRetries),
		okta.WithRateLimitMaxBackOff(maxBackoff),
	}

	switch {
	case domain != "" && token != "":
		opts := append(baseOpts,
			okta.WithOrgUrl(domain),
			okta.WithToken(token),
		)
		_, client, err := okta.NewClient(context.Background(), opts...)
		if err != nil {
			return nil, err
		}
		return client, nil

	case domain != "" && clientID != "" && privateKey != "":
		opts := append(baseOpts,
			okta.WithOrgUrl(domain),
			okta.WithAuthorizationMode("PrivateKey"),
			okta.WithClientId(clientID),
			okta.WithPrivateKey(privateKey),
			okta.WithScopes(factorScopes),
		)
		_, client, err := okta.NewClient(context.Background(), opts...)
		if err != nil {
			return nil, err
		}
		return client, nil

	default:
		// Fall back to the Okta SDK defaults: okta.yaml, environment variables
		// and the built-in config chain.
		_, client, err := okta.NewClient(context.Background(), baseOpts...)
		if err != nil {
			return nil, err
		}
		return client, nil
	}
}

// releaseFactorSessionOnCancel evicts the cached session as soon as the query
// context is cancelled (manual cancellation or timeout). Eviction is
// immediate (well inside the 2-second recovery budget) and only removes the
// session if it is still the exact client this query created; a newer session
// created by a concurrent query is left untouched.
func releaseFactorSessionOnCancel(ctx context.Context, d *plugin.QueryData, client *okta.Client) {
	if ctx == nil || ctx.Done() == nil || d == nil || d.ConnectionCache == nil || client == nil {
		return
	}
	go func() {
		<-ctx.Done()
		evictFactorSession(d, client)
	}()
}

// evictFactorSession removes the factor session from the connection cache when
// the cached value is still the given client. It is safe to call from error
// paths and cancellation watchers.
func evictFactorSession(d *plugin.QueryData, client *okta.Client) {
	if d == nil || d.ConnectionCache == nil || client == nil {
		return
	}
	bg := context.Background()
	cached, ok := d.ConnectionCache.Get(bg, factorSessionCacheKey)
	if !ok {
		return
	}
	current, ok := cached.(*okta.Client)
	if !ok || current != client {
		return
	}
	d.ConnectionCache.Delete(bg, factorSessionCacheKey)
}
