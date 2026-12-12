// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package authentication

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	gooidc "github.com/coreos/go-oidc/v3/oidc"
	authenticationv1alpha1 "github.com/gardener/oidc-webhook-authenticator/apis/authentication/v1alpha1"
	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-logr/logr"
	"golang.org/x/time/rate"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apiserver/pkg/apis/apiserver"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"
	"k8s.io/apiserver/plugin/pkg/authenticator/token/oidc"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// transientFailureRetryInterval bounds the time between retries when an
// identity provider is temporarily unreachable or returns an invalid
// response. It must be small enough for a recovered provider to become
// effective again within 30 seconds (at most three retries).
const transientFailureRetryInterval = 10 * time.Second

// OpenIDConnectReconciler reconciles an OpenIDConnect object
type OpenIDConnectReconciler struct {
	client.Client
	Log    logr.Logger
	Scheme *runtime.Scheme
	*unionAuthTokenHandler
	ResyncPeriod time.Duration
}

// +kubebuilder:rbac:groups=authentication.gardener.cloud,resources=openidconnects,verbs=get;list;watch

// IsReady reports whether the initial registration load has completed. It is
// used by the /readyz endpoint.
func (r *OpenIDConnectReconciler) IsReady() (bool, error) {
	if r.unionAuthTokenHandler == nil || r.readiness == nil {
		return false, fmt.Errorf("reconciler is not initialized")
	}
	return r.readiness.IsReady()
}

// MarkShuttingDown flips readiness to false as soon as the termination signal
// is received so that no new traffic is routed to the process while in-flight
// token reviews are drained.
func (r *OpenIDConnectReconciler) MarkShuttingDown() {
	if r.unionAuthTokenHandler != nil && r.readiness != nil {
		r.readiness.markShuttingDown()
	}
}

// Reconcile reconciles an OIDC object and registers the corresponding authenticator.
func (r *OpenIDConnectReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	log := r.Log.WithValues("openidconnect", req.Name)

	log.Info("Reconciling")
	defer func() {
		r.reconciliationFinished(req.NamespacedName)
		log.Info("Reconcile finished", "requeueAfter", result.RequeueAfter, "error", err)
	}()

	config := &authenticationv1alpha1.OpenIDConnect{}
	err = r.Get(ctx, req.NamespacedName, config)
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("not found - removing OIDC authenticator handler from store")

			r.deleteHandler(req.Name)

			return reconcile.Result{}, nil
		}
		return reconcile.Result{}, err
	}

	if config.DeletionTimestamp != nil {
		log.Info("deletion timestamp present - removing OIDC authenticator handler from store")

		r.deleteHandler(req.Name)

		return reconcile.Result{}, nil
	}

	algs := make([]string, 0, len(config.Spec.SupportedSigningAlgs))

	for _, alg := range config.Spec.SupportedSigningAlgs {
		algs = append(algs, string(alg))
	}

	var caBundle dynamiccertificates.CAContentProvider
	if config.Spec.CABundle != nil {
		caBundle, err = dynamiccertificates.NewStaticCAContent("CABundle", config.Spec.CABundle)
		if err != nil {
			log.Error(err, "Invalid CABundle")

			r.deleteHandler(req.Name)

			return reconcile.Result{}, nil
		}
	}

	var keySet gooidc.KeySet
	if len(config.Spec.JWKS.Keys) != 0 {
		keySet, err = newStaticKeySet(config.Spec.JWKS.Keys, algs)
		if err != nil {
			log.Error(err, "Invalid static JWKS KeySet")

			r.deleteHandler(req.Name)

			// can't do anything until spec is changed
			return reconcile.Result{}, nil
		}
	} else {
		// On a periodic resync of an already healthy registration there is no
		// need to perform discovery again: the existing RemoteKeySet keeps
		// refreshing the JWKS in the background and tolerates temporary
		// provider outages by keeping its last successfully fetched keys.
		// Rebuilding it would discard that cache and, while the provider is
		// unreachable, force us onto the error path below.
		if info, issuerURL, ok := r.getHandler(req.Name); ok &&
			issuerURL == config.Spec.IssuerURL &&
			info.generation == config.Generation &&
			info.remoteKeySet != nil {
			log.V(1).Info("keeping last successfully registered authenticator on periodic resync")
			return reconcile.Result{RequeueAfter: r.ResyncPeriod}, nil
		}

		// retrieve the JWKS keySet from the jwksURL endpoint
		var discoveredKeySet *gooidc.RemoteKeySet
		discoveredKeySet, _, err = remoteKeySet(ctx, r.log, config.Spec.IssuerURL, config.Spec.CABundle)
		if err != nil {
			// The identity provider is temporarily unreachable or returned an
			// invalid response. Keep authenticating with the last
			// successfully registered configuration instead of dropping the
			// identity, and retry shortly so recovery takes effect within 30s.
			if info, issuerURL, ok := r.getHandler(req.Name); ok && issuerURL == config.Spec.IssuerURL && info != nil {
				log.Error(err, "unable to refresh remote JWKS KeySet, keeping last successfully registered authenticator")
				return reconcile.Result{RequeueAfter: transientFailureRetryInterval}, nil
			}

			log.Error(err, "Invalid remote JWKS KeySet and no previously registered authenticator available")
			return reconcile.Result{RequeueAfter: transientFailureRetryInterval}, nil
		}
		keySet = discoveredKeySet
	}

	var (
		groupsPrefix   string
		usernamePrefix string
	)

	if config.Spec.GroupsPrefix != nil && len(*config.Spec.GroupsPrefix) > 0 {
		if *config.Spec.GroupsPrefix != authenticationv1alpha1.ClaimPrefixingDisabled {
			groupsPrefix = *config.Spec.GroupsPrefix
		}
	} else {
		groupsPrefix = config.Name + "/"
	}
	if config.Spec.UsernamePrefix != nil && len(*config.Spec.UsernamePrefix) > 0 {
		if *config.Spec.UsernamePrefix != authenticationv1alpha1.ClaimPrefixingDisabled {
			usernamePrefix = *config.Spec.UsernamePrefix
		}
	} else {
		usernamePrefix = config.Name + "/"
	}

	// If audiences are not set, use the client ID as the audience.
	// TODO(theoddora): remove this logic in a future release when ClientID field is removed and already existing OIDCs have migrated to use Audienece.
	audiences := config.Spec.Audiences
	if len(audiences) == 0 {
		if config.Spec.ClientID != "" {
			audiences = []string{config.Spec.ClientID}
		} else {
			return reconcile.Result{}, fmt.Errorf("OIDC config %s must specify at least one audience or a clientID", req.Name)
		}
	}

	jwtAuthenticator := apiserver.JWTAuthenticator{
		Issuer: apiserver.Issuer{
			// TODO(theoddora): Make the Audiences field required in a future release when ClientID is removed.
			AudienceMatchPolicy: apiserver.AudienceMatchPolicyMatchAny,
			Audiences:           audiences,
			URL:                 config.Spec.IssuerURL,
		},
	}

	if config.Spec.UsernameClaim != nil {
		jwtAuthenticator.ClaimMappings.Username = apiserver.PrefixedClaimOrExpression{
			Prefix: &usernamePrefix,
			Claim:  *config.Spec.UsernameClaim,
		}
	}

	if config.Spec.GroupsClaim != nil {
		jwtAuthenticator.ClaimMappings.Groups = apiserver.PrefixedClaimOrExpression{
			Prefix: &groupsPrefix,
			Claim:  *config.Spec.GroupsClaim,
		}
	}

	if len(config.Spec.RequiredClaims) > 0 {
		claimValidationRules := make([]apiserver.ClaimValidationRule, 0, len(config.Spec.RequiredClaims))
		for claim, value := range config.Spec.RequiredClaims {
			claimValidationRules = append(claimValidationRules, apiserver.ClaimValidationRule{
				Claim:         claim,
				RequiredValue: value,
			})
		}
		jwtAuthenticator.ClaimValidationRules = claimValidationRules
	}

	opts := oidc.Options{
		JWTAuthenticator:     jwtAuthenticator,
		KeySet:               keySet,
		SupportedSigningAlgs: algs,
		CAContentProvider:    caBundle,
	}

	auth, err := oidc.New(ctx, opts)
	if err != nil {
		// Building the authenticator from a freshly discovered configuration
		// failed. When a previous complete version for the same issuer
		// exists, keep serving it instead of dropping the identity and retry
		// shortly so a recovered provider becomes effective within 30s.
		if info, issuerURL, ok := r.getHandler(req.Name); ok && issuerURL == config.Spec.IssuerURL && info != nil {
			log.Error(err, "unable to build OIDC authenticator, keeping last successfully registered authenticator")
			return reconcile.Result{RequeueAfter: transientFailureRetryInterval}, nil
		}

		log.Error(err, "Invalid OIDC authenticator, removing it from store")

		r.deleteHandler(req.Name)

		return reconcile.Result{RequeueAfter: transientFailureRetryInterval}, nil
	}

	info := &authenticatorInfo{
		Token:                   auth,
		name:                    req.Name,
		uid:                     config.UID,
		generation:              config.Generation,
		maxTokenValiditySeconds: config.Spec.MaxTokenExpirationSeconds,
		extraClaims:             config.Spec.ExtraClaims,
	}
	if rks, ok := keySet.(*gooidc.RemoteKeySet); ok {
		info.remoteKeySet = rks
	}

	r.registerHandler(config.Spec.IssuerURL, req.Name, info)

	return ctrl.Result{RequeueAfter: r.ResyncPeriod}, nil
}

// SetupWithManager specifies how the controller is built to watch custom resources of kind OpenIDConnect
func (r *OpenIDConnectReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.unionAuthTokenHandler == nil {
		r.unionAuthTokenHandler = NewUnionAuthTokenHandler()
	}

	if err := r.readiness.SetupWithManager(mgr); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&authenticationv1alpha1.OpenIDConnect{}).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: 50,
			RateLimiter: workqueue.NewTypedMaxOfRateLimiter(
				workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](5*time.Second, time.Minute),
				&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(10), 100)},
			),
		}).
		WithEventFilter(predicate.GenerationChangedPredicate{}).
		Complete(r)
}

type providerJSON struct {
	Issuer      string   `json:"issuer"`
	AuthURL     string   `json:"authorization_endpoint"`
	TokenURL    string   `json:"token_endpoint"`
	JWKSURL     string   `json:"jwks_uri"`
	UserInfoURL string   `json:"userinfo_endpoint"`
	Algorithms  []string `json:"id_token_signing_alg_values_supported"`
}

// staticKeySet implements gooidc.KeySet.
type staticKeySet struct {
	keys                []jose.JSONWebKey
	signatureAlgorithms []jose.SignatureAlgorithm
}

// VerifySignature validates the signature of the JWT using static JWKs and returns the payload.
func (s staticKeySet) VerifySignature(_ context.Context, jwt string) (payload []byte, err error) {
	jws, err := jose.ParseSigned(jwt, s.signatureAlgorithms)
	if err != nil {
		return nil, err
	}
	if len(jws.Signatures) == 0 {
		return nil, fmt.Errorf("jwt contained no signatures")
	}
	kid := jws.Signatures[0].Header.KeyID

	// The "kid" header is optional, see https://www.rfc-editor.org/rfc/rfc7515#section-4.1.4.
	// If it is not set, try all keys, the same way the remote key set does.
	for _, key := range s.keys {
		if kid == "" || key.KeyID == kid {
			if payload, err = jws.Verify(key); err == nil {
				return payload, nil
			}
		}
	}
	if err != nil {
		return nil, err
	}

	return nil, fmt.Errorf("no keys matches jwk keyid")
}

// remoteKeySet uses HTTP GET to discover the JWKs URL of the issuer
// and returns a KeySet that can validate JSON web tokens by fetching
// JSON web token sets hosted at that remote URL.
//
// The returned http.Client is the client used for discovery; the
// RemoteKeySet uses the same transport configuration for its background JWKS
// refreshes.
func remoteKeySet(ctx context.Context, log logr.Logger, issuer string, cabundle []byte) (*gooidc.RemoteKeySet, *http.Client, error) {
	wellKnown := strings.TrimSuffix(issuer, "/") + "/.well-known/openid-configuration"

	var caCertPool *x509.CertPool
	if cabundle != nil {
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(cabundle)
		caCertPool = pool
	} else {
		pool, err := x509.SystemCertPool()
		if err != nil {
			return nil, nil, err
		}
		caCertPool = pool
	}

	tr := net.SetTransportDefaults(&http.Transport{
		TLSClientConfig: &tls.Config{
			RootCAs:    caCertPool,
			MinVersion: tls.VersionTLS12,
		},
	})

	client := &http.Client{Transport: tr, Timeout: 15 * time.Second}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wellKnown, nil)
	if err != nil {
		return nil, nil, err
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			log.Error(err, "failed closing response body")
		}
	}()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to read response body: %v", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("%s: %s", resp.Status, body)
	}

	var p providerJSON
	err = unmarshalResp(resp, body, &p)
	if err != nil {
		return nil, nil, fmt.Errorf("oidc: failed to decode provider discovery object: %v", err)
	}

	if p.Issuer != issuer {
		return nil, nil, fmt.Errorf("oidc: issuer did not match the issuer returned by provider, expected %q got %q", issuer, p.Issuer)
	}

	neverCanceledContext := gooidc.ClientContext(ctx, client)
	return gooidc.NewRemoteKeySet(neverCanceledContext, p.JWKSURL), client, nil
}

// newStaticKeySet returns a KeySet that can validate JSON web tokens.
func newStaticKeySet(jwks []byte, algs []string) (gooidc.KeySet, error) {
	pubKeys, err := loadKey(jwks)
	if err != nil {
		return nil, err
	}

	signatureAlgorithms := make([]jose.SignatureAlgorithm, 0, len(algs))
	for _, a := range algs {
		signatureAlgorithms = append(signatureAlgorithms, jose.SignatureAlgorithm(a))
	}
	return &staticKeySet{keys: pubKeys, signatureAlgorithms: signatureAlgorithms}, nil
}

func unmarshalResp(r *http.Response, body []byte, v any) error {
	err := json.Unmarshal(body, &v)
	if err == nil {
		return nil
	}
	ct := r.Header.Get("Content-Type")
	mediaType, _, parseErr := mime.ParseMediaType(ct)
	if parseErr == nil && mediaType == "application/json" {
		return fmt.Errorf("got Content-Type = application/json, but could not unmarshal as JSON: %v", err)
	}
	return fmt.Errorf("expected Content-Type = application/json, got %q: %v", ct, err)
}

// loadKey parses the jwks key Set, and returns the available keys.
func loadKey(jwks []byte) ([]jose.JSONWebKey, error) {
	keySet := jose.JSONWebKeySet{}

	err := json.Unmarshal(jwks, &keySet)
	if err != nil {
		return nil, err
	}

	return keySet.Keys, nil
}
