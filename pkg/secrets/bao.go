package secrets

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	bao "github.com/openbao/openbao/api/v2"
)

// BaoSecretStore maps the SecretStore contract onto a KV v2 secrets engine
// exposed by either OpenBao or HashiCorp Vault. The two products share the
// same API and client library; the BAO_* environment variables take
// precedence over the VAULT_* forms (the openbao client already implements
// that precedence).
type BaoSecretStore struct {
	client     *bao.Client
	httpClient *http.Client
	kv         *bao.KVv2
	mount      string
	prefix     string
}

// credentialField is the KV data field holding the credential document, per
// the magellan secrets contract.
const credentialField = "value"

// envOr returns the BAO_-prefixed variable when set (even blank), otherwise
// the VAULT_-prefixed one.
func envOr(baoName, vaultName string) string {
	if v, ok := os.LookupEnv(baoName); ok {
		return v
	}
	return os.Getenv(vaultName)
}

// NewBaoSecretStore configures a KV v2 client from the environment. Required
// connection inputs:
//
//   - BAO_ADDR (or VAULT_ADDR): the server URL.
//   - BAO_TOKEN (or VAULT_TOKEN), or BAO_ROLE_ID+BAO_SECRET_ID for AppRole.
//
// Optional: BAO_MOUNT (default "magellan"), BAO_PREFIX, BAO_CACERT,
// BAO_MAX_RETRIES, BAO_LOGIN_PATH.
func NewBaoSecretStore(cfg StoreConfig) (*BaoSecretStore, error) {
	addr := envOr("BAO_ADDR", "VAULT_ADDR")
	token := envOr("BAO_TOKEN", "VAULT_TOKEN")
	roleID := envOr("BAO_ROLE_ID", "VAULT_ROLE_ID")
	secretID := envOr("BAO_SECRET_ID", "VAULT_SECRET_ID")
	if addr == "" {
		return nil, fmt.Errorf("no credentials for OpenBao/Vault: set BAO_ADDR and BAO_TOKEN or BAO_ROLE_ID/BAO_SECRET_ID")
	}
	if token == "" && (roleID == "" || secretID == "") {
		return nil, fmt.Errorf("no credentials for OpenBao/Vault: set BAO_TOKEN or BAO_ROLE_ID plus BAO_SECRET_ID")
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.InsecureTLS {
		transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true} //nolint:gosec // lab-only escape hatch, mirroring the local flag
	}
	if caPath := firstNonEmpty(envOr("BAO_CACERT", "VAULT_CACERT"), cfg.CACert); caPath != "" {
		pem, err := os.ReadFile(caPath)
		if err != nil {
			return nil, fmt.Errorf("read secret-manager CA bundle %q: %w", caPath, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("failed to parse secret-manager CA bundle %q", caPath)
		}
		if transport.TLSClientConfig == nil {
			transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		transport.TLSClientConfig.RootCAs = pool
	}

	httpClient := &http.Client{Transport: transport, Timeout: 30 * time.Second}
	clientCfg := bao.DefaultConfig()
	clientCfg.Address = addr
	clientCfg.HttpClient = httpClient
	if max := envOr("BAO_MAX_RETRIES", "VAULT_MAX_RETRIES"); max != "" {
		clientCfg.MaxRetries = parseIntOr(max, clientCfg.MaxRetries)
	}

	client, err := bao.NewClient(clientCfg)
	if err != nil {
		return nil, fmt.Errorf("connect to OpenBao/Vault: %w", err)
	}
	if token != "" {
		client.SetToken(token)
	} else {
		if err := approleLogin(client, roleID, secretID,
			envOr("BAO_LOGIN_PATH", "VAULT_LOGIN_PATH")); err != nil {
			return nil, err
		}
	}

	mount := envOr("BAO_MOUNT", "VAULT_MOUNT")
	if mount == "" {
		mount = "magellan"
	}
	return &BaoSecretStore{
		client:     client,
		httpClient: httpClient,
		kv:         client.KVv2(mount),
		mount:      mount,
		prefix:     strings.Trim(envOr("BAO_PREFIX", "VAULT_PREFIX"), "/"),
	}, nil
}

// approleLogin exchanges an AppRole role/secret ID for a token and installs it
// on the client.
func approleLogin(client *bao.Client, roleID, secretID, loginPath string) error {
	if loginPath == "" {
		loginPath = "auth/approle/login"
	}
	loginPath = strings.Trim(loginPath, "/")
	secret, err := client.Logical().Write(loginPath, map[string]any{
		"role_id":   roleID,
		"secret_id": secretID,
	})
	if err != nil {
		return fmt.Errorf("OpenBao/Vault AppRole login: %w", err)
	}
	if secret == nil || secret.Auth == nil || secret.Auth.ClientToken == "" {
		return fmt.Errorf("OpenBao/Vault AppRole login returned no token")
	}
	client.SetToken(secret.Auth.ClientToken)
	return nil
}

// kvPath maps a caller-facing secret ID to a KV path. The literal default ID
// stays as "default"; every other ID is base64url without padding so arbitrary
// URIs are valid path segments. An optional prefix is applied first.
func (s *BaoSecretStore) kvPath(id string) string {
	segment := id
	if id != DEFAULT_KEY {
		segment = base64.RawURLEncoding.EncodeToString([]byte(id))
	}
	if s.prefix != "" {
		return s.prefix + "/" + segment
	}
	return segment
}

// decodeID reverses kvPath for entries returned by List.
func (s *BaoSecretStore) decodeID(segment string) (string, bool) {
	if segment == DEFAULT_KEY {
		return DEFAULT_KEY, true
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSuffix(segment, "/"))
	if err != nil {
		// Foreign entries (not created by magellan) may use plain paths; expose
		// them verbatim rather than dropping them.
		return segment, true
	}
	return string(raw), true
}

// GetSecretByID reads the credential document for id.
func (s *BaoSecretStore) GetSecretByID(id string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	secret, err := s.kv.Get(ctx, s.kvPath(id))
	if err != nil {
		if errors.Is(err, bao.ErrSecretNotFound) {
			return "", fmt.Errorf("%w: %q", ErrSecretNotFound, id)
		}
		return "", fmt.Errorf("get secret %q: %w", id, err)
	}
	value, ok := secret.Data[credentialField].(string)
	if !ok {
		return "", fmt.Errorf("secret %q has no string %q field", id, credentialField)
	}
	return value, nil
}

// StoreSecretByID writes the credential document under id.
func (s *BaoSecretStore) StoreSecretByID(id, value string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := s.kv.Put(ctx, s.kvPath(id), map[string]any{credentialField: value}); err != nil {
		return fmt.Errorf("store secret %q: %w", id, err)
	}
	return nil
}

// ListSecrets reads every entry visible under the mount/prefix and returns the
// decrypted (plaintext-at-rest on the server side) credential values.
func (s *BaoSecretStore) ListSecrets() (map[string]string, error) {
	ids, err := s.listIDs()
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(ids))
	for _, id := range ids {
		value, err := s.GetSecretByID(id)
		if err != nil {
			if errors.Is(err, ErrSecretNotFound) {
				continue // deleted between list and read
			}
			return nil, err
		}
		out[id] = value
	}
	return out, nil
}

// listIDs lists the current-level keys without recursing into subdirectories,
// matching the man-page contract.
func (s *BaoSecretStore) listIDs() ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	list, err := s.kv.List(ctx, s.prefix)
	if err != nil {
		if errors.Is(err, bao.ErrSecretNotFound) {
			return nil, nil // empty mount
		}
		return nil, fmt.Errorf("list secrets: %w", err)
	}
	if list == nil {
		return nil, nil
	}
	ids := make([]string, 0, len(list.Keys))
	for _, key := range list.Keys {
		if strings.HasSuffix(key, "/") {
			continue // subdirectory; listing does not recurse
		}
		if id, ok := s.decodeID(key); ok {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// ListIDs returns sorted secret IDs only, the data source for the IDs-only
// `magellan secrets list` output.
func (s *BaoSecretStore) ListIDs() ([]string, error) {
	ids, err := s.listIDs()
	if err != nil {
		return nil, err
	}
	sort.Strings(ids)
	return ids, nil
}

// RemoveSecretByID deletes metadata and every version of id.
func (s *BaoSecretStore) RemoveSecretByID(id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.kv.DeleteMetadata(ctx, s.kvPath(id)); err != nil {
		return fmt.Errorf("remove secret %q: %w", id, err)
	}
	return nil
}

// Close releases the underlying HTTP connections.
func (s *BaoSecretStore) Close() error {
	if s.httpClient != nil {
		s.httpClient.CloseIdleConnections()
	}
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func parseIntOr(s string, fallback int) int {
	var n int
	if _, err := fmt.Sscanf(s, "%d", &n); err != nil {
		return fallback
	}
	return n
}
