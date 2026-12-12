package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
	_ "modernc.org/sqlite"

	"keyway/internal/secret"
	"keyway/internal/tenant"
)

// newTestStore opens a temp-file database with a random master key.
func newTestStore(t *testing.T) *SQLiteStore {
	t.Helper()
	key := make([]byte, secret.KeyLength)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate test key: %v", err)
	}
	box, err := secret.NewBox(key)
	if err != nil {
		t.Fatalf("NewBox: %v", err)
	}
	store, err := NewSQLiteStore(filepath.Join(t.TempDir(), "keyway.db"), box)
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestOpenRequiresBox(t *testing.T) {
	if _, err := NewSQLiteStore(filepath.Join(t.TempDir(), "k.db"), nil); err == nil {
		t.Errorf("nil box: expected rejection, got nil error")
	}
	if _, err := NewSQLiteStore("", nil); err == nil {
		t.Errorf("empty path: expected rejection, got nil error")
	}
}

func TestTenantRoundTrip(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	want := tenant.Tenant{
		ID:                  "acme",
		Name:                "Acme",
		AllowedRedirectURIs: []string{"https://app.acme.example/callback"},
		CreatedAt:           time.Now().UTC().Truncate(time.Second),
	}
	if err := store.CreateTenant(ctx, want); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	got, err := store.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if got.Name != want.Name || len(got.AllowedRedirectURIs) != 1 || got.AllowedRedirectURIs[0] != want.AllowedRedirectURIs[0] {
		t.Errorf("round trip mismatch: %+v", got)
	}
	tenants, err := store.ListTenants(ctx)
	if err != nil || len(tenants) != 1 {
		t.Fatalf("ListTenants = %v, %v; want 1 tenant", tenants, err)
	}
	if _, err := store.GetTenant(ctx, "unknown"); err != flow.ErrNotFound {
		t.Errorf("missing tenant: want ErrNotFound, got %v", err)
	}
}

func TestTenantRedirectURIs(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.CreateTenant(ctx, tenant.Tenant{ID: "acme", Name: "Acme", CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	const uri = "https://app.acme.example/callback"
	if err := store.AddTenantRedirectURI(ctx, "acme", uri); err != nil {
		t.Fatalf("AddTenantRedirectURI: %v", err)
	}
	if err := store.AddTenantRedirectURI(ctx, "acme", uri); err != nil {
		t.Fatalf("re-add (idempotent): %v", err)
	}
	got, err := store.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if len(got.AllowedRedirectURIs) != 1 || got.AllowedRedirectURIs[0] != uri {
		t.Errorf("allowlist = %v, want [%s]", got.AllowedRedirectURIs, uri)
	}
	if !got.IsRedirectAllowed(uri) {
		t.Errorf("IsRedirectAllowed(%q) = false, want true", uri)
	}
	if err := store.AddTenantRedirectURI(ctx, "acme", "not a uri"); err == nil {
		t.Errorf("invalid URI: expected rejection, got nil error")
	}
	if err := store.AddTenantRedirectURI(ctx, "nope", uri); err != flow.ErrNotFound {
		t.Errorf("missing tenant: want ErrNotFound, got %v", err)
	}
	if err := store.RemoveTenantRedirectURI(ctx, "acme", "https://other.example/cb"); err == nil {
		t.Errorf("remove missing URI: expected rejection, got nil error")
	}
	if err := store.RemoveTenantRedirectURI(ctx, "acme", uri); err != nil {
		t.Fatalf("RemoveTenantRedirectURI: %v", err)
	}
	got, err = store.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if len(got.AllowedRedirectURIs) != 0 {
		t.Errorf("allowlist = %v, want empty", got.AllowedRedirectURIs)
	}
}

func TestConnectionSecretSealed(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.CreateTenant(ctx, tenant.Tenant{ID: "acme", Name: "Acme", CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	conn := connection.Connection{
		ID:       "conn-1",
		TenantID: "acme",
		Type:     connection.ConnectionTypeOIDC,
		OIDC: &connection.OIDCConnectionConfig{
			IssuerURL:             "https://issuer.test",
			ClientID:              "client-1",
			ClientSecretEncrypted: "super-secret-value",
		},
		AttributeMap: connection.AttributeMap{EmailClaim: "email"},
		Status:       connection.ConnectionStatusActive,
		CreatedAt:    time.Now().UTC().Truncate(time.Second),
	}
	if err := store.CreateConnection(ctx, conn); err != nil {
		t.Fatalf("CreateConnection: %v", err)
	}
	var raw []byte
	if err := store.db.QueryRowContext(ctx, `SELECT oidc_secret_sealed FROM connections WHERE id = ?`, "conn-1").Scan(&raw); err != nil {
		t.Fatalf("read raw secret: %v", err)
	}
	if strings.Contains(string(raw), "super-secret-value") {
		t.Errorf("secret stored in plaintext")
	}
	got, err := store.GetConnection(ctx, "conn-1")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if got.OIDC == nil || got.OIDC.ClientSecretEncrypted != "super-secret-value" {
		t.Errorf("secret round trip failed: %+v", got.OIDC)
	}

	other := tenant.Tenant{ID: "other", Name: "Other", CreatedAt: time.Now()}
	if err := store.CreateTenant(ctx, other); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	conns, err := store.ListConnectionsByTenant(ctx, "other")
	if err != nil || len(conns) != 0 {
		t.Fatalf("isolation: other tenant sees %v, %v", conns, err)
	}
	if err := store.DeleteConnection(ctx, "conn-1"); err != nil {
		t.Fatalf("DeleteConnection: %v", err)
	}
	if _, err := store.GetConnection(ctx, "conn-1"); err != flow.ErrNotFound {
		t.Errorf("deleted connection: want ErrNotFound, got %v", err)
	}
}

func TestUpdateConnectionStatus(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.CreateTenant(ctx, tenant.Tenant{ID: "acme", Name: "Acme", CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	conn := connection.Connection{
		ID:           "conn-1",
		TenantID:     "acme",
		Type:         connection.ConnectionTypeOIDC,
		OIDC:         &connection.OIDCConnectionConfig{IssuerURL: "https://issuer.test", ClientID: "c1"},
		AttributeMap: connection.AttributeMap{EmailClaim: "email"},
		Status:       connection.ConnectionStatusUntested,
		CreatedAt:    time.Now().UTC().Truncate(time.Second),
	}
	if err := store.CreateConnection(ctx, conn); err != nil {
		t.Fatalf("CreateConnection: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusActive); err != nil {
		t.Fatalf("UpdateConnectionStatus to active: %v", err)
	}
	got, err := store.GetConnection(ctx, "conn-1")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if got.Status != connection.ConnectionStatusActive {
		t.Errorf("status = %q, want %q", got.Status, connection.ConnectionStatusActive)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("UpdateConnectionStatus to disabled: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusUntested); err == nil {
		t.Errorf("regress to untested: expected rejection, got nil error")
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", "bogus"); err == nil {
		t.Errorf("bogus status: expected rejection, got nil error")
	}
	if err := store.UpdateConnectionStatus(ctx, "nope", connection.ConnectionStatusActive); err != flow.ErrNotFound {
		t.Errorf("missing connection: want ErrNotFound, got %v", err)
	}
}

func TestUpdateConnectionStatusIdempotentEpoch(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.CreateTenant(ctx, tenant.Tenant{ID: "acme", Name: "Acme", CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := store.CreateConnection(ctx, connection.Connection{
		ID: "conn-1", TenantID: "acme", Type: connection.ConnectionTypeOIDC,
		OIDC:         &connection.OIDCConnectionConfig{IssuerURL: "https://issuer.test", ClientID: "c1"},
		AttributeMap: connection.AttributeMap{EmailClaim: "email"},
		Status:       connection.ConnectionStatusUntested, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("CreateConnection: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusActive); err != nil {
		t.Fatalf("activate: %v", err)
	}
	afterFirst, err := store.GetConnection(ctx, "conn-1")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	// Repeating the same status is a no-op: the epoch must not advance, so a
	// login started after the first activation stays valid across repeats.
	for i := 0; i < 5; i++ {
		if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusActive); err != nil {
			t.Fatalf("re-activate %d: %v", i, err)
		}
	}
	afterRepeat, err := store.GetConnection(ctx, "conn-1")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if afterRepeat.Epoch != afterFirst.Epoch {
		t.Errorf("epoch advanced on no-op repeat: %d -> %d", afterFirst.Epoch, afterRepeat.Epoch)
	}
	// A real transition must advance the epoch.
	if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}
	afterDisable, err := store.GetConnection(ctx, "conn-1")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if afterDisable.Epoch <= afterRepeat.Epoch {
		t.Errorf("epoch did not advance on real transition: %d -> %d", afterRepeat.Epoch, afterDisable.Epoch)
	}
}

func TestTransitionConnectionStatusConverges(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.CreateTenant(ctx, tenant.Tenant{ID: "acme", Name: "Acme", CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := store.CreateConnection(ctx, connection.Connection{
		ID: "conn-1", TenantID: "acme", Type: connection.ConnectionTypeOIDC,
		OIDC:         &connection.OIDCConnectionConfig{IssuerURL: "https://issuer.test", ClientID: "c1"},
		AttributeMap: connection.AttributeMap{EmailClaim: "email"},
		Status:       connection.ConnectionStatusActive, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("CreateConnection: %v", err)
	}
	// Concurrent activate/disable; every call must succeed and the final status
	// must be one of the legal states with a consistent persisted value.
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			target := connection.ConnectionStatusDisabled
			if i%2 == 0 {
				target = connection.ConnectionStatusActive
			}
			if err := store.UpdateConnectionStatus(ctx, "conn-1", target); err != nil {
				t.Errorf("update %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	final, err := store.GetConnection(ctx, "conn-1")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if final.Status != connection.ConnectionStatusActive && final.Status != connection.ConnectionStatusDisabled {
		t.Fatalf("final status = %q", final.Status)
	}
}

// TestMigrateStatusEpochFromV1 pins that a database created before the
// lifecycle-epoch columns existed still opens, and that the additive migration
// leaves old rows usable with a zero epoch (so a pending login recorded under
// the old schema still compares equal at finish time).
func TestMigrateStatusEpochFromV1(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "old.db")
	key := make([]byte, secret.KeyLength)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate key: %v", err)
	}
	box, err := secret.NewBox(key)
	if err != nil {
		t.Fatalf("NewBox: %v", err)
	}

	raw, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	oldSchema := `
CREATE TABLE tenants(id TEXT PRIMARY KEY, name TEXT NOT NULL, redirect_uris TEXT NOT NULL DEFAULT '[]', created_at INTEGER NOT NULL);
CREATE TABLE connections(id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, type TEXT NOT NULL, status TEXT NOT NULL,
  saml_metadata TEXT NOT NULL DEFAULT '', oidc_issuer TEXT NOT NULL DEFAULT '', oidc_client_id TEXT NOT NULL DEFAULT '',
  oidc_secret_sealed BLOB NOT NULL DEFAULT x'', attr_email TEXT NOT NULL DEFAULT '', attr_name TEXT NOT NULL DEFAULT '',
  attr_groups TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL);
CREATE TABLE auth_requests(id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, connection_id TEXT NOT NULL, protocol TEXT NOT NULL,
  state TEXT NOT NULL, app_state TEXT NOT NULL DEFAULT '', nonce TEXT NOT NULL DEFAULT '', saml_request_id TEXT NOT NULL DEFAULT '',
  redirect_uri TEXT NOT NULL, expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL);
CREATE TABLE auth_codes(code TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, identity_json TEXT NOT NULL, redirect_uri TEXT NOT NULL,
  expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL);
`
	if _, err := raw.Exec(oldSchema); err != nil {
		t.Fatalf("create v1 schema: %v", err)
	}
	now := time.Now().Unix()
	if _, err := raw.Exec(`INSERT INTO tenants VALUES('acme','Acme','[]',?)`, now); err != nil {
		t.Fatalf("seed tenant: %v", err)
	}
	if _, err := raw.Exec(`INSERT INTO connections(id,tenant_id,type,status,created_at) VALUES('c1','acme','oidc','active',?)`, now); err != nil {
		t.Fatalf("seed connection: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close raw: %v", err)
	}

	store, err := NewSQLiteStore(path, box)
	if err != nil {
		t.Fatalf("NewSQLiteStore on v1 file: %v", err)
	}
	defer store.Close()
	conn, err := store.GetConnection(context.Background(), "c1")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if conn.Epoch != 0 || conn.Status != connection.ConnectionStatusActive {
		t.Errorf("migrated connection = %+v, want epoch 0 active", conn)
	}
}
