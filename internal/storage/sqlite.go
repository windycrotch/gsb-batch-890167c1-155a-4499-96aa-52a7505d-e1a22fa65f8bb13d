package storage

import (
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"sync"

	_ "modernc.org/sqlite"

	"keyway/internal/secret"
)

// schemaV1 creates every table Keyway needs. A single versioned exec keeps
// v1 honest: there is exactly one schema, applied idempotently at open.
const schemaV1 = `
CREATE TABLE IF NOT EXISTS tenants(
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  redirect_uris TEXT NOT NULL DEFAULT '[]',
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS connections(
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  type TEXT NOT NULL,
  status TEXT NOT NULL,
  status_epoch INTEGER NOT NULL DEFAULT 0,
  saml_metadata TEXT NOT NULL DEFAULT '',
  oidc_issuer TEXT NOT NULL DEFAULT '',
  oidc_client_id TEXT NOT NULL DEFAULT '',
  oidc_secret_sealed BLOB NOT NULL DEFAULT x'',
  attr_email TEXT NOT NULL DEFAULT '',
  attr_name TEXT NOT NULL DEFAULT '',
  attr_groups TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_connections_tenant ON connections(tenant_id);
CREATE TABLE IF NOT EXISTS auth_requests(
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  connection_id TEXT NOT NULL,
  connection_epoch INTEGER NOT NULL DEFAULT 0,
  protocol TEXT NOT NULL,
  state TEXT NOT NULL,
  app_state TEXT NOT NULL DEFAULT '',
  nonce TEXT NOT NULL DEFAULT '',
  saml_request_id TEXT NOT NULL DEFAULT '',
  redirect_uri TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_auth_requests_state ON auth_requests(state);
CREATE TABLE IF NOT EXISTS auth_codes(
  code TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  connection_id TEXT NOT NULL DEFAULT '',
  connection_epoch INTEGER NOT NULL DEFAULT 0,
  identity_json TEXT NOT NULL,
  redirect_uri TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  created_at INTEGER NOT NULL
);
PRAGMA user_version = 1;
`

// SQLiteStore persists Keyway records in a single SQLite file.
//
// WHY this struct exists: self-hosters get zero-infrastructure storage —
// one file, no server — behind the same Storage interface Postgres will
// implement later. The secret box is required, never optional, so sealed
// OIDC secrets cannot degrade to plaintext by misconfiguration.
type SQLiteStore struct {
	db  *sql.DB
	box *secret.Box

	// writeMu serializes this store's writes in-process. SQLite's WAL mode
	// admits only one writer at a time; without this, concurrent writers spin
	// on the driver's busy handler and its busy_timeout, producing long tails
	// under bursts. A Go mutex queues them cheaply instead — the wait is an
	// ordinary lock and the actual write stays sub-millisecond. Reads still
	// run concurrently on their own pooled connections.
	writeMu sync.Mutex
}

// NewSQLiteStore opens (creating if needed) the database file and applies
// the schema. A nil secret box fails fast: storing connections without
// encryption is a misconfiguration, not a supported mode.
func NewSQLiteStore(path string, box *secret.Box) (*SQLiteStore, error) {
	if path == "" {
		return nil, fmt.Errorf("storage: open sqlite: empty database path")
	}
	if box == nil {
		return nil, fmt.Errorf("storage: open sqlite: secret box is required")
	}
	dsn := "file:" + path +
		"?_pragma=busy_timeout%3d5000" +
		"&_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("storage: open sqlite: %w", err)
	}
	// Two pooled connections: writes serialize in-process behind writeMu (so
	// only one writer ever touches SQLite at a time), while the second
	// connection serves concurrent readers without queueing behind a commit.
	// Going beyond two is counterproductive — modernc/sqlite serializes access
	// internally and extra handles only add lock contention (measured
	// ~1s P99 tails at four-plus connections under a 200-way burst), whereas
	// two keeps the read-heavy login path flat. The env override exists so a
	// loaded host can tune without a rebuild.
	poolSize := poolSizeFromEnv()
	db.SetMaxOpenConns(poolSize)
	db.SetMaxIdleConns(poolSize)
	db.SetConnMaxLifetime(0)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("storage: open sqlite: %w", err)
	}
	if _, err := db.Exec(schemaV1); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("storage: open sqlite: apply schema: %w", err)
	}
	if err := migrateStatusEpoch(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("storage: open sqlite: migrate status epoch: %w", err)
	}
	return &SQLiteStore{db: db, box: box}, nil
}

// defaultPoolSize is two connections; see NewSQLiteStore for why.
const defaultPoolSize = 2

// poolSizeFromEnv lets tests (and operators tuning a loaded host) override
// the pool size without a rebuild. A blank or invalid value keeps the default.
func poolSizeFromEnv() int {
	if raw := os.Getenv("KEYWAY_SQLITE_POOL"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return defaultPoolSize
}

// migrateStatusEpoch adds the lifecycle-epoch columns to databases created
// before they existed. CREATE TABLE IF NOT EXISTS does not alter an existing
// table, so a v1 file opened by a newer binary would otherwise be missing
// the fence columns and every status read would scan NULL. Adding the
// columns with a zero default keeps old rows usable: an epoch of 0 and a
// pending login recorded with epoch 0 still compare equal, exactly as they
// did before the fence existed.
func migrateStatusEpoch(db *sql.DB) error {
	columns := []struct{ table, column, decl string }{
		{"connections", "status_epoch", "INTEGER NOT NULL DEFAULT 0"},
		{"auth_requests", "connection_epoch", "INTEGER NOT NULL DEFAULT 0"},
		{"auth_codes", "connection_id", "TEXT NOT NULL DEFAULT ''"},
		{"auth_codes", "connection_epoch", "INTEGER NOT NULL DEFAULT 0"},
	}
	for _, c := range columns {
		exists, err := columnExists(db, c.table, c.column)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		if _, err := db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", c.table, c.column, c.decl)); err != nil {
			return fmt.Errorf("add %s.%s: %w", c.table, c.column, err)
		}
	}
	return nil
}

// columnExists reports whether table already carries column, using SQLite's
// pragma table_info which is safe to run on any open connection.
func columnExists(db *sql.DB, table, column string) (bool, error) {
	rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return false, fmt.Errorf("inspect %s columns: %w", table, err)
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, kind string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &kind, &notNull, &dflt, &pk); err != nil {
			return false, fmt.Errorf("inspect %s columns: %w", table, err)
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

// Close releases the database file.
func (s *SQLiteStore) Close() error {
	if err := s.db.Close(); err != nil {
		return fmt.Errorf("storage: close sqlite: %w", err)
	}
	return nil
}
