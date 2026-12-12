package data

import (
	"testing"

	"github.com/alfg/openencoder/api/config"
)

// TestConnectDBReusesSinglePool verifies the data layer hands out one shared
// pool (no per-call open/close churn) and applies the configured connection
// bound. sqlx.Open is lazy, so this works without a running PostgreSQL; the
// idempotent schema migration fails fast against a refused local port and is
// only logged.
func TestConnectDBReusesSinglePool(t *testing.T) {
	// Point at a closed local port so any schema/connect attempt fails fast.
	config.C.DatabaseHost = "127.0.0.1"
	config.C.DatabasePort = 1
	config.C.DatabaseUser = "postgres"
	config.C.DatabasePassword = "postgres"
	config.C.DatabaseName = "openencoder"
	config.C.DatabaseMaxOpenConns = 50
	config.C.DatabaseMaxIdleConns = 10
	t.Cleanup(CloseDB)

	db1, err := ConnectDB()
	if err != nil || db1 == nil {
		t.Fatalf("ConnectDB returned err=%v db=%v", err, db1)
	}
	db2, err := ConnectDB()
	if err != nil || db2 == nil {
		t.Fatalf("second ConnectDB returned err=%v db=%v", err, db2)
	}
	if db1 != db2 {
		t.Fatal("ConnectDB must return the process-wide shared pool, not a new handle")
	}
	if got := db1.Stats().MaxOpenConnections; got != 50 {
		t.Fatalf("MaxOpenConnections = %d, want 50 (cancel burst must not exhaust the pool)", got)
	}
}

// TestPoolDefaultsWhenUnconfigured checks the SLO-safe defaults.
func TestPoolDefaultsWhenUnconfigured(t *testing.T) {
	CloseDB()
	config.C.DatabaseMaxOpenConns = 0
	config.C.DatabaseMaxIdleConns = 0
	t.Cleanup(CloseDB)

	db, err := ConnectDB()
	if err != nil || db == nil {
		t.Fatalf("ConnectDB defaults failed: %v", err)
	}
	if got := db.Stats().MaxOpenConnections; got != defaultMaxOpen {
		t.Fatalf("default MaxOpenConnections = %d, want %d", got, defaultMaxOpen)
	}
}
