package data

import (
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/alfg/openencoder/api/config"
	"github.com/alfg/openencoder/api/logging"
	"github.com/jmoiron/sqlx"

	_ "github.com/lib/pq" // Postgres driver.
)

const (
	driverName      = "postgres"
	defaultMaxOpen  = 50
	defaultMaxIdle  = 10
	connMaxLifetime = 30 * time.Minute
	schemaTimeout   = 30 * time.Second
)

var (
	log = logging.Log

	connectionFormat = "host=%s port=%d user=%s password=%s dbname=%s sslmode=disable"

	// pool is the process-wide database handle. Every data operation reuses
	// this pool instead of opening (and closing) a fresh connection per call,
	// which was the source of connection churn/exhaustion and the cancel
	// endpoint latency under concurrency.
	poolMu      sync.Mutex
	pool        *sqlx.DB
	poolInitErr error
	schemaOnce  sync.Once
	schemaErr   error
)

// ConnectDB returns the shared process-wide database pool. The pool is created
// lazily on first use and reused by every caller; callers must never Close it.
func ConnectDB() (*sqlx.DB, error) {
	poolMu.Lock()
	defer poolMu.Unlock()

	if pool != nil {
		return pool, poolInitErr
	}

	cfg := config.Get()
	connectionString := fmt.Sprintf(connectionFormat,
		cfg.DatabaseHost,
		cfg.DatabasePort,
		cfg.DatabaseUser,
		cfg.DatabasePassword,
		cfg.DatabaseName,
	)

	db, err := sqlx.Open(driverName, connectionString)
	if err != nil {
		poolInitErr = err
		log.Error("failed to open database pool: ", err)
		return nil, err
	}

	maxOpen := cfg.DatabaseMaxOpenConns
	if maxOpen <= 0 {
		maxOpen = defaultMaxOpen
	}
	maxIdle := cfg.DatabaseMaxIdleConns
	if maxIdle <= 0 {
		maxIdle = defaultMaxIdle
	}
	if maxIdle > maxOpen {
		maxIdle = maxOpen
	}

	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(connMaxLifetime)

	pool = db
	poolInitErr = nil

	// Apply the lifecycle schema once. This is idempotent and also covers
	// deployments whose init scripts predate the generation/history columns.
	schemaOnce.Do(func() {
		schemaErr = ensureSchema(db)
		if schemaErr != nil {
			log.Error("lifecycle schema migration failed (lifecycle queries may fail until the database is reachable): ", schemaErr)
		} else {
			log.Info("database lifecycle schema ready")
		}
	})

	return pool, nil
}

// CloseDB closes the shared pool. Only used for orderly process shutdown and
// tests that own their pool.
func CloseDB() {
	poolMu.Lock()
	defer poolMu.Unlock()
	if pool != nil {
		_ = pool.Close()
		pool = nil
		poolInitErr = nil
	}
}

// ensureSchema adds the execution-generation columns and the status history
// table used by the cancel/restart/recovery state machine. Every statement is
// idempotent so the migration is safe to run against an existing database and
// concurrently from multiple processes.
func ensureSchema(db *sqlx.DB) error {
	statements := []string{
		`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS attempt bigint NOT NULL DEFAULT 0`,
		`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS updated_date timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP`,
		`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS last_error text`,
		`CREATE TABLE IF NOT EXISTS job_status_history (
			id          bigserial PRIMARY KEY,
			job_id      integer NOT NULL,
			guid        varchar(128) NOT NULL,
			attempt     bigint NOT NULL DEFAULT 0,
			from_status varchar(64),
			to_status   varchar(64) NOT NULL,
			reason      varchar(512),
			created_at  timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE INDEX IF NOT EXISTS job_status_history_job_id_index
			ON job_status_history (job_id, id DESC)`,
		`CREATE INDEX IF NOT EXISTS job_status_history_guid_index
			ON job_status_history (guid, id DESC)`,
		`CREATE INDEX IF NOT EXISTS jobs_status_updated_index
			ON jobs (status, updated_date)`,
	}

	done := make(chan error, 1)
	go func() {
		for _, stmt := range statements {
			if _, err := db.Exec(stmt); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()

	select {
	case err := <-done:
		return err
	case <-time.After(schemaTimeout):
		return fmt.Errorf("schema migration timed out after %s", schemaTimeout)
	}
}

// isNoRows reports whether err means "no row matched the statement".
func isNoRows(err error) bool {
	return err == sql.ErrNoRows
}
