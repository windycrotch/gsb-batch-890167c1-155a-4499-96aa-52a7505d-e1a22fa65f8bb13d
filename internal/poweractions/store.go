package poweractions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jmoiron/sqlx"
	_ "modernc.org/sqlite" // register the pure-Go "sqlite" driver
)

// ErrRecordNotFound is returned when no action exists for an ID.
var ErrRecordNotFound = errors.New("power action record not found")

// Record is the immutable-at-terminal audit entry for one power action.
// Non-terminal records are updated in place; once Status is terminal the
// record never changes again.
type Record struct {
	// ID is the stable identifier returned on POST and used by GET.
	ID string `json:"id"`
	// BMC and System identify the mutually-exclusive execution target.
	BMC    string `json:"bmc"`
	System string `json:"system"`
	// Operation and ResetType mirror the request; exactly one is set.
	Operation string `json:"operation,omitempty"`
	ResetType string `json:"resetType,omitempty"`
	// Wait records whether the caller asked for state confirmation.
	Wait bool `json:"wait"`

	// Status is the current lifecycle state.
	Status Status `json:"status"`
	// Kind classifies non-confirm outcomes with a stable machine token (see
	// the Kind* constants); empty for confirmed actions.
	Kind string `json:"kind,omitempty"`
	// Reason carries a human-readable detail for non-confirm outcomes
	// (e.g. "client-timeout", "client-cancelled", "shutdown", an error text).
	Reason string `json:"reason,omitempty"`
	// FinalState is the last observed Redfish power state, when known.
	FinalState string `json:"finalState,omitempty"`
	// Escalated/EscalatedTo mirror the bmc transition escalation outcome.
	Escalated   bool   `json:"escalated,omitempty"`
	EscalatedTo string `json:"escalatedTo,omitempty"`

	// CreatedAt is when the request was accepted; UpdatedAt of the last change.
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
	// DispatchedAt is set immediately before the BMC reset is issued, so an
	// observer can distinguish "never sent" from "sent, unconfirmed".
	DispatchedAt *time.Time `json:"dispatchedAt,omitempty"`
	// TerminalAt is set when the record froze into a terminal status.
	TerminalAt *time.Time `json:"terminalAt,omitempty"`
}

// snapshot is the on-disk row shape. The whole record is stored as JSON so
// the table needs no migrations when fields are added.
type snapshot struct {
	ID        string `db:"id"`
	Status    string `db:"status"`
	UpdatedAt int64  `db:"updated_at"`
	Payload   string `db:"payload"`
}

// Store persists records. Implementations must be safe for concurrent use.
type Store interface {
	// Create inserts a brand-new record.
	Create(ctx context.Context, rec *Record) error
	// Update persists a state transition. It is expected to be called with the
	// lock for rec.ID held; stores may still apply optimistic checks.
	Update(ctx context.Context, rec *Record) error
	// Get returns one record, or ErrRecordNotFound.
	Get(ctx context.Context, id string) (*Record, error)
	// List returns up to limit records ordered by creation time (newest first
	// when newestFirst is true).
	List(ctx context.Context, limit int, newestFirst bool) ([]*Record, error)
	// Purge deletes terminal records whose TerminalAt is older than cutoff.
	Purge(ctx context.Context, cutoff time.Time) (int64, error)
	// Close releases backing resources.
	Close() error
}

// memoryStore is the zero-dependency Store used when no durability path is
// configured (e.g. unit tests).
type memoryStore struct {
	mu      sync.RWMutex
	records map[string]*Record
}

// NewMemoryStore returns an in-process Store with no persistence.
func NewMemoryStore() Store {
	return &memoryStore{records: map[string]*Record{}}
}

func (m *memoryStore) Create(_ context.Context, rec *Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.records[rec.ID]; exists {
		return fmt.Errorf("power action %q already exists", rec.ID)
	}
	m.records[rec.ID] = cloneRecord(rec)
	return nil
}

func (m *memoryStore) Update(_ context.Context, rec *Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.records[rec.ID]; !exists {
		return ErrRecordNotFound
	}
	m.records[rec.ID] = cloneRecord(rec)
	return nil
}

func (m *memoryStore) Get(_ context.Context, id string) (*Record, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rec, ok := m.records[id]
	if !ok {
		return nil, ErrRecordNotFound
	}
	return cloneRecord(rec), nil
}

func (m *memoryStore) List(_ context.Context, limit int, newestFirst bool) ([]*Record, error) {
	m.mu.RLock()
	recs := make([]*Record, 0, len(m.records))
	for _, rec := range m.records {
		recs = append(recs, cloneRecord(rec))
	}
	m.mu.RUnlock()
	sortRecords(recs, newestFirst)
	if limit > 0 && len(recs) > limit {
		recs = recs[:limit]
	}
	return recs, nil
}

func (m *memoryStore) Purge(_ context.Context, cutoff time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var removed int64
	for id, rec := range m.records {
		if rec.Status.Terminal() && rec.TerminalAt != nil && rec.TerminalAt.Before(cutoff) {
			delete(m.records, id)
			removed++
		}
	}
	return removed, nil
}

func (m *memoryStore) Close() error { return nil }

// sqliteStore keeps every record in SQLite (durable across process restarts)
// while the Manager caches hot entries in memory for sub-millisecond reads.
type sqliteStore struct {
	db *sqlx.DB
}

// sqliteSchema is applied idempotently on open. status and updated_at are
// duplicated into columns so purge/list scans never parse JSON.
const sqliteSchema = `
CREATE TABLE IF NOT EXISTS power_actions (
	id         TEXT PRIMARY KEY,
	status     TEXT NOT NULL,
	updated_at INTEGER NOT NULL,
	payload    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_power_actions_updated ON power_actions(updated_at);
CREATE INDEX IF NOT EXISTS idx_power_actions_status  ON power_actions(status);
`

// NewSQLiteStore opens (creating the schema in) a SQLite-backed store. path
// may be ":memory:" for a private in-process database.
func NewSQLiteStore(path string) (Store, error) {
	db, err := sqlx.Connect("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open power-action store %q: %w", path, err)
	}
	// WAL keeps a single writer plus many readers from blocking each other;
	// NORMAL synchronous is sufficient with WAL and still durable across
	// process exits (only OS-level power loss is unprotected).
	for _, stmt := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA busy_timeout=5000",
		sqliteSchema,
	} {
		if _, err := db.Exec(stmt); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("initialize power-action store: %w", err)
		}
	}
	return &sqliteStore{db: db}, nil
}

func (s *sqliteStore) Create(ctx context.Context, rec *Record) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO power_actions (id, status, updated_at, payload) VALUES (?, ?, ?, ?)`,
		rec.ID, string(rec.Status), rec.UpdatedAt.UnixNano(), string(payload))
	if err != nil {
		return fmt.Errorf("create power action %q: %w", rec.ID, err)
	}
	return nil
}

func (s *sqliteStore) Update(ctx context.Context, rec *Record) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE power_actions SET status = ?, updated_at = ?, payload = ? WHERE id = ?`,
		string(rec.Status), rec.UpdatedAt.UnixNano(), string(payload), rec.ID)
	if err != nil {
		return fmt.Errorf("update power action %q: %w", rec.ID, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrRecordNotFound
	}
	return nil
}

func (s *sqliteStore) Get(ctx context.Context, id string) (*Record, error) {
	var row snapshot
	if err := s.db.GetContext(ctx, &row,
		`SELECT id, status, updated_at, payload FROM power_actions WHERE id = ?`, id); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrRecordNotFound
		}
		return nil, fmt.Errorf("get power action %q: %w", id, err)
	}
	return decodeSnapshot(row)
}

func (s *sqliteStore) List(ctx context.Context, limit int, newestFirst bool) ([]*Record, error) {
	order := "ASC"
	if newestFirst {
		order = "DESC"
	}
	query := `SELECT id, status, updated_at, payload FROM power_actions ORDER BY updated_at ` + order
	args := []any{}
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	var rows []snapshot
	if err := s.db.SelectContext(ctx, &rows, query, args...); err != nil {
		return nil, fmt.Errorf("list power actions: %w", err)
	}
	recs := make([]*Record, 0, len(rows))
	for _, row := range rows {
		rec, err := decodeSnapshot(row)
		if err != nil {
			return nil, err
		}
		recs = append(recs, rec)
	}
	return recs, nil
}

func (s *sqliteStore) Purge(ctx context.Context, cutoff time.Time) (int64, error) {
	terminal := []string{
		string(StatusConfirmed), string(StatusIssued), string(StatusRejected),
		string(StatusCancelled), string(StatusNotExecuted),
	}
	query, args, err := sqlx.In(
		`DELETE FROM power_actions WHERE status IN (?) AND updated_at < ?`,
		terminal, cutoff.UnixNano())
	if err != nil {
		return 0, err
	}
	res, err := s.db.ExecContext(ctx, s.db.Rebind(query), args...)
	if err != nil {
		return 0, fmt.Errorf("purge power actions: %w", err)
	}
	removed, _ := res.RowsAffected()
	return removed, nil
}

func (s *sqliteStore) Close() error { return s.db.Close() }

func decodeSnapshot(row snapshot) (*Record, error) {
	var rec Record
	if err := json.Unmarshal([]byte(row.Payload), &rec); err != nil {
		return nil, fmt.Errorf("decode power action %q: %w", row.ID, err)
	}
	return &rec, nil
}

// cloneRecord returns a copy no caller can mutate through the store.
func cloneRecord(rec *Record) *Record {
	copied := *rec
	return &copied
}
