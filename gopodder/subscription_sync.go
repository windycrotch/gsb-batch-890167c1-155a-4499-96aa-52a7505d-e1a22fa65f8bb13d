package gopodder

import (
	"context"
	"database/sql"
	"sync"
	"time"
)

// Sync cursor model
//
// The subscription change API used to stamp rows with wall-clock seconds and
// the pull endpoint used the current second as an exclusive upper bound. Two
// problems followed: changes committed inside the same second could fall into
// the cursor gap of a concurrent pull, and repeating a push produced a fresh
// wall-clock cursor even though nothing new happened.
//
// The sync log below replaces the time window with a per-user monotonic
// sequence. Every effective transition is appended once; the sequence is the
// opaque cursor carried in the JSON "timestamp" field. A pull with since=T
// returns exactly the events with seq > T and answers with the highest
// delivered seq, so the next cursor can never skip or repeat an event.

const (
	subOpAdd    = "add"
	subOpRemove = "remove"

	// deviceActivityFlushInterval bounds how long a device activity touch may
	// wait before it is written. It is well below the five-second convergence
	// budget of the concurrency tests while coalescing the high write rate of
	// sync storms into one batched UPDATE per interval.
	deviceActivityFlushInterval = 250 * time.Millisecond
)

type syncEvent struct {
	seq int64
	url string
	op  string
}

// PushSubscriptionChanges applies an idempotent semantic add/remove batch in a
// single transaction, records one change-log event per URL whose state really
// changes, and returns the user's current sync cursor (the highest allocated
// sequence). Repeating an identical batch after it settled changes nothing and
// therefore returns the same cursor.
//
// The caller is responsible for protocol-filtering the URLs and for rejecting
// a URL that appears on both sides before calling this method.
func (s *SQLStore) PushSubscriptionChanges(ctx context.Context, username string, add, remove []string) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	head, err := applySubscriptionChangesLoggedTx(ctx, tx, username, add, remove, time.Now().Unix())
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return head, nil
}

// PullSubscriptionChanges returns the log events with seq > since in commit
// order and the cursor clients should use next: the highest delivered seq, or
// since when the window is empty. The query is a single consistent read, so the
// returned cursor never runs ahead of the events included in this answer.
func (s *SQLStore) PullSubscriptionChanges(ctx context.Context, username string, since int64) (*SubscriptionChanges, int64, error) {
	if since < 0 {
		since = 0
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT seq, url, op
FROM subscription_changes
WHERE username = $1 AND seq > $2
ORDER BY seq ASC`, username, since)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	changes := &SubscriptionChanges{Add: make([]string, 0), Remove: make([]string, 0)}
	cursor := since
	for rows.Next() {
		var seq int64
		var url, op string
		if err := rows.Scan(&seq, &url, &op); err != nil {
			return nil, 0, err
		}
		cursor = seq
		if op == subOpRemove {
			changes.Remove = append(changes.Remove, url)
		} else {
			changes.Add = append(changes.Add, url)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return changes, cursor, nil
}

// applySubscriptionChangesLoggedTx applies the semantic add/remove delta to
// the subscriptions table and appends one change-log event per effective
// transition inside the caller's transaction. timestamp is recorded on the
// subscription rows and events (the HTTP push path passes the current time;
// the legacy store API passes its caller-supplied cursor timestamp). It
// returns the user's current sync cursor: the highest assigned sequence, or
// the previous head when the batch was a no-op.
func applySubscriptionChangesLoggedTx(ctx context.Context, tx *sql.Tx, username string, add, remove []string, timestamp int64) (int64, error) {
	// Serialize concurrent pushes of the same user on one state row. The
	// insert ensures the row exists (and makes two racing first-pushes wait on
	// the unique index); the unconditional UPDATE then takes the row lock:
	// on PostgreSQL conflicting transactions block here until the winner
	// commits, on SQLite the database write lock (plus the pool's single
	// connection) already serializes writers.
	if _, err := tx.ExecContext(ctx, `
INSERT INTO subscription_sync_state (username, next_seq) VALUES ($1, 1)
ON CONFLICT (username) DO NOTHING`, username); err != nil {
		return 0, fmtError("ensuring sync cursor state", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE subscription_sync_state SET next_seq = next_seq WHERE username = $1`, username); err != nil {
		return 0, fmtError("locking sync cursor state", err)
	}

	var nextSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT next_seq FROM subscription_sync_state WHERE username = $1`, username).Scan(&nextSeq); err != nil {
		return 0, fmtError("reading sync cursor state", err)
	}

	events := make([]syncEvent, 0, len(add)+len(remove))

	// Adds are processed first, matching the historical apply order. Within a
	// request the HTTP layer rejects add/remove overlap and de-duplicates, but
	// de-duplicate here too so direct callers cannot allocate two events for
	// one URL in a batch.
	seenAdd := make(map[string]struct{}, len(add))
	for _, url := range add {
		if url == "" {
			continue
		}
		if _, ok := seenAdd[url]; ok {
			continue
		}
		seenAdd[url] = struct{}{}

		var deleted sql.NullInt64
		err := tx.QueryRowContext(ctx,
			`SELECT deleted FROM subscriptions WHERE username = $1 AND url = $2`,
			username, url).Scan(&deleted)
		switch {
		case err == sql.ErrNoRows:
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO subscriptions (username, url, created, deleted) VALUES ($1, $2, $3, NULL)`,
				username, url, timestamp); err != nil {
				return 0, fmtError("inserting subscription "+url, err)
			}
			events = append(events, syncEvent{url: url, op: subOpAdd})
		case err != nil:
			return 0, fmtError("reading subscription "+url, err)
		case !deleted.Valid:
			// Already active: repeating the add is a no-op and must not create
			// another change record or move the cursor.
			continue
		default:
			// Resurrecting a tombstone is a real new add transition.
			if _, err := tx.ExecContext(ctx,
				`UPDATE subscriptions SET deleted = NULL, created = $3 WHERE username = $1 AND url = $2`,
				username, url, timestamp); err != nil {
				return 0, fmtError("resurrecting subscription "+url, err)
			}
			events = append(events, syncEvent{url: url, op: subOpAdd})
		}
	}

	seenRemove := make(map[string]struct{}, len(remove))
	for _, url := range remove {
		if url == "" {
			continue
		}
		if _, ok := seenRemove[url]; ok {
			continue
		}
		seenRemove[url] = struct{}{}

		res, err := tx.ExecContext(ctx,
			`UPDATE subscriptions SET deleted = $3 WHERE username = $1 AND url = $2 AND deleted IS NULL`,
			username, url, timestamp)
		if err != nil {
			return 0, fmtError("removing subscription "+url, err)
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			// Absent or already deleted: idempotent no-op.
			continue
		}
		events = append(events, syncEvent{url: url, op: subOpRemove})
	}

	if len(events) == 0 {
		// Nothing changed: the cursor stays at the previous head. For a brand
		// new user the state row was just created with next_seq=1, so head=0.
		return nextSeq - 1, nil
	}

	for i := range events {
		events[i].seq = nextSeq + int64(i)
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO subscription_changes (username, seq, url, op, occurred_at) VALUES ($1, $2, $3, $4, $5)`,
			username, events[i].seq, events[i].url, events[i].op, timestamp); err != nil {
			return 0, fmtError("recording change event", err)
		}
	}
	newHead := nextSeq + int64(len(events))
	if _, err := tx.ExecContext(ctx,
		`UPDATE subscription_sync_state SET next_seq = $2 WHERE username = $1`,
		username, newHead); err != nil {
		return 0, fmtError("advancing sync cursor state", err)
	}
	return newHead - 1, nil
}

func fmtError(action string, err error) error {
	return &syncStoreError{action: action, err: err}
}

type syncStoreError struct {
	action string
	err    error
}

func (e *syncStoreError) Error() string { return e.action + ": " + e.err.Error() }
func (e *syncStoreError) Unwrap() error { return e.err }

// TouchDeviceActivity records that a device performed a successful sync
// operation. The timestamp is coalesced per device and flushed by the
// background batcher, so a sync storm costs one batched write per interval
// instead of one UPDATE per request.
func (s *SQLStore) TouchDeviceActivity(ctx context.Context, username, deviceID string, at time.Time) {
	if s.activity != nil {
		s.activity.touch(username, deviceID, at)
	}
}

// FlushDeviceActivity writes every coalesced activity touch immediately. It is
// used by shutdown and by tests that need deterministic convergence.
func (s *SQLStore) FlushDeviceActivity(ctx context.Context) {
	if s.activity != nil {
		s.activity.flush(ctx)
	}
}

type deviceActivityKey struct {
	username string
	deviceID string
}

// deviceActivityBatcher keeps the latest activity timestamp per device in
// memory and periodically writes all pending values in one transaction.
type deviceActivityBatcher struct {
	db       *sql.DB
	interval time.Duration

	mu      sync.Mutex
	pending map[deviceActivityKey]int64

	stop chan struct{}
	done chan struct{}
	once sync.Once
}

func newDeviceActivityBatcher(db *sql.DB, interval time.Duration) *deviceActivityBatcher {
	b := &deviceActivityBatcher{
		db:       db,
		interval: interval,
		pending:  make(map[deviceActivityKey]int64),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	go b.loop()
	return b
}

func (b *deviceActivityBatcher) touch(username, deviceID string, at time.Time) {
	sec := at.Unix()
	key := deviceActivityKey{username: username, deviceID: deviceID}
	b.mu.Lock()
	if cur, ok := b.pending[key]; !ok || sec > cur {
		b.pending[key] = sec
	}
	b.mu.Unlock()
}

func (b *deviceActivityBatcher) loop() {
	defer close(b.done)
	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			b.flush(context.Background())
		case <-b.stop:
			b.flush(context.Background())
			return
		}
	}
}

// flush persists the coalesced map. On a write failure the values are merged
// back so the next tick retries instead of losing the activity update.
func (b *deviceActivityBatcher) flush(ctx context.Context) {
	b.mu.Lock()
	if len(b.pending) == 0 {
		b.mu.Unlock()
		return
	}
	snapshot := b.pending
	b.pending = make(map[deviceActivityKey]int64)
	b.mu.Unlock()

	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		b.requeue(snapshot)
		return
	}
	for key, sec := range snapshot {
		if _, err := tx.ExecContext(ctx,
			`UPDATE devices SET last_activity = $1 WHERE id = $2 AND username = $3`,
			sql.NullInt64{Int64: sec, Valid: true}, key.deviceID, key.username); err != nil {
			_ = tx.Rollback()
			b.requeue(snapshot)
			return
		}
	}
	if err := tx.Commit(); err != nil {
		b.requeue(snapshot)
	}
}

func (b *deviceActivityBatcher) requeue(pending map[deviceActivityKey]int64) {
	b.mu.Lock()
	for key, sec := range pending {
		if cur, ok := b.pending[key]; !ok || sec > cur {
			b.pending[key] = sec
		}
	}
	b.mu.Unlock()
}

// close stops the loop and performs one final flush while the database is
// still open.
func (b *deviceActivityBatcher) close(ctx context.Context) {
	b.once.Do(func() { close(b.stop) })
	<-b.done
	b.flush(ctx)
}
