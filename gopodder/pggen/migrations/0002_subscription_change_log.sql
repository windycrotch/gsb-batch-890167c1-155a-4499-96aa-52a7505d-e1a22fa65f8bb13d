-- Append-only subscription change log.
--
-- Every effective subscription transition (a URL whose active/deleted state
-- actually changes) is recorded exactly once with a monotonically increasing
-- per-user sequence number. That sequence is the sync cursor exposed to
-- clients as the JSON "timestamp" and passed back as ?since=: a pull with
-- since=T returns the events with seq > T and answers with the highest
-- delivered seq, so concurrent pushes can never land in a cursor gap and a
-- cursor walk never delivers the same event twice. The log is persistent, so
-- restarting the process keeps cursor semantics.
CREATE TABLE IF NOT EXISTS subscription_changes (
    username    TEXT NOT NULL,
    seq         BIGINT NOT NULL,
    url         TEXT NOT NULL,
    op          TEXT NOT NULL CHECK (op IN ('add', 'remove')),
    occurred_at BIGINT NOT NULL,
    PRIMARY KEY (username, seq)
);

CREATE INDEX IF NOT EXISTS idx_subscription_changes_user_seq
    ON subscription_changes (username, seq);

-- Per-user allocator for change sequences. next_seq is the next sequence to
-- assign (one past the highest allocated). A row is created lazily by the
-- first push of a user.
CREATE TABLE IF NOT EXISTS subscription_sync_state (
    username TEXT NOT NULL PRIMARY KEY,
    next_seq BIGINT NOT NULL DEFAULT 1
);
