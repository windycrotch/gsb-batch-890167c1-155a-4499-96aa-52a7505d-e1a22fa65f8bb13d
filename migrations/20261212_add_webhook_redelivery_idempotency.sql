-- Migration: 20261212_add_webhook_redelivery_idempotency
-- Description: Concurrency-safe manual redelivery and retry arbitration.
--   webhook_deliveries gains an explicit lifecycle state (queued|sending|done),
--   an origin marker (dispatch|retry|manual) and source_delivery_id linking a
--   derived attempt to the exact attempt it was replayed/retried from.
--   The partial unique index guarantees that, for any source attempt, at most
--   one derived row can be open (queued or sending) at a time — the database
--   level backstop for the per-source idempotency transaction.
--
-- Existing rows are completed historical attempts, so they default to 'done'.

ALTER TABLE webhook_deliveries
    ADD COLUMN IF NOT EXISTS state               VARCHAR(16) NOT NULL DEFAULT 'done',
    ADD COLUMN IF NOT EXISTS origin              VARCHAR(16) NOT NULL DEFAULT 'dispatch',
    ADD COLUMN IF NOT EXISTS source_delivery_id  UUID;

-- Lookup of the open derived attempt used by redelivery idempotency.
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_source
    ON webhook_deliveries (source_delivery_id);

-- Worker queue scan: only durable queued rows whose due time has arrived.
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_state_due
    ON webhook_deliveries (state, next_retry_at)
    WHERE state = 'queued' AND next_retry_at IS NOT NULL;

-- Retry spawn scan: finished failures whose backoff schedule is due.
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_retry_due
    ON webhook_deliveries (next_retry_at)
    WHERE state = 'done' AND success = FALSE AND dead_letter = FALSE
      AND next_retry_at IS NOT NULL;

-- Hard idempotency backstop: one open derived attempt per source. A later
-- replay after the previous chain terminates inserts another row whose state
-- is already 'done', so it does not conflict with this partial index.
CREATE UNIQUE INDEX IF NOT EXISTS uq_webhook_open_derived_source
    ON webhook_deliveries (source_delivery_id)
    WHERE source_delivery_id IS NOT NULL AND state IN ('queued', 'sending');

-- Record the migration alongside the other tracked files.
INSERT INTO schema_migrations (version, name, applied_at, success)
VALUES (
    '20261212_add_webhook_redelivery_idempotency',
    'Add delivery state/origin/source lineage for concurrency-safe redelivery',
    NOW(),
    TRUE
)
ON CONFLICT (version) DO NOTHING;
