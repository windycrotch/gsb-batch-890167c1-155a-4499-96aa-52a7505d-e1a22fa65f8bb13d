-- Rollback: 20261212_add_webhook_redelivery_idempotency

DROP INDEX IF EXISTS uq_webhook_open_derived_source;
DROP INDEX IF EXISTS idx_webhook_deliveries_retry_due;
DROP INDEX IF EXISTS idx_webhook_deliveries_state_due;
DROP INDEX IF EXISTS idx_webhook_deliveries_source;

ALTER TABLE webhook_deliveries
    DROP COLUMN IF EXISTS source_delivery_id,
    DROP COLUMN IF EXISTS origin,
    DROP COLUMN IF EXISTS state;

DELETE FROM schema_migrations
WHERE version = '20261212_add_webhook_redelivery_idempotency';
