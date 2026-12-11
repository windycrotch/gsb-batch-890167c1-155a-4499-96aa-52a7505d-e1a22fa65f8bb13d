-- Durable delivery ledger for convergent outbound forwarding.
--
-- One row per logical delivery identity (notification, channel, recipient).
-- The unique identity constraint is the database-level guarantee that
-- duplicate rule actions, rule re-evaluation, retries and process restarts
-- cannot create two independent delivery chains for the same destination.
CREATE TABLE IF NOT EXISTS notification_service.delivery_ledger (
    "id"                UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    "notification_id"   UUID NOT NULL REFERENCES notification_service.notifications(id) ON DELETE CASCADE,
    "channel_id"        TEXT NOT NULL,
    "channel_type"      VARCHAR(32) NOT NULL,
    "target"            TEXT NOT NULL DEFAULT '',
    "idempotency_key"   TEXT NOT NULL,
    "payload"           JSONB NOT NULL,
    "status"            VARCHAR(16) NOT NULL DEFAULT 'pending'
        CONSTRAINT delivery_ledger_status_check CHECK (status IN ('pending', 'waiting', 'sending', 'succeeded', 'failed')),
    "attempts"          INTEGER NOT NULL DEFAULT 0,
    "max_attempts"      INTEGER NOT NULL DEFAULT 11,
    "next_attempt_at"   TIMESTAMPTZ NOT NULL DEFAULT now(),
    "lease_token"       TEXT,
    "lease_until"       TIMESTAMPTZ,
    "last_error"        TEXT,
    "failure_reported"  BOOLEAN NOT NULL DEFAULT false,
    "failure_notice_id" UUID,
    "created_at"        TIMESTAMPTZ NOT NULL DEFAULT now(),
    "updated_at"        TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT delivery_ledger_identity_key UNIQUE (notification_id, channel_id, target)
);

-- Claim hot path: due rows ordered by next execution time.
CREATE INDEX IF NOT EXISTS idx_delivery_ledger_claim
    ON notification_service.delivery_ledger (status, next_attempt_at);

-- Reconciliation of terminal failures whose user-facing notice is not yet confirmed.
CREATE INDEX IF NOT EXISTS idx_delivery_ledger_failure_report
    ON notification_service.delivery_ledger (status, failure_reported)
    WHERE status = 'failed';

-- Observability: per-channel / per-status inspection.
CREATE INDEX IF NOT EXISTS idx_delivery_ledger_channel
    ON notification_service.delivery_ledger (channel_id, status);

-- System-generated notices (delivery failure prompts) are flagged so the
-- pipeline can exclude them from rule evaluation, and linked back to the
-- delivery that produced them. The partial unique index makes failure-notice
-- creation idempotent per delivery even across reconciler retries or a
-- rolling restart with overlapping workers.
--
-- plan_status tracks whether rule evaluation + intent persistence for an
-- ingested notification has completed ('pending' -> 'planned' | 'failed').
-- On startup the service re-enqueues 'pending' rows, closing the tiny window
-- between the notification insert and asynchronous planning.
ALTER TABLE notification_service.notifications
    ADD COLUMN IF NOT EXISTS "internal" BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS "source_delivery_id" UUID,
    ADD COLUMN IF NOT EXISTS "plan_status" VARCHAR(16) NOT NULL DEFAULT 'pending'
        CONSTRAINT notifications_plan_status_check CHECK (plan_status IN ('pending', 'planned', 'failed'));

CREATE INDEX IF NOT EXISTS idx_notifications_plan_pending
    ON notification_service.notifications (plan_status)
    WHERE plan_status = 'pending';

CREATE UNIQUE INDEX IF NOT EXISTS uq_notifications_source_delivery
    ON notification_service.notifications (source_delivery_id)
    WHERE source_delivery_id IS NOT NULL;
