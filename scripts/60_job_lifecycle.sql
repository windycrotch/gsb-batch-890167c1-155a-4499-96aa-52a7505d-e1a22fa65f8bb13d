-- Execution generation (attempt) fencing and lifecycle traceability.
--
-- The application also applies the equivalent idempotent migration at startup
-- (api/data/db.go ensureSchema), so this file is only the declarative source
-- of truth for databases initialized from scripts/.

-- Generation counter: 0 for jobs created before/with this change; incremented
-- on every operator restart so stale queue messages and worker streams from an
-- older generation can never mutate the current run.
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS attempt bigint NOT NULL DEFAULT 0;

-- Last lifecycle write timestamp; refreshed by guarded transitions and worker
-- heartbeats and used by the stale-job recovery sweep.
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS updated_date timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP;

-- Failure reason for the most recent failed generation.
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS last_error text;

-- Append-only state transition history per job. Every cancel/restart/stage
-- transition writes one row, giving an auditable before/after trail.
CREATE TABLE IF NOT EXISTS job_status_history
(
    id          bigserial PRIMARY KEY,
    job_id      integer      NOT NULL,
    guid        varchar(128) NOT NULL,
    attempt     bigint       NOT NULL DEFAULT 0,
    from_status varchar(64),
    to_status   varchar(64)  NOT NULL,
    reason      varchar(512),
    created_at  timestamp    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS job_status_history_job_id_index
    ON job_status_history (job_id, id DESC);

CREATE INDEX IF NOT EXISTS job_status_history_guid_index
    ON job_status_history (guid, id DESC);

-- Supports the recovery sweep and the status-filtered job queries.
CREATE INDEX IF NOT EXISTS jobs_status_updated_index
    ON jobs (status, updated_date);
