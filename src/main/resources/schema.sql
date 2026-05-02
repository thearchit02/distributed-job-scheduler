-- Distributed Job Scheduler – PostgreSQL schema
-- Idempotent: safe to re-run on every startup.

CREATE TABLE IF NOT EXISTS jobs (
    id             VARCHAR(36)   PRIMARY KEY,
    type           VARCHAR(100)  NOT NULL,
    status         VARCHAR(20)   NOT NULL DEFAULT 'PENDING',
    retry_count    INTEGER       NOT NULL DEFAULT 0,
    max_retries    INTEGER       NOT NULL DEFAULT 3,
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    started_at     TIMESTAMPTZ,
    completed_at   TIMESTAMPTZ,
    failure_reason TEXT,

    -- JSON columns for flexible schema-less payload and checkpoint data
    payload        JSONB         NOT NULL DEFAULT '{}',
    checkpoint     JSONB         NOT NULL DEFAULT '{}'
);

-- Fast lookup by status (used by resume query at startup)
CREATE INDEX IF NOT EXISTS idx_jobs_status
    ON jobs (status);

-- Fast lookup by type (useful for monitoring queries)
CREATE INDEX IF NOT EXISTS idx_jobs_type_status
    ON jobs (type, status);

-- Partial index for resumable jobs – tiny index, very fast restart scan
CREATE INDEX IF NOT EXISTS idx_jobs_resumable
    ON jobs (created_at ASC)
    WHERE status IN ('PENDING', 'RUNNING', 'FAILED');
