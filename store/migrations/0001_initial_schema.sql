-- Agrafal Phase 4 & 5 PostgreSQL persistence schema

CREATE TABLE IF NOT EXISTS workflow_runs (
    run_id            TEXT        PRIMARY KEY,
    workflow_name     TEXT        NOT NULL,
    workflow_id       TEXT        NOT NULL,
    status            TEXT        NOT NULL,
    idempotency_key   TEXT        UNIQUE,
    input_context     JSONB       NOT NULL DEFAULT '{}'::jsonb,
    context_snapshot  JSONB       NOT NULL DEFAULT '{}'::jsonb,
    total_duration_ms BIGINT      NOT NULL DEFAULT 0,
    error_message     TEXT,
    created_at_ms     BIGINT      NOT NULL,
    updated_at_ms     BIGINT      NOT NULL,
    finished_at_ms    BIGINT
);

CREATE INDEX IF NOT EXISTS idx_workflow_runs_workflow_created
    ON workflow_runs (workflow_name, created_at_ms DESC);

CREATE INDEX IF NOT EXISTS idx_workflow_runs_status
    ON workflow_runs (status);

CREATE TABLE IF NOT EXISTS run_node_states (
    run_id        TEXT   NOT NULL REFERENCES workflow_runs(run_id) ON DELETE CASCADE,
    node_id       TEXT   NOT NULL,
    status        TEXT   NOT NULL,
    attempts      INT    NOT NULL DEFAULT 0,
    duration_ms   BIGINT NOT NULL DEFAULT 0,
    error         TEXT,
    skip_reason   TEXT,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (run_id, node_id)
);

CREATE TABLE IF NOT EXISTS job_queue (
    run_id        TEXT   PRIMARY KEY REFERENCES workflow_runs(run_id) ON DELETE CASCADE,
    workflow_name TEXT   NOT NULL,
    available_at  BIGINT NOT NULL,
    locked_by     TEXT,
    locked_at     BIGINT,
    attempts      INT    NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_job_queue_claimable
    ON job_queue (available_at ASC)
    WHERE locked_by IS NULL;
