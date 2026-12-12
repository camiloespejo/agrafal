-- Agrafal incremental ingestion watermarks

CREATE TABLE IF NOT EXISTS workflow_watermarks (
    workflow_name TEXT   NOT NULL,
    cursor_key    TEXT   NOT NULL,
    cursor_value  TEXT   NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (workflow_name, cursor_key)
);
