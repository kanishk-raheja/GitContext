-- GitContext pipeline persistence schema, version 1.
-- Applied statement by statement inside one transaction by Database.initialize().
-- Keep comments free of statement terminators.
-- Timestamps: ISO-8601 UTC text with microseconds, e.g. 2026-01-01T00:00:01.000000+00:00
-- Structured data (errors, artifact id lists, metadata, event data): JSON text.
-- State and type value lists mirror the Python enums. Transition rules live in StateManager only.

CREATE TABLE schema_migrations (
    version     INTEGER PRIMARY KEY CHECK (version >= 1),
    description TEXT NOT NULL,
    applied_at  TEXT NOT NULL
);

CREATE TABLE pipeline_executions (
    execution_id        TEXT PRIMARY KEY CHECK (length(execution_id) > 0),
    pipeline_id         TEXT NOT NULL CHECK (length(pipeline_id) > 0),
    pipeline_type       TEXT NOT NULL
        CHECK (pipeline_type IN ('inbound', 'outbound', 'synchronization')),
    state               TEXT NOT NULL
        CHECK (state IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'RETRYING', 'CANCELLED', 'PAUSED')),
    repository_id       TEXT,
    idempotency_key     TEXT CHECK (idempotency_key IS NULL OR length(idempotency_key) > 0),
    current_stage       TEXT,
    retry_count         INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    last_error          TEXT,
    status_reason       TEXT,
    definition_snapshot TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    started_at          TEXT,
    completed_at        TEXT,
    -- Idempotency scope: one execution per (pipeline_id, idempotency_key).
    -- NULL keys are never equal, so executions without a key are unrestricted.
    UNIQUE (pipeline_id, idempotency_key)
);

CREATE INDEX idx_pipeline_executions_state ON pipeline_executions (state);
CREATE INDEX idx_pipeline_executions_pipeline ON pipeline_executions (pipeline_id, created_at);

CREATE TABLE stage_executions (
    stage_execution_id  TEXT PRIMARY KEY CHECK (length(stage_execution_id) > 0),
    execution_id        TEXT NOT NULL
        REFERENCES pipeline_executions (execution_id) ON DELETE RESTRICT,
    stage_name          TEXT NOT NULL CHECK (length(stage_name) > 0),
    state               TEXT NOT NULL
        CHECK (state IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'RETRYING', 'CANCELLED', 'PAUSED')),
    attempt_count       INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    current_attempt_id  TEXT,
    last_error          TEXT,
    status_reason       TEXT,
    input_artifact_ids  TEXT NOT NULL DEFAULT '[]',
    output_artifact_ids TEXT NOT NULL DEFAULT '[]',
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    started_at          TEXT,
    completed_at        TEXT,
    -- One aggregate record per stage per execution.
    UNIQUE (execution_id, stage_name),
    -- Parent key for composite foreign keys that must stay inside one execution.
    UNIQUE (stage_execution_id, execution_id),
    -- The current attempt, when set, must be an attempt of this very stage.
    FOREIGN KEY (current_attempt_id, stage_execution_id)
        REFERENCES stage_attempts (attempt_id, stage_execution_id) ON DELETE RESTRICT
);

CREATE INDEX idx_stage_executions_execution ON stage_executions (execution_id);
CREATE INDEX idx_stage_executions_state ON stage_executions (state);

CREATE TABLE stage_attempts (
    attempt_id          TEXT PRIMARY KEY CHECK (length(attempt_id) > 0),
    stage_execution_id  TEXT NOT NULL,
    execution_id        TEXT NOT NULL,
    attempt_number      INTEGER NOT NULL CHECK (attempt_number >= 1),
    status              TEXT NOT NULL
        CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'RETRYING', 'CANCELLED', 'PAUSED')),
    started_at          TEXT NOT NULL,
    completed_at        TEXT,
    error               TEXT,
    input_artifact_ids  TEXT NOT NULL DEFAULT '[]',
    output_artifact_ids TEXT NOT NULL DEFAULT '[]',
    -- The attempt, its stage and its execution must agree.
    FOREIGN KEY (stage_execution_id, execution_id)
        REFERENCES stage_executions (stage_execution_id, execution_id) ON DELETE RESTRICT,
    UNIQUE (stage_execution_id, attempt_number),
    UNIQUE (attempt_id, stage_execution_id),
    UNIQUE (attempt_id, execution_id)
);

CREATE INDEX idx_stage_attempts_stage ON stage_attempts (stage_execution_id, attempt_number);

CREATE TABLE artifact_metadata (
    artifact_id      TEXT PRIMARY KEY CHECK (length(artifact_id) > 0),
    execution_id     TEXT NOT NULL,
    producing_stage  TEXT NOT NULL,
    attempt_id       TEXT NOT NULL,
    artifact_type    TEXT NOT NULL CHECK (length(artifact_type) > 0),
    storage_ref      TEXT NOT NULL CHECK (length(storage_ref) > 0),
    size_bytes       INTEGER CHECK (size_bytes IS NULL OR size_bytes >= 0),
    checksum_sha256  TEXT,
    metadata         TEXT NOT NULL DEFAULT '{}',
    created_at       TEXT NOT NULL,
    -- Metadata only. The bytes live in an artifact store (not in this database).
    FOREIGN KEY (execution_id, producing_stage)
        REFERENCES stage_executions (execution_id, stage_name) ON DELETE RESTRICT,
    FOREIGN KEY (attempt_id, execution_id)
        REFERENCES stage_attempts (attempt_id, execution_id) ON DELETE RESTRICT
);

CREATE INDEX idx_artifact_metadata_execution ON artifact_metadata (execution_id, producing_stage);
CREATE INDEX idx_artifact_metadata_attempt ON artifact_metadata (attempt_id);

CREATE TABLE execution_events (
    sequence            INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id            TEXT NOT NULL UNIQUE CHECK (length(event_id) > 0),
    execution_id        TEXT NOT NULL
        REFERENCES pipeline_executions (execution_id) ON DELETE RESTRICT,
    stage_execution_id  TEXT,
    attempt_id          TEXT,
    event_type          TEXT NOT NULL CHECK (length(event_type) > 0),
    previous_state      TEXT
        CHECK (previous_state IS NULL OR previous_state IN
            ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'RETRYING', 'CANCELLED', 'PAUSED')),
    new_state           TEXT
        CHECK (new_state IS NULL OR new_state IN
            ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'RETRYING', 'CANCELLED', 'PAUSED')),
    occurred_at         TEXT NOT NULL,
    data                TEXT NOT NULL DEFAULT '{}',
    CHECK (attempt_id IS NULL OR stage_execution_id IS NOT NULL),
    -- A NULL stage_execution_id (pipeline-level event) skips these checks by design.
    FOREIGN KEY (stage_execution_id, execution_id)
        REFERENCES stage_executions (stage_execution_id, execution_id) ON DELETE RESTRICT,
    FOREIGN KEY (attempt_id, stage_execution_id)
        REFERENCES stage_attempts (attempt_id, stage_execution_id) ON DELETE RESTRICT
);

CREATE INDEX idx_execution_events_execution ON execution_events (execution_id, occurred_at, sequence);
CREATE INDEX idx_execution_events_stage ON execution_events (stage_execution_id, occurred_at, sequence);
CREATE INDEX idx_execution_events_attempt ON execution_events (attempt_id);
