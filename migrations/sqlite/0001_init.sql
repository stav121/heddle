-- Heddle store schema, SQLite. Timestamps are UTC text in a fixed-width
-- RFC 3339 form (2026-12-03T12:00:00.000000Z), so text order is time order.
-- Ids are ULID text. JSON is text.

-- One row per distinct definition a run used (ADR-009).
CREATE TABLE definition_snapshots (
    hash        TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL,
    origin      TEXT NOT NULL,          -- file | code
    origin_ref  TEXT,                   -- file path, or binary version for code
    definition  TEXT NOT NULL,          -- canonical JSON
    created_at  TEXT NOT NULL
);

CREATE TABLE dag_runs (
    id              TEXT PRIMARY KEY,
    workflow_id     TEXT NOT NULL,
    logical_date    TEXT NOT NULL,
    state           TEXT NOT NULL,
    trigger         TEXT NOT NULL,      -- scheduled | manual | catchup | backfill | retry
    params          TEXT NOT NULL,
    definition_hash TEXT NOT NULL REFERENCES definition_snapshots(hash),
    retry_of        TEXT REFERENCES dag_runs(id),
    queued_at       TEXT NOT NULL,
    started_at      TEXT,
    finished_at     TEXT,
    error           TEXT
);

-- At most one scheduled, catch-up or backfill run per slot, which makes
-- catch-up and backfill idempotent. Manual runs and retries may repeat a slot.
CREATE UNIQUE INDEX dag_runs_slot ON dag_runs (workflow_id, logical_date)
    WHERE trigger IN ('scheduled', 'catchup', 'backfill');
CREATE INDEX dag_runs_by_workflow ON dag_runs (workflow_id, logical_date);
CREATE INDEX dag_runs_by_state ON dag_runs (state);

-- One row per node attempt. k_* columns are what the kernel reported
-- (tasklet RunRecord / StepState); some stay NULL until tasklet 0.8.0.
CREATE TABLE node_runs (
    node_run_id     TEXT NOT NULL,
    attempt         INTEGER NOT NULL,
    dag_run_id      TEXT NOT NULL REFERENCES dag_runs(id),
    node_id         TEXT NOT NULL,
    state           TEXT NOT NULL,
    queued_at       TEXT,
    started_at      TEXT,
    finished_at     TEXT,
    error           TEXT,
    map_index       INTEGER,            -- reserved for dynamic node expansion (ADR-008)
    k_task_id       INTEGER,
    k_run_id        INTEGER,
    k_step_attempts INTEGER,
    k_trigger       TEXT,
    k_scheduled_for TEXT,
    k_started_at    TEXT,
    k_finished_at   TEXT,
    PRIMARY KEY (node_run_id, attempt)
);
CREATE INDEX node_runs_by_dag_run ON node_runs (dag_run_id, node_id, attempt);

CREATE TABLE node_run_logs (
    node_run_id TEXT NOT NULL,
    attempt     INTEGER NOT NULL,
    seq         INTEGER NOT NULL,
    at          TEXT NOT NULL,
    level       TEXT NOT NULL,
    message     TEXT NOT NULL,
    PRIMARY KEY (node_run_id, attempt, seq)
);

CREATE TABLE node_outputs (
    dag_run_id TEXT NOT NULL REFERENCES dag_runs(id),
    node_id    TEXT NOT NULL,
    key        TEXT NOT NULL,
    value      TEXT NOT NULL,
    PRIMARY KEY (dag_run_id, node_id, key)
);

-- The last slot per workflow that completed successfully; drives catch-up.
CREATE TABLE watermarks (
    workflow_id  TEXT PRIMARY KEY,
    logical_date TEXT NOT NULL,
    updated_at   TEXT NOT NULL
);
