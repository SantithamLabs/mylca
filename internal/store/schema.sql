CREATE TABLE IF NOT EXISTS tasks (
    id                 TEXT NOT NULL PRIMARY KEY,
    repo_id            INTEGER NOT NULL,
    repo_full_name     TEXT NOT NULL,
    fork_repo_id       INTEGER,
    issue_number       INTEGER,
    pr_number          INTEGER,
    branch_name        TEXT,
    pr_base_ref        TEXT NOT NULL,
    is_bot_authored_pr INTEGER NOT NULL DEFAULT 0,
    generation         INTEGER NOT NULL DEFAULT 0,
    sprite_name        TEXT UNIQUE,
    last_pushed_sha    TEXT,
    model_alias        TEXT NOT NULL,
    ci_fix_attempts    INTEGER NOT NULL DEFAULT 0,
    ci_pause_notified  INTEGER NOT NULL DEFAULT 0,
    state              TEXT NOT NULL CHECK (state IN ('PROVISIONING', 'ACTIVE', 'DORMANT', 'DESTROYED')),
    destroy_reason     TEXT,
    last_active_at     TEXT NOT NULL,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_active_pr
    ON tasks(repo_id, pr_number) WHERE pr_number IS NOT NULL AND state != 'DESTROYED';

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_active_issue
    ON tasks(repo_id, issue_number) WHERE issue_number IS NOT NULL AND state != 'DESTROYED';

CREATE TABLE IF NOT EXISTS inbox (
    delivery_id        TEXT NOT NULL PRIMARY KEY,
    repo_id            INTEGER NOT NULL,
    event_type         TEXT NOT NULL,
    payload_json       TEXT NOT NULL,
    received_at        TEXT NOT NULL,
    retry_after        TEXT,
    routing_json       TEXT,
    processed_at       TEXT
);

CREATE INDEX IF NOT EXISTS idx_inbox_pending ON inbox(processed_at) WHERE processed_at IS NULL;

CREATE TABLE IF NOT EXISTS turns (
    id                 TEXT NOT NULL PRIMARY KEY,
    task_id            TEXT NOT NULL REFERENCES tasks(id),
    dedup_key          TEXT NOT NULL,
    trigger_type       TEXT NOT NULL,
    mode               TEXT NOT NULL CHECK (mode IN ('CODE', 'REVIEW', 'REPLY', 'NOTICE')),
    payload_json       TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED', 'SUPERSEDED')),
    queued_at          TEXT NOT NULL,
    ready_after        TEXT NOT NULL,
    started_at         TEXT,
    dispatched_at      TEXT,
    deadline_at        TEXT,
    finished_at        TEXT,
    error_message      TEXT,
    UNIQUE (task_id, dedup_key)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_turns_one_active
    ON turns(task_id) WHERE status = 'RUNNING';

CREATE TABLE IF NOT EXISTS turn_deferrals (
    turn_id          TEXT NOT NULL PRIMARY KEY REFERENCES turns(id),
    reason           TEXT NOT NULL,
    detail           TEXT NOT NULL,
    observed_at      TEXT NOT NULL,
    observation_json TEXT
);

CREATE TABLE IF NOT EXISTS scheduler_state (
    key        TEXT NOT NULL PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pending_acks (
    turn_id     TEXT NOT NULL PRIMARY KEY REFERENCES turns(id),
    sprite_name TEXT NOT NULL,
    created_at  TEXT NOT NULL
);

-- The notice ID identifies one pause cycle, even if the limit changes on restart.
CREATE TABLE IF NOT EXISTS ci_pauses (
    task_id   TEXT PRIMARY KEY REFERENCES tasks(id),
    notice_id TEXT NOT NULL UNIQUE REFERENCES turns(id)
);

CREATE TABLE IF NOT EXISTS ci_revisions (
    task_id  TEXT PRIMARY KEY REFERENCES tasks(id),
    revision INTEGER NOT NULL
);
