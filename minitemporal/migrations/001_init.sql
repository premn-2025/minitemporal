-- mini-temporal core schema.
--
-- Concurrency model (see docs/ARCHITECTURE.md):
--   * Every state transition of a run happens while holding that run's row lock
--     (SELECT ... FOR UPDATE on workflow_runs). That lock is the serialization point
--     of the per-run state machine and makes workflow_events.seq gap-free.
--   * Operations that WAIT for locks always take them in the order run -> task.
--   * Claiming and lease reaping never wait: they use FOR UPDATE ... SKIP LOCKED,
--     so they cannot participate in a deadlock cycle.

CREATE TABLE workflow_definitions (
    tenant_id   text        NOT NULL,
    name        text        NOT NULL,
    version     integer     NOT NULL,
    spec        jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, name, version)
);

CREATE TABLE workflow_runs (
    id                uuid        PRIMARY KEY,
    tenant_id         text        NOT NULL,
    workflow_name     text        NOT NULL,
    workflow_version  integer     NOT NULL,
    status            text        NOT NULL
        CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED')),
    input             jsonb       NOT NULL,
    output            jsonb,
    error             text,
    idempotency_key   text,
    next_seq          integer     NOT NULL DEFAULT 1,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    completed_at      timestamptz,
    FOREIGN KEY (tenant_id, workflow_name, workflow_version)
        REFERENCES workflow_definitions (tenant_id, name, version),
    -- NULL keys are distinct, so runs without a key never collide.
    UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX workflow_runs_tenant_created ON workflow_runs (tenant_id, created_at DESC);
CREATE INDEX workflow_runs_tenant_status ON workflow_runs (tenant_id, status);

-- Append-only event log. (run_id, seq) is gap-free because seq is allocated
-- from workflow_runs.next_seq under the run row lock.
CREATE TABLE workflow_events (
    id          bigserial   PRIMARY KEY,
    run_id      uuid        NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    seq         integer     NOT NULL,
    type        text        NOT NULL,
    step_id     text,
    payload     jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, seq)
);

-- One row per (run, step). Retries reuse the row and bump `attempt`.
CREATE TABLE tasks (
    id                uuid        PRIMARY KEY,
    run_id            uuid        NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    tenant_id         text        NOT NULL,
    step_id           text        NOT NULL,
    activity          text        NOT NULL,
    queue             text        NOT NULL,
    status            text        NOT NULL
        CHECK (status IN ('SCHEDULED', 'RUNNING', 'COMPLETED', 'DEAD', 'CANCELLED')),
    input             jsonb       NOT NULL,
    output            jsonb,
    last_error        text,
    attempt           integer     NOT NULL DEFAULT 0,
    max_attempts      integer     NOT NULL,
    retry_policy      jsonb       NOT NULL,
    timeout_seconds   double precision NOT NULL,
    available_at      timestamptz NOT NULL DEFAULT now(),
    lease_owner       text,
    lease_token       uuid,       -- fencing token: rotated on every claim
    lease_expires_at  timestamptz,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, step_id)
);
CREATE INDEX tasks_claimable ON tasks (queue, available_at) WHERE status = 'SCHEDULED';
CREATE INDEX tasks_leased ON tasks (lease_expires_at) WHERE status = 'RUNNING';

CREATE TABLE dead_letters (
    id           bigserial   PRIMARY KEY,
    task_id      uuid        NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    run_id       uuid        NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    tenant_id    text        NOT NULL,
    step_id      text        NOT NULL,
    activity     text        NOT NULL,
    error        text,
    error_type   text,
    attempts     integer     NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    resolved_at  timestamptz
);
CREATE INDEX dead_letters_open ON dead_letters (tenant_id, created_at DESC) WHERE resolved_at IS NULL;
