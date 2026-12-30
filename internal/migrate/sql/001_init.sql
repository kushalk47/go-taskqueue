CREATE TABLE jobs (
    id              text PRIMARY KEY,
    queue           text        NOT NULL,
    type            text        NOT NULL,
    payload         bytea       NOT NULL DEFAULT '',
    priority        integer     NOT NULL DEFAULT 0,
    status          text        NOT NULL CHECK (status IN ('scheduled', 'pending', 'leased', 'succeeded', 'dead')),
    attempts        integer     NOT NULL DEFAULT 0,
    max_attempts    integer     NOT NULL,
    run_at          timestamptz NOT NULL,
    lease_token     text        NOT NULL DEFAULT '',
    lease_expires_at timestamptz,
    worker_id       text        NOT NULL DEFAULT '',
    last_error      text        NOT NULL DEFAULT '',
    idempotency_key text        NOT NULL DEFAULT '',
    trace_context   jsonb       NOT NULL DEFAULT '{}',
    created_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL
);

-- One job per idempotency key within a queue.
CREATE UNIQUE INDEX jobs_idempotency ON jobs (queue, idempotency_key) WHERE idempotency_key <> '';

-- Serves the lease query: highest priority first, then oldest.
CREATE INDEX jobs_ready ON jobs (queue, priority DESC, run_at, created_at) WHERE status = 'pending';

-- Serves the reaper.
CREATE INDEX jobs_lease_expiry ON jobs (lease_expires_at) WHERE status = 'leased';

-- Serves the reconcile sweep for delayed jobs.
CREATE INDEX jobs_scheduled ON jobs (run_at) WHERE status = 'scheduled';
