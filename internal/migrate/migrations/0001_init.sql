-- Core schema for relayq: queues, jobs, attempts, dependencies and workers.

CREATE TABLE IF NOT EXISTS queues (
    name text PRIMARY KEY,
    description text NOT NULL DEFAULT '',
    default_max_attempts int NOT NULL DEFAULT 3 CHECK (default_max_attempts >= 1),
    created_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO queues (name, description)
VALUES ('default', 'Default queue')
ON CONFLICT (name) DO NOTHING;

CREATE TABLE IF NOT EXISTS jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    queue text NOT NULL REFERENCES queues (name),
    kind text NOT NULL DEFAULT 'echo',
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    state text NOT NULL CHECK (state IN ('blocked', 'scheduled', 'queued', 'running', 'completed', 'failed', 'dead', 'cancelled')),
    priority int NOT NULL DEFAULT 0 CHECK (priority BETWEEN -1000 AND 1000),
    run_at timestamptz NOT NULL DEFAULT now(),
    attempt int NOT NULL DEFAULT 0,
    max_attempts int NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    timeout_ms int NOT NULL DEFAULT 30000 CHECK (timeout_ms BETWEEN 100 AND 3600000),
    idempotency_key text,
    unique_key text,
    last_error text,
    result jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    leased_by text,
    lease_expires_at timestamptz,
    heartbeat_at timestamptz,
    cancel_requested boolean NOT NULL DEFAULT false,
    workflow_id uuid,
    workflow_step text
);

-- Idempotency: one job per key, ever.
CREATE UNIQUE INDEX IF NOT EXISTS jobs_idempotency_key_uidx
    ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;

-- Uniqueness: one active job per unique key. Terminal rows do not block new jobs.
CREATE UNIQUE INDEX IF NOT EXISTS jobs_active_unique_key_uidx
    ON jobs (unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('blocked', 'scheduled', 'queued', 'running');

-- Claim path: find ready jobs by priority, then run_at.
CREATE INDEX IF NOT EXISTS jobs_claim_idx
    ON jobs (priority DESC, run_at ASC, id ASC)
    WHERE state IN ('queued', 'scheduled');

-- Reclaim path: find expired leases.
CREATE INDEX IF NOT EXISTS jobs_lease_idx
    ON jobs (lease_expires_at) WHERE state = 'running';

CREATE INDEX IF NOT EXISTS jobs_queue_state_idx ON jobs (queue, state);
CREATE INDEX IF NOT EXISTS jobs_created_idx ON jobs (created_at DESC);
CREATE INDEX IF NOT EXISTS jobs_finished_idx ON jobs (finished_at DESC) WHERE finished_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS job_dependencies (
    job_id uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    depends_on_job_id uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    PRIMARY KEY (job_id, depends_on_job_id)
);

CREATE INDEX IF NOT EXISTS job_dependencies_dep_idx ON job_dependencies (depends_on_job_id);

CREATE TABLE IF NOT EXISTS job_attempts (
    id bigserial PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt int NOT NULL,
    worker_id text NOT NULL DEFAULT '',
    status text NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'succeeded', 'failed', 'cancelled', 'lost')),
    error text,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    duration_ms bigint
);

CREATE INDEX IF NOT EXISTS job_attempts_job_idx ON job_attempts (job_id, attempt);

CREATE TABLE IF NOT EXISTS workers (
    id text PRIMARY KEY,
    hostname text NOT NULL DEFAULT '',
    started_at timestamptz NOT NULL DEFAULT now(),
    last_heartbeat_at timestamptz NOT NULL DEFAULT now(),
    stopped_at timestamptz,
    concurrency int NOT NULL DEFAULT 1
);
