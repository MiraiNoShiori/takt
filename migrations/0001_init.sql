CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS jobs (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK (kind IN ('http_probe', 'shell')),
    schedule TEXT NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    overlap_policy TEXT NOT NULL DEFAULT 'skip' CHECK (overlap_policy IN ('skip', 'queue', 'replace')),
    timeout_seconds INT NOT NULL DEFAULT 30 CHECK (timeout_seconds > 0),
    max_retries INT NOT NULL DEFAULT 0 CHECK (max_retries >= 0),
    spec JSONB NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    next_run_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobs_due
    ON jobs (next_run_at)
    WHERE enabled = TRUE AND next_run_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS job_runs (
    id UUID PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    trigger_type TEXT NOT NULL CHECK (trigger_type IN ('schedule', 'manual')),
    scheduled_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'timed_out', 'canceled')),
    attempt INT NOT NULL DEFAULT 1 CHECK (attempt > 0),
    worker_id TEXT,
    lease_until TIMESTAMPTZ,
    exit_code INT,
    error_message TEXT,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Prevents duplicate scheduled triggers across concurrent scheduler ticks/instances.
CREATE UNIQUE INDEX IF NOT EXISTS idx_job_runs_schedule_slot
    ON job_runs (job_id, scheduled_at)
    WHERE trigger_type = 'schedule';

-- Supports FOR UPDATE SKIP LOCKED worker claims in FIFO scheduled order.
CREATE INDEX IF NOT EXISTS idx_job_runs_claim
    ON job_runs (scheduled_at ASC)
    WHERE status = 'pending';

-- Supports lease expiration scans for zombie run recovery.
CREATE INDEX IF NOT EXISTS idx_job_runs_lease
    ON job_runs (lease_until ASC)
    WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_job_runs_job_created
    ON job_runs (job_id, created_at DESC);

CREATE TABLE IF NOT EXISTS run_logs (
    id BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES job_runs(id) ON DELETE CASCADE,
    seq BIGINT NOT NULL,
    stream TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'system')),
    content TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_run_logs_run_seq
    ON run_logs (run_id, seq ASC);
