ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS depends_on JSONB NOT NULL DEFAULT '[]'::jsonb;

ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS trigger_condition TEXT NOT NULL DEFAULT 'on_success'
    CHECK (trigger_condition IN ('on_success', 'on_failure', 'always'));

ALTER TABLE job_runs
    ADD COLUMN IF NOT EXISTS parent_run_id UUID;

ALTER TABLE job_runs
    DROP CONSTRAINT IF EXISTS job_runs_trigger_type_check;

ALTER TABLE job_runs
    ADD CONSTRAINT job_runs_trigger_type_check
    CHECK (trigger_type IN ('schedule', 'manual', 'dag'));

CREATE INDEX IF NOT EXISTS idx_jobs_depends_on
    ON jobs USING GIN (depends_on);

CREATE INDEX IF NOT EXISTS idx_job_runs_parent
    ON job_runs (parent_run_id)
    WHERE parent_run_id IS NOT NULL;
