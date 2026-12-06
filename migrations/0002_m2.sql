CREATE TABLE IF NOT EXISTS secrets (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    ciphertext TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alert_channels (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK (kind IN ('webhook', 'feishu', 'dingtalk', 'telegram')),
    config_ciphertext TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alert_events (
    id UUID PRIMARY KEY,
    job_id UUID REFERENCES jobs(id) ON DELETE SET NULL,
    job_name TEXT NOT NULL DEFAULT '',
    run_id UUID REFERENCES job_runs(id) ON DELETE SET NULL,
    channel_id UUID REFERENCES alert_channels(id) ON DELETE SET NULL,
    channel_name TEXT NOT NULL DEFAULT '',
    event_type TEXT NOT NULL CHECK (event_type IN ('failed', 'timed_out', 'recovered', 'test')),
    status TEXT NOT NULL CHECK (status IN ('sent', 'suppressed', 'failed')),
    message TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_alert_events_created
    ON alert_events (created_at DESC);

ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS alert_channel_ids JSONB NOT NULL DEFAULT '[]'::jsonb;

ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS alert_on_recovery BOOLEAN NOT NULL DEFAULT TRUE;
