# Takt

Self-hosted, single-binary distributed scheduled task & HTTP probe platform written in Go, backed by PostgreSQL with an embedded React + TypeScript console, remote gRPC worker agents, and Prometheus observability.

## Features (M3 — `0.3.0-m3`)

- **Reliable Scheduling Engine**: 5-field Cron + `@hourly`/`@daily`/`@weekly`/`@monthly`/`@every`, timezone-aware scheduling with bounded concurrent cron/location caches, `skip` / `queue` / `replace` overlap policies, and database-level `(job_id, scheduled_at)` idempotency.
- **Safe Concurrency & Crash Recovery**: PostgreSQL `FOR UPDATE SKIP LOCKED` run claiming (`~4,793 runs/s` across 8 concurrent workers in local PG16 benchmarks), bounded worker pool, heartbeat lease renewal, zombie lease reaper, exponential retry backoff, and graceful shutdown draining.
- **Distributed Remote gRPC Worker Agents (`proto/agent/v1` + `internal/agent`)**:
  - Run `takt agent` on remote hosts with zero PostgreSQL credentials required.
  - Bidirectional HTTP/2 gRPC streaming for registration, heartbeats, least-loaded label routing (`target_labels` matched atomically via PostgreSQL JSONB `@>` + `FOR UPDATE SKIP LOCKED`), live log streaming into `logbus`/SSE, real-time `CancelRun` propagation, and automatic failover to healthy peers on disconnect.
- **Observability & Diagnostics (`internal/telemetry`)**:
  - Prometheus `/metrics` exposition endpoint (scheduler lag & DB claim histograms, active local/remote runs, online agents, failovers, alerts, HTTP requests, Go runtime gauges).
  - W3C `traceparent` trace/span propagation across HTTP API, local runner, and remote gRPC agent logs.
  - Guarded `/debug/pprof/*` endpoints (disabled by default; gated behind auth middleware when enabled).
- **Security by Default**:
  - `shell` executor disabled by default (`TAKT_ENABLE_SHELL=false`) on both server and agents, with cross-platform process-group timeout termination (Unix `Setpgid` + `kill(-pid, SIGKILL)`; Windows Win32 Job Objects).
  - `http_probe` & alert webhooks protected by anti-SSRF validation (DNS resolution check on all A/AAAA records before dialing IP directly, proxy ignored, redirect hops validated).
  - **AES-256-GCM Secrets Vault** (`TAKT_SECRET_KEY`): `${{secrets.NAME}}` placeholders decrypted only on the server in memory and automatically scrubbed to `[REDACTED]` before persisting to PostgreSQL or streaming via SSE.
  - **Optional Authentication**: API `Bearer` token, HMAC-SHA256 `HttpOnly` session cookies (`TAKT_ADMIN_PASSWORD` / `TAKT_AUTH_TOKEN`), and optional gRPC `TAKT_AGENT_TOKEN`.
- **Multi-Channel Alerting & Storm Guard**: Webhook (HMAC `X-Takt-Signature`), Feishu, DingTalk, and Telegram notifications with per-(job, channel) sliding-window rate limiting and automatic recovery alerts.
- **Embedded Web Console (`go:embed`)**: React + TypeScript + Vite UI compiled straight into the single `takt` binary — Jobs with label routing, live dark SSE log terminal, Agents & telemetry overview, Alerts, and Secrets vault.

## Quick Start

```bash
# 1. Start PostgreSQL + Takt Server (builds web console & single binary inside Docker)
docker compose up -d --build

# Optional: also start a remote gRPC worker agent container
docker compose --profile agent up -d --build

# 2. Open the embedded console
open http://127.0.0.1:8090
```

Or run locally with the single binary:

```bash
make web-install
make build

# Terminal 1: Control plane server
TAKT_DATABASE_URL="postgres://takt:takt@127.0.0.1:5432/takt?sslmode=disable" \
TAKT_SECRET_KEY="change-me-to-a-long-random-passphrase" \
../bin/takt server

# Terminal 2: Remote gRPC worker agent (no DB credentials needed)
TAKT_SERVER_ADDR="127.0.0.1:9090" \
TAKT_AGENT_ID="edge-sg-1" \
TAKT_AGENT_LABELS="env=edge,region=sg" \
../bin/takt agent
```

## Verification & Benchmarks

```bash
# Unit tests with race detector
CGO_ENABLED=1 go test -race -count=1 ./...

# Full unit + PostgreSQL 16 integration tests + SKIP LOCKED concurrency benchmark
docker compose -p takt-test -f compose.test.yml up -d --wait
CGO_ENABLED=1 TAKT_TEST_DATABASE_URL="postgres://takt:takt@127.0.0.1:15432/takt_test?sslmode=disable" \
  go test -race -count=1 -v ./...
docker compose -p takt-test -f compose.test.yml down -v

# Scheduler CPU & allocation benchmarks
make bench
```

## License

MIT — see [LICENSE](LICENSE).
