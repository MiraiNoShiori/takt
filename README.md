# Takt

<p align="center">
  <strong>Self-hosted, single-binary distributed scheduled task &amp; HTTP probe platform in Go.</strong>
</p>

<p align="center">
  <a href="https://github.com/MiraiNoShiori/takt/actions/workflows/ci.yml">
    <img src="https://github.com/MiraiNoShiori/takt/actions/workflows/ci.yml/badge.svg" alt="CI">
  </a>
  <a href="https://github.com/MiraiNoShiori/takt/releases">
    <img src="https://img.shields.io/github/v/release/MiraiNoShiori/takt?display_name=tag" alt="Release">
  </a>
  <a href="go.mod">
    <img src="https://img.shields.io/github/go-mod/go-version/MiraiNoShiori/takt" alt="Go Version">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/github/license/MiraiNoShiori/takt" alt="License">
  </a>
</p>

<p align="center">
  English | <a href="./README.zh-CN.md">简体中文</a> | <a href="./CHANGELOG.md">Changelog</a> | <a href="./devlog.md">Engineering Devlog</a>
</p>

---

**Takt** bridges the gap between brittle single-host `cron` scripts and heavy JVM/cluster schedulers. It ships as one statically linked Go binary with an embedded React + TypeScript console (`go:embed`), backed by PostgreSQL for lock-free distributed claiming (`FOR UPDATE SKIP LOCKED`), and scales across remote hosts via bidirectional gRPC worker agents that require zero database credentials.

## Why Takt

- **Single binary, minimal footprint**: Control plane, REST + SSE API, gRPC agent hub, Prometheus `/metrics`, and the ~84 KB gzip web console are compiled into one executable (`takt`).
- **PostgreSQL-native coordination**: Uses `(job_id, scheduled_at)` unique constraints for schedule idempotency, `FOR UPDATE SKIP LOCKED` for multi-worker claiming without duplicate execution, and JSONB `@>` matching for agent label routing. No ZooKeeper, etcd, or message broker required for single-node or multi-node core scheduling.
- **Security by default**: `shell` execution, private-IP HTTP probing, and `pprof` endpoints are all **off by default**. Secrets stay encrypted at rest with AES-256-GCM and are automatically scrubbed to `[REDACTED]` before logs are persisted or streamed.
- **Zero-DB-credential remote workers**: Edge or multi-region nodes run `takt agent` over a single outbound HTTP/2 gRPC stream (`:9090`), with automatic heartbeat lease renewal, live log streaming, control-plane cancellation, and instant disconnect failover.

## Architecture

```mermaid
flowchart LR
    UI["Embedded Web Console (React + TS via go:embed)"] -->|REST + SSE :8090| API["HTTP API & Auth Middleware"]
    API --> SVC["Service Layer & AES-256-GCM Vault"]
    SVC --> PG[("PostgreSQL 16 (SKIP LOCKED / JSONB @> / Leases)")]
    SCH["Scheduler & Lease Reaper (cronCache + locCache)"] --> PG
    PG --> LR["Local Runner Pool (http_probe / guarded shell)"]
    PG --> HUB["Remote Agent Hub (gRPC :9090)"]
    HUB <-->|Bidirectional gRPC Stream| AG1["takt agent (env=edge, region=sg)"]
    HUB <-->|Bidirectional gRPC Stream| AG2["takt agent (env=prod, zone=eu)"]
    LR --> BUS["LogBus (MemoryBroker / Optional Redis RESP2)"]
    HUB --> BUS
    BUS -->|Live SSE| API
    LR --> AL["Alert Dispatcher (Webhook / Feishu / DingTalk / Telegram)"]
    HUB --> AL
    API --> MET["Prometheus /metrics & Guarded /debug/pprof"]
```

## Core Capabilities

| Area | Highlights |
| --- | --- |
| **Scheduling Engine** | 5-field Cron, `@hourly`/`@daily`/`@weekly`/`@monthly`/`@every`, IANA timezones, `skip` / `queue` / `replace` overlap policies, bounded concurrent `cronCache` & `locCache`, database-level idempotent schedule slots |
| **Concurrency & Recovery** | PostgreSQL `FOR UPDATE SKIP LOCKED` run claiming, bounded worker pool, heartbeat lease renewal, zombie lease reaper, exponential retry backoff, graceful shutdown draining |
| **Remote gRPC Agents** | `proto/agent/v1` bidirectional stream over HTTP/2, optional Bearer `TAKT_AGENT_TOKEN`, least-loaded label routing (`jobs.target_labels`), real-time `CancelRun` propagation, instant `RequeueRun` failover on disconnect |
| **Observability** | Pure-stdlib Prometheus `0.0.4` `/metrics` endpoint, W3C `traceparent` propagation across HTTP/local/remote logs, guarded `/debug/pprof/*` |
| **Secrets & Auth** | AES-256-GCM encrypted Secrets Vault (`TAKT_SECRET_KEY`), server-side `${{secrets.NAME}}` expansion, automatic `[REDACTED]` log scrubbing, optional Bearer token + HMAC-SHA256 `HttpOnly` session cookies |
| **Alerting & Storm Guard** | Signed Webhook (`X-Takt-Signature`), Feishu, DingTalk, and Telegram channels with per-(job, channel) sliding-window rate limiting and automatic recovery alerts |
| **Log Streaming** | In-memory `MemoryBroker` by default; optional zero-dependency RESP2 `RedisBroker` (`TAKT_REDIS_ADDR`) for multi-node SSE fan-out |

## Security Defaults

| Control | Default | Behavior |
| --- | --- | --- |
| `TAKT_ENABLE_SHELL` | `false` | Shell executor is disabled on both server and remote agents unless explicitly enabled. When enabled, timeouts terminate the entire process group (Unix `Setpgid` + `kill(-pid, SIGKILL)`; Windows Win32 Job Objects). |
| `TAKT_HTTP_ALLOW_PRIVATE` | `false` | `http_probe` and alert webhooks resolve all A/AAAA records first, reject loopback/private/link-local/metadata ranges, dial the validated IP directly, bypass env proxies, and re-validate every redirect hop. |
| `TAKT_ENABLE_PPROF` | `false` | `/debug/pprof/*` is unmounted by default and automatically gated behind auth middleware when enabled. |
| Secret Redaction | Always on | Secrets are decrypted only in server memory and scrubbed to `[REDACTED]` before database persistence or SSE delivery. |

## Quick Start

### Option 1: Docker Compose (fastest)

```bash
# Start PostgreSQL + Takt Server (builds embedded console and binary inside Docker)
docker compose up -d --build

# Optional: also start a demo remote gRPC worker agent container
docker compose --profile agent up -d --build

# Open the embedded Web Console
# http://127.0.0.1:8090
```

### Option 2: Prebuilt Single Binary

Download the archive for your OS/architecture from [GitHub Releases](https://github.com/MiraiNoShiori/takt/releases), verify `SHA256SUMS.txt`, and run:

```bash
# Terminal 1: Control plane server (HTTP :8090, gRPC :9090)
export TAKT_DATABASE_URL="postgres://takt:takt@127.0.0.1:5432/takt?sslmode=disable"
export TAKT_SECRET_KEY="change-me-to-a-long-random-passphrase"
./takt server

# Terminal 2: Remote gRPC worker agent (no PostgreSQL credentials required)
export TAKT_SERVER_ADDR="127.0.0.1:9090"
export TAKT_AGENT_ID="edge-sg-1"
export TAKT_AGENT_LABELS="env=edge,region=sg"
./takt agent
```

### Option 3: Build from Source

Requires Go (see `go.mod`) and Node.js 22+ for the embedded web console:

```bash
make web-install
make build
../bin/takt version
```

CLI subcommands: `takt server` (default), `takt agent`, `takt migrate`, `takt version`.

## Benchmarks & Verification

All measurements below were collected on Windows 11 `amd64` (AMD Ryzen 7 5700X, Go `1.27.4`, Docker `postgres:16-alpine`).

### 1. Scheduler Tick Optimization (`make bench`)

| Benchmark | Before Cache | After `cronCache` + `locCache` | Delta |
| --- | --- | --- | --- |
| `BenchmarkSchedulerTick100DueJobs-16` | `70,124 ns/op`, `20,800 B/op`, `800 allocs/op` | `33,774 ns/op`, `1,600 B/op`, `100 allocs/op` | **-51.8% CPU (2.08x)**, **-92.3% B/op**, **-87.5% allocs** |

### 2. PostgreSQL 16 Concurrent `SKIP LOCKED` Claim Throughput

`TestPostgres_M3HighConcurrencyClaimLatency` (200 due runs, 8 concurrent workers, batch size 4):

| Metric | Measured Result |
| --- | --- |
| Total drain time | `42 ms` |
| Effective claim throughput | `4,792.8 runs/s` |
| Claim SQL queries / duplicate claims | `52` queries / `0` duplicates |
| Per-claim query latency | `P50 = 1.59 ms`, `P95 = 31.52 ms`, `P99 = 37.89 ms` |

### 3. Reproducing Locally

```bash
# Unit tests with race detector
CGO_ENABLED=1 go test -race -count=1 ./...

# Full unit + PostgreSQL 16 integration suite (11 packages / 39 tests)
docker compose -p takt-test -f compose.test.yml up -d --wait
CGO_ENABLED=1 TAKT_TEST_DATABASE_URL="postgres://takt:takt@127.0.0.1:15432/takt_test?sslmode=disable" \
  go test -race -count=1 -v ./...
docker compose -p takt-test -f compose.test.yml down -v

# Scheduler CPU & allocation benchmarks
make bench
```

## Key Configuration

See [.env.example](.env.example) for the full list.

| Variable | Default | Purpose |
| --- | --- | --- |
| `TAKT_HTTP_ADDR` | `:8090` | HTTP API, SSE stream, embedded console, and `/metrics` bind address |
| `TAKT_GRPC_ADDR` | `:9090` | gRPC bidirectional stream listener for remote `takt agent` workers |
| `TAKT_DATABASE_URL` | `postgres://...` | PostgreSQL connection DSN (server only) |
| `TAKT_SECRET_KEY` | *(empty)* | Passphrase for AES-256-GCM Secrets Vault & Alert channel credentials |
| `TAKT_ADMIN_PASSWORD` / `TAKT_AUTH_TOKEN` | *(empty)* | Enable console cookie login and/or API Bearer token authentication |
| `TAKT_AGENT_TOKEN` | *(empty)* | Shared Bearer token required by remote gRPC agents |
| `TAKT_REDIS_ADDR` | *(empty)* | Optional Redis `host:port` for multi-node SSE log fan-out |
| `TAKT_METRICS_ENABLED` | `true` | Expose Prometheus `/metrics` endpoint |
| `TAKT_SERVER_ADDR` / `TAKT_AGENT_ID` / `TAKT_AGENT_LABELS` | `127.0.0.1:9090` / hostname / *(empty)* | Remote `takt agent` target control plane, identity, and `k=v` labels |

## Main HTTP Endpoints

- `GET /healthz`, `GET /metrics`, `GET /debug/pprof/*` (guarded)
- `GET/POST /api/v1/auth/{me,login,logout}`, `POST /api/v1/cron/preview`
- `GET/POST /api/v1/jobs`, `GET/PUT/DELETE /api/v1/jobs/{id}`, `POST /api/v1/jobs/{id}/trigger`, `GET /api/v1/jobs/{id}/runs`
- `GET /api/v1/runs`, `GET /api/v1/runs/{id}`, `POST /api/v1/runs/{id}/cancel`, `GET /api/v1/runs/{id}/logs`, `GET /api/v1/runs/{id}/logs/stream` (SSE)
- `GET/POST /api/v1/secrets`, `DELETE /api/v1/secrets/{id}`
- `GET/POST /api/v1/alert-channels`, `DELETE /api/v1/alert-channels/{id}`, `POST /api/v1/alert-channels/{id}/test`, `GET /api/v1/alert-events`
- `GET /api/v1/agents`, `GET /api/v1/metrics/summary`

## Project Layout

```text
cmd/takt/           CLI entrypoint (server, agent, migrate, version)
proto/agent/v1/     gRPC AgentService protocol definition & JSON codec
migrations/         PostgreSQL SQL schema migrations (0001..0003)
internal/
  agent/            gRPC Agent Hub (label routing, failover, cancel) & Agent client
  api/              chi HTTP router, REST handlers, SSE log streaming, embedded SPA
  config/           Typed server & agent environment configuration
  executor/         Anti-SSRF http_probe & process-group guarded shell executor
  logbus/           In-memory broker & zero-dependency RESP2 Redis Pub/Sub broker
  model/            Domain models and label matching helpers
  notify/           Webhook/Feishu/DingTalk/Telegram dispatcher & storm guard
  repository/       PostgreSQL pgx repository (SKIP LOCKED, leases, agents, secrets)
  runner/           Bounded local worker pool, retries, heartbeat renewal
  scheduler/        Cron/timezone parser with bounded caches & overlap policies
  security/         AES-256-GCM vault, redactor, Bearer/cookie auth
  service/          Business service orchestration
  telemetry/        Prometheus 0.0.4 metrics, W3C traceparent, guarded pprof
web/                React + TypeScript + Vite console embedded via go:embed
```

## License

MIT — see [LICENSE](LICENSE).
