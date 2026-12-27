# Takt

<p align="center">
  <strong>Self-hosted, single-binary scheduled task, DAG workflow &amp; HTTP probe platform in Go.</strong>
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

**Takt** bridges the gap between brittle single-host `cron` scripts and heavy JVM/cluster schedulers. It ships as one statically linked Go binary (~13.4 MiB) with an embedded React + TypeScript console (`go:embed`), runs out of the box with a zero-dependency crash-safe `WALStore` (`--local`) or scales across nodes with PostgreSQL 16 (`FOR UPDATE SKIP LOCKED`), supports DAG workflow orchestration, and connects remote worker agents over an original zero-dependency framed TCP protocol (`TKT1`) requiring zero database credentials.

## Why Takt

- **Single binary, ultra-lean dependencies**: Only 3 direct Go dependencies (`uuid`, `pgx/v5`, `x/sys`). Control plane, Go stdlib `http.ServeMux` REST + SSE API, `TKT1` agent hub, Prometheus `/metrics`, and a lazy-split pre-compressed web console (`18.14 kB` / `6.14 kB` gzip entry chunk) compile into one `14.04 MB` executable.
- **Zero-DB standalone or PostgreSQL-native cluster**: Start instantly with `takt server --local` backed by an embedded crash-safe `WALStore` (`local://`, `file://`, `memory://`), or point `TAKT_DATABASE_URL` at PostgreSQL for lock-free distributed claiming (`FOR UPDATE SKIP LOCKED`), idempotent schedule slots, and JSONB `@>` label routing.
- **DAG workflow orchestration**: Chain jobs with `depends_on` and `trigger_condition` (`on_success`, `on_failure`, `always`), DFS cycle/missing-parent validation, `parent_run_id` lineage tracking, and terminal-state downstream dispatch across local and remote workers.
- **Security by default**: `shell` execution, private-IP HTTP probing, and `pprof` endpoints are all **off by default**. Secrets stay encrypted at rest with AES-256-GCM and are automatically scrubbed to `[REDACTED]` before logs are persisted or streamed.
- **Zero-DB-credential remote workers**: Edge or multi-region nodes run `takt agent` over a single outbound framed TCP multiplexed stream (`TKT1`, `:9090`), with constant-time token verification, heartbeat lease renewal, live log streaming, control-plane cancellation, and instant disconnect failover.

## Architecture

```mermaid
flowchart LR
    UI["Embedded Web Console (React + TS / pre-gzipped go:embed)"] -->|REST + SSE :8090| API["Stdlib http.ServeMux API & Auth Middleware"]
    API --> SVC["Service Layer, DAG Validator & AES-256-GCM Vault"]
    SVC --> STORE[("WALStore (--local) OR PostgreSQL 16 (SKIP LOCKED / JSONB @>)")]
    SCH["Scheduler & Lease Reaper (cronCache + locCache)"] --> STORE
    STORE --> LR["Local Runner Pool & DAG Propagator"]
    STORE --> HUB["Remote Agent Hub (TKT1 Framed TCP :9090)"]
    HUB <-->|TKT1 Bidirectional TCP Stream| AG1["takt agent (env=edge, region=sg)"]
    HUB <-->|TKT1 Bidirectional TCP Stream| AG2["takt agent (env=prod, zone=eu)"]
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
| **Scheduling Engine** | 5-field Cron, `@hourly`/`@daily`/`@weekly`/`@monthly`/`@every`, IANA timezones, `skip` / `queue` / `replace` overlap policies, bounded concurrent `cronCache` & `locCache`, idempotent schedule slots |
| **Dual Storage** | Zero-dependency embedded crash-safe `WALStore` (`local://`, `file://`, `memory://`, Windows-safe atomic compaction) + full PostgreSQL 16 `FOR UPDATE SKIP LOCKED` distributed backend |
| **DAG Workflows** | `depends_on` parent job links, `trigger_condition` (`on_success` / `on_failure` / `always`), DFS cycle & existence validation, `GET /api/v1/jobs/{id}/dag`, `parent_run_id` & `trigger_type=dag` lineage, terminal-state downstream dispatch |
| **Remote `TKT1` Agents** | Original zero-dependency bidirectional framed TCP protocol (`internal/transport`, `4 MiB` frame cap, `8s` handshake timeout), constant-time `TAKT_AGENT_TOKEN` auth, least-loaded label routing, real-time `CancelRun`, instant `RequeueRun` failover |
| **Observability & Bench** | Pure-stdlib Prometheus `0.0.4` `/metrics`, W3C `traceparent` propagation, guarded `/debug/pprof/*`, offline `takt bench` JSON micro-benchmark CLI |
| **Secrets & Auth** | AES-256-GCM encrypted Secrets Vault (`TAKT_SECRET_KEY`), server-side `${{secrets.NAME}}` expansion, automatic `[REDACTED]` log scrubbing, optional Bearer token + HMAC-SHA256 `HttpOnly` session cookies |
| **Alerting & Log Bus** | Signed Webhook (`X-Takt-Signature`), Feishu, DingTalk, Telegram channels with sliding-window storm guard and recovery alerts; in-memory `MemoryBroker` + optional zero-dependency RESP2 `RedisBroker` |

## Security Defaults

| Control | Default | Behavior |
| --- | --- | --- |
| `TAKT_ENABLE_SHELL` | `false` | Shell executor is disabled on both server and remote agents unless explicitly enabled. When enabled, timeouts terminate the entire process group (Unix `Setpgid` + `kill(-pid, SIGKILL)`; Windows Win32 Job Objects). |
| `TAKT_HTTP_ALLOW_PRIVATE` | `false` | `http_probe` and alert webhooks resolve all A/AAAA records first, reject loopback/private/link-local/metadata ranges, dial the validated IP directly, bypass env proxies, and re-validate every redirect hop. |
| `TAKT_ENABLE_PPROF` | `false` | `/debug/pprof/*` is unmounted by default and automatically gated behind auth middleware when enabled. |
| Secret Redaction | Always on | Secrets are decrypted only in server memory and scrubbed to `[REDACTED]` before database persistence or SSE delivery. |

## Quick Start

### Option 1: Zero-DB Standalone Mode (fastest, no Docker or PostgreSQL)

Download the binary for your OS/architecture from [GitHub Releases](https://github.com/MiraiNoShiori/takt/releases), verify `SHA256SUMS.txt`, and start immediately with the embedded `WALStore`:

```bash
# Starts HTTP console (:8090) + TKT1 Agent listener (:9090) backed by ./data/takt.wal
./takt server --local

# Or point to a custom WAL path / in-memory store:
# TAKT_DATABASE_URL="local://./my-takt.wal" ./takt server
# TAKT_DATABASE_URL="memory://" ./takt server
```

Open `http://127.0.0.1:8090` in your browser.

### Option 2: Docker Compose (PostgreSQL + Server + Optional Remote Agent)

```bash
# Start PostgreSQL + Takt Server (builds embedded console and binary inside Docker)
docker compose up -d --build

# Optional: also start a demo remote TKT1 worker agent container
docker compose --profile agent up -d --build

# Open the embedded Web Console
# http://127.0.0.1:8090
```

### Option 3: Distributed Binary Mode (PostgreSQL + Remote `TKT1` Agent)

```bash
# Terminal 1: Control plane server (HTTP :8090, TKT1 Agent TCP :9090)
export TAKT_DATABASE_URL="postgres://takt:takt@127.0.0.1:5432/takt?sslmode=disable"
export TAKT_SECRET_KEY="change-me-to-a-long-random-passphrase"
./takt server

# Terminal 2: Remote worker agent (no PostgreSQL credentials required)
export TAKT_SERVER_ADDR="127.0.0.1:9090"
export TAKT_AGENT_ID="edge-sg-1"
export TAKT_AGENT_LABELS="env=edge,region=sg"
./takt agent
```

### Option 4: Build from Source

Requires Go (see `go.mod`) and Node.js 22+ for the embedded web console:

```bash
make web-install
make build
../bin/takt version
../bin/takt bench
```

CLI subcommands: `takt server [--local]` (default), `takt agent`, `takt migrate [--local]`, `takt bench`, `takt version`.

## Benchmarks & Verification

All measurements below were collected on Windows 11 `amd64` (AMD Ryzen 7 5700X, Go `1.27.4`).

### 1. v0.4.0 Lightweighting vs v0.3.0

| Metric | v0.3.0 Baseline | v0.4.0 | Delta |
| --- | --- | --- | --- |
| Single binary (`windows/amd64`) | `19,635,712 B` (`18.73 MiB`) | **`14,041,088 B` (`13.39 MiB`)** | **-28.49% (-5.59 MB)** |
| `go.mod` direct / indirect deps | `4` direct / `9` indirect | **`3` direct / `5` indirect** | Removed `chi/v5`, `grpc`, `protobuf`, `genproto`, `x/net` |
| `go.sum` lines / modules | `33` lines / `19` modules | **`16` lines / `8` modules** | **-51.5% lines / -57.9% modules** |
| Initial web entry `index-*.js` | `268,350 B` (`81.06 kB` gzip) | **`18,144 B` (`6.14 kB` gzip)** | **-93.2% entry chunk** (+ `react-vendor` & 5 lazy chunks) |
| `GET /` wire payload (`gzip`) | `707 B` (raw, no `ETag`) | **`422 B` (`gzip` + `ETag` + `304`)** | **-40.3% wire bytes** |
| Zero-DB cold start (`local://`) | Failed (`exit 1`) | **`606.54 ms` to `/healthz` 200** | `18.02 MiB` WorkingSet RSS |

### 2. Core Micro-Benchmarks (`make bench` & `takt bench`)

| Benchmark | Measured Result | Allocations |
| --- | ---: | ---: |
| `BenchmarkParseCron-16` | `393.9 – 402.4 ns/op` | `256 B/op`, `9 allocs/op` |
| `BenchmarkCronNext-16` | `556.5 – 567.0 ns/op` | `0 B/op`, `0 allocs/op` |
| `BenchmarkSchedulerTick100DueJobs-16` | `34,930 – 35,335 ns/op` (`2.08x` vs uncached) | `1,600 B/op`, `100 allocs/op` |
| `BenchmarkTransportRoundtrip-16` (`TKT1` TCP) | `35,351 – 35,993 ns/op` | `256 – 258 B/op`, `9 allocs/op` |
| `BenchmarkWALStoreClaim-16` | `115,456 – 118,197 ns/op` | `14,403 – 14,411 B/op`, `46 allocs/op` |
| PostgreSQL 16 `SKIP LOCKED` (`200` runs / `8` workers) | `42 ms` drain / **`4,792.8 runs/s`** | `0` duplicate claims (`P50 1.59 ms`) |

### 3. Reproducing Locally

```bash
# Go unit tests with race detector + frontend tests
CGO_ENABLED=1 go test -race -count=1 ./...
node --test web/tests/console.test.mjs

# Full unit + PostgreSQL 16 integration suite
docker compose -p takt-test -f compose.test.yml up -d --wait
CGO_ENABLED=1 TAKT_TEST_DATABASE_URL="postgres://takt:takt@127.0.0.1:15432/takt_test?sslmode=disable" \
  go test -race -count=1 -v ./...
docker compose -p takt-test -f compose.test.yml down -v

# Go & built-in offline benchmarks
make bench
../bin/takt bench
```

## Key Configuration

See [.env.example](.env.example) for the full list.

| Variable | Default | Purpose |
| --- | --- | --- |
| `TAKT_HTTP_ADDR` | `:8090` | HTTP API, SSE stream, embedded console, and `/metrics` bind address |
| `TAKT_GRPC_ADDR` (alias `TAKT_AGENT_LISTEN_ADDR`) | `:9090` | `TKT1` framed TCP listener for remote `takt agent` workers (`disabled` to turn off) |
| `TAKT_DATABASE_URL` | `postgres://...` (or `local://./data/takt.wal` with `--local`) | Storage DSN: `postgres://`, `postgresql://`, `local://<path>`, `file://<path>`, or `memory://` |
| `TAKT_SECRET_KEY` | *(empty)* | Passphrase for AES-256-GCM Secrets Vault & Alert channel credentials |
| `TAKT_ADMIN_PASSWORD` / `TAKT_AUTH_TOKEN` | *(empty)* | Enable console cookie login and/or API Bearer token authentication |
| `TAKT_AGENT_TOKEN` | *(empty)* | Shared token verified in constant time for remote `TKT1` agents |
| `TAKT_REDIS_ADDR` | *(empty)* | Optional Redis `host:port` for multi-node SSE log fan-out |
| `TAKT_METRICS_ENABLED` | `true` | Expose Prometheus `/metrics` endpoint |
| `TAKT_SERVER_ADDR` / `TAKT_AGENT_ID` / `TAKT_AGENT_LABELS` | `127.0.0.1:9090` / hostname / *(empty)* | Remote `takt agent` target control plane, identity, and `k=v` labels |

## Main HTTP Endpoints

- `GET /healthz`, `GET /metrics`, `GET /debug/pprof/*` (guarded)
- `GET/POST /api/v1/auth/{me,login,logout}`, `POST /api/v1/cron/preview`
- `GET/POST /api/v1/jobs` (supports `?q=&kind=&enabled=`), `GET/PUT/DELETE /api/v1/jobs/{id}`, `GET /api/v1/jobs/{id}/dag`, `POST /api/v1/jobs/{id}/trigger`, `GET /api/v1/jobs/{id}/runs`
- `GET /api/v1/runs`, `GET /api/v1/runs/{id}`, `POST /api/v1/runs/{id}/cancel`, `GET /api/v1/runs/{id}/logs`, `GET /api/v1/runs/{id}/logs/stream` (SSE)
- `GET/POST /api/v1/secrets`, `DELETE /api/v1/secrets/{id}`
- `GET/POST /api/v1/alert-channels`, `DELETE /api/v1/alert-channels/{id}`, `POST /api/v1/alert-channels/{id}/test`, `GET /api/v1/alert-events`
- `GET /api/v1/agents`, `GET /api/v1/metrics/summary`

## Project Layout

```text
cmd/takt/           CLI entrypoint (server, agent, migrate, bench, version)
proto/agent/v1/     Agent wire protocol documentation & type aliases to internal/transport
migrations/         PostgreSQL SQL schema migrations (0001..0004, including M4 DAG)
internal/
  agent/            TKT1 Agent Hub (label routing, failover, cancel) & Agent client
  api/              Stdlib http.ServeMux router, REST handlers, SSE log streaming, embedded SPA
  config/           Typed server & agent environment configuration
  executor/         Anti-SSRF http_probe & process-group guarded shell executor
  logbus/           In-memory broker & zero-dependency RESP2 Redis Pub/Sub broker
  model/            Domain models, DAG trigger conditions, and label matching helpers
  notify/           Webhook/Feishu/DingTalk/Telegram dispatcher & storm guard
  repository/       PostgreSQL pgx repository (SKIP LOCKED) + embedded crash-safe WALStore
  runner/           Bounded local worker pool, retries, heartbeat renewal, DAG propagator
  scheduler/        Cron/timezone parser with bounded caches & overlap policies
  security/         AES-256-GCM vault, redactor, Bearer/cookie auth
  service/          Business service orchestration & DFS DAG cycle validation
  telemetry/        Prometheus 0.0.4 metrics, W3C traceparent, guarded pprof
  transport/        Zero-dependency TKT1 bidirectional framed TCP protocol
web/                React + TypeScript + Vite console (lazy chunks, pre-gzipped go:embed, node --test)
```

## License

MIT — see [LICENSE](LICENSE).
