# Changelog

All notable changes to **Takt** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2026-12-28

Major architecture lightweighting, zero-DB standalone mode, and DAG workflow orchestration release (M4).

### Added
- **Zero-Dependency Framed TCP Agent Transport (`internal/transport`)**: Original `TKT1` multiplexed wire protocol (4-byte magic + frame type + flags + big-endian length capped at `4 MiB`, `sync.Pool` / `bufio` reuse, `8s` handshake read deadline, constant-time `TAKT_AGENT_TOKEN` verification) replacing `google.golang.org/grpc` and `protobuf`.
- **Crash-Safe Embedded `WALStore` (`internal/repository/wal.go`)**: Zero-external-dependency storage backend supporting `local://<path>`, `file://<path>`, and `memory://`, with `takt server --local` / `takt --local` one-command startup (`local://./data/takt.wal`), `8 MiB` replay buffer, truncated-tail recovery, and Windows-safe atomic `Compact()`.
- **DAG Workflow Orchestration (`internal/runner/dag.go`, `migrations/0004_m4_dag.sql`)**: Jobs support `depends_on` and `trigger_condition` (`on_success`, `on_failure`, `always`); `JobRun` records `parent_run_id` and `trigger_type=dag`; DFS cycle and missing-parent validation on create/update; terminal-state downstream dispatch waking both local Runner and remote Agent Hub; new `GET /api/v1/jobs/{id}/dag` endpoint.
- **API Filtering & Built-in Offline Benchmark**: Added `GET /api/v1/jobs?q=&kind=&enabled=` query filtering and `takt bench` CLI subcommand outputting JSON micro-benchmarks (`cron_next`, `dag_propagate`, `transport_roundtrip`, `wal_claim_complete`).
- **Pre-Compressed Static Assets & Frontend Tests (`web/embed.go`, `web/tests/console.test.mjs`)**: Pre-gzipped embedded console assets with explicit MIME types, encoding-aware `ETag`/`304 Not Modified`, immutable `/assets/*` caching, `React.lazy` route/modal code splitting, job filter toolbar, DAG selector & lineage badges, and `node --test` unit suite.

### Changed
- **HTTP Router Migrated to Go Stdlib**: Replaced `github.com/go-chi/chi/v5` with Go stdlib `http.ServeMux` (`r.PathValue`), custom lightweight middleware preserving `Unwrap()`/`Flush()` for SSE streaming, and explicit `404` interception for unmatched `/api/*` and disabled `/debug/pprof/*` paths.
- **Config Compatibility**: Added `TAKT_AGENT_LISTEN_ADDR` as an alias for `TAKT_GRPC_ADDR` while preserving existing environment variable compatibility.
- **Footprint & Build Speed**: Reduced `windows/amd64` single binary by **-28.49%** (`19.64 MB -> 14.04 MB`), `go.sum` lines by **-51.5%** (`33 -> 16`), frontend entry JS by **-93.2%** (`268.35 kB -> 18.14 kB`), and `GET /` gzipped wire size by **-40.3%**.

### Removed
- Dropped `github.com/go-chi/chi/v5`, `google.golang.org/grpc`, `google.golang.org/protobuf`, `google.golang.org/genproto/googleapis/rpc`, and `golang.org/x/net` from `go.mod` / `go.sum`.

## [0.3.0] - 2026-12-06

Initial public release covering milestones M1 through M3.

### Added

#### Core Scheduling & Execution (M1)
- Single-binary Go control plane (`takt server`, `takt migrate`, `takt version`) backed by PostgreSQL (`pgx/v5`).
- 5-field Cron, shorthand macros (`@hourly`, `@daily`, `@weekly`, `@monthly`, `@every`), IANA timezones, and `skip` / `queue` / `replace` overlap policies.
- Database-level `(job_id, scheduled_at)` idempotency, `FOR UPDATE SKIP LOCKED` concurrent claiming, bounded worker pool, heartbeat lease renewal, zombie lease reaper, exponential backoff retries, and graceful shutdown draining.
- Anti-SSRF `http_probe` executor (validates all DNS A/AAAA records, blocks private/loopback/link-local/metadata ranges, dials resolved IP directly, ignores env proxy, re-checks redirects).
- Default-disabled `shell` executor (`TAKT_ENABLE_SHELL=false`) with cross-platform process-group timeout termination (Unix `Setpgid` + `kill(-pid, SIGKILL)`; Windows Win32 Job Objects).
- HTTP REST API (`/api/v1/*`), real-time SSE log streaming, and in-memory `MemoryBroker`.

#### Embedded Console, Vault, Auth & Alerting (M2)
- Embedded React + TypeScript + Vite console compiled directly into the Go binary via `go:embed` (~84 KB gzip).
- AES-256-GCM encrypted Secrets Vault (`TAKT_SECRET_KEY`), runtime `${{secrets.NAME}}` expansion, and automatic `[REDACTED]` log scrubbing.
- Optional API Bearer token and HMAC-SHA256 `HttpOnly` session cookie authentication (`TAKT_ADMIN_PASSWORD`, `TAKT_AUTH_TOKEN`).
- Multi-channel alert dispatcher (signed Webhook, Feishu, DingTalk, Telegram) with anti-SSRF protection, per-(job, channel) sliding-window storm guard, and automatic recovery alerts.
- Optional zero-dependency RESP2 `RedisBroker` (`TAKT_REDIS_ADDR`) for multi-node SSE log fan-out.

#### Remote gRPC Agents, Telemetry & Benchmarks (M3)
- Remote worker agent mode (`takt agent`) communicating with control plane over bidirectional HTTP/2 gRPC streams (`proto/agent/v1`, `:9090`) with zero database credentials required.
- Atomic label routing via `jobs.target_labels` JSONB `@>` + `FOR UPDATE OF r SKIP LOCKED`, least-loaded peer selection, real-time `CancelRun` propagation, and automatic `RequeueRun` failover on agent disconnect.
- Pure-stdlib Prometheus `0.0.4` `/metrics` endpoint, W3C `traceparent` propagation across HTTP/local/remote logs, and guarded `/debug/pprof/*` (`TAKT_ENABLE_PPROF=false` by default).
- Embedded console `Agents & telemetry` view and Job modal remote-agent label routing selector.
- Bounded concurrent `cronCache` & `locCache` in scheduler tick loop (`-51.8%` ns/op, `-92.3%` B/op, `-87.5%` allocs/op on 100 due jobs).
- Automated multi-platform GitHub Release workflow (`.github/workflows/release.yml`) and split Linux/Windows CI workflow (`.github/workflows/ci.yml`).
