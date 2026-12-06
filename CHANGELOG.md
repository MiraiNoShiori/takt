# Changelog

All notable changes to **Takt** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
