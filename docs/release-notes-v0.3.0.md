## Takt v0.3.0

First public release of **Takt** — a self-hosted, single-binary distributed scheduled task and HTTP probe platform written in Go and backed by PostgreSQL.

### Highlights

- **Reliable Distributed Scheduling**: 5-field Cron, `@every`, IANA timezones, `skip` / `queue` / `replace` overlap policies, database-level `(job_id, scheduled_at)` idempotency, `FOR UPDATE SKIP LOCKED` claiming, heartbeat leases, zombie reaping, and graceful shutdown.
- **Remote gRPC Worker Agents (`takt agent`)**: Run workers on edge or multi-region hosts without database credentials over a bidirectional HTTP/2 gRPC stream (`:9090`), with JSONB `@>` label routing, live log streaming, real-time cancellation, and instant disconnect failover.
- **Embedded Web Console (`go:embed`)**: React + TypeScript UI bundled directly into the single `takt` binary (~84 KB gzip) covering Jobs, live dark SSE log terminal, Agents & telemetry, Alerts, and Secrets Vault.
- **Security by Default**: `shell` executor (`TAKT_ENABLE_SHELL=false`), private-IP HTTP probing (`TAKT_HTTP_ALLOW_PRIVATE=false`), and `/debug/pprof/*` (`TAKT_ENABLE_PPROF=false`) are all disabled by default. Secrets are encrypted with AES-256-GCM and scrubbed to `[REDACTED]` before persisting or streaming logs.
- **Observability & Alerting**: Built-in Prometheus `/metrics`, W3C `traceparent` tracing, and Webhook / Feishu / DingTalk / Telegram alerting with sliding-window storm guard and automatic recovery notifications.

### Verified Benchmarks & Quality

- **Test Suite**: All 11 packages / 39 tests passing with `-race` + PostgreSQL 16 integration tests (`0` data races).
- **Scheduler Tick Optimization (`100` due jobs)**: `70,124 -> 33,774 ns/op` (**-51.8%**, `2.08x` faster), `20,800 -> 1,600 B/op` (**-92.3%**), `800 -> 100 allocs/op` (**-87.5%**).
- **PostgreSQL 16 Concurrent Claim (`200` due runs, `8` workers)**: `42 ms` drain, **`4,792.8 runs/s`**, `0` duplicate claims, `P50 = 1.59 ms`, `P95 = 31.52 ms`, `P99 = 37.89 ms`.

### Quick Start

```bash
# Control plane server
export TAKT_DATABASE_URL="postgres://takt:takt@127.0.0.1:5432/takt?sslmode=disable"
export TAKT_SECRET_KEY="change-me-to-a-long-random-passphrase"
./takt server

# Remote gRPC worker agent (no DB credentials needed)
export TAKT_SERVER_ADDR="127.0.0.1:9090"
export TAKT_AGENT_ID="edge-sg-1"
export TAKT_AGENT_LABELS="env=edge,region=sg"
./takt agent
```

Verify downloaded archives against `SHA256SUMS.txt` before running. Full documentation is available in [README.md](https://github.com/MiraiNoShiori/takt/blob/main/README.md) and [README.zh-CN.md](https://github.com/MiraiNoShiori/takt/blob/main/README.zh-CN.md).
