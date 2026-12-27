## Takt v0.4.0

Lightweighting, zero-dependency standalone mode, and DAG workflow release of **Takt** — a self-hosted, single-binary scheduled task, workflow, and HTTP probe platform written in Go.

### Highlights

- **Zero-Dependency `TKT1` Framed TCP Agent Protocol**: Replaced `google.golang.org/grpc`, `protobuf`, `genproto`, and `golang.org/x/net` with an original bidirectional framed TCP transport (`internal/transport`) featuring a `4 MiB` frame cap, `8s` handshake timeout, constant-time `TAKT_AGENT_TOKEN` verification, live `[REDACTED]` log streaming, `CancelRun` propagation, and instant disconnect failover. Existing `TAKT_GRPC_ADDR` (alias `TAKT_AGENT_LISTEN_ADDR`) and `TAKT_SERVER_ADDR` settings remain compatible.
- **Zero-DB Standalone Mode (`WALStore`)**: Start immediately without Docker or PostgreSQL via `takt server --local` (`local://./data/takt.wal`, `file://`, or `memory://`), complete with crash-safe replay and Windows-safe atomic compaction, while retaining full PostgreSQL 16 (`pgx/v5`) compatibility for distributed clusters.
- **DAG Workflow Orchestration**: Chain jobs with `depends_on` and `trigger_condition` (`on_success`, `on_failure`, `always`), validated via DFS cycle detection (`400 Bad Request` on cycles or missing parents), tracked via `parent_run_id` / `trigger_type=dag` (`migrations/0004_m4_dag.sql`), and inspectable at `GET /api/v1/jobs/{id}/dag`. Downstream jobs trigger only on final terminal states (never on intermediate retries).
- **Go Stdlib `http.ServeMux` & Built-in `takt bench`**: Removed `go-chi/chi/v5` in favor of stdlib `http.ServeMux` with SSE-safe `Unwrap()`/`Flush()` middleware, `GET /api/v1/jobs?q=&kind=&enabled=` filtering, and an offline `takt bench` CLI command.
- **Pre-Compressed & Lazy-Split Embedded Console**: Pre-gzipped `go:embed` serving with `ETag`/`304 Not Modified`, `React.lazy` modal/tab splitting, job search & filter bar, DAG parent picker, and `node --test` coverage.

### Verified Footprint & Benchmarks

- **Single Binary (`windows/amd64`)**: `19,635,712 B` -> **`14,041,088 B`** (**-28.49%** / `-5.59 MB`)
- **Dependencies (`go.sum`)**: `33` lines / `19` modules -> **`16` lines / `8` modules** (**-51.5%** lines; 5 third-party deps removed)
- **Web Console Entry JS**: `268,350 B` -> **`18,144 B`** (`6.14 kB` gzip, **-93.2%** entry chunk)
- **Zero-DB Cold Start (`local://`)**: **`606.54 ms`** to `/healthz` 200 OK (`18.02 MiB` WorkingSet RSS)
- **Micro-Benchmarks**: `BenchmarkCronNext` `556.5–567.0 ns/op` (`0 allocs`), `BenchmarkSchedulerTick100DueJobs` `34.9–35.3 µs/op`, `BenchmarkTransportRoundtrip` `35.4–36.0 µs/op`, `BenchmarkWALStoreClaim` `115.5–118.2 µs/op`
- **Verification**: `gofmt`, `go vet`, `go test -race -count=1 ./...` across all 13 Go packages + `node --test web/tests/console.test.mjs` (`6/6`) passing with `0` failures.

### Quick Start

```bash
# Option 1: Zero-DB standalone mode (embedded WALStore)
./takt server --local

# Option 2: Distributed PostgreSQL + remote TKT1 worker agent
export TAKT_DATABASE_URL="postgres://takt:takt@127.0.0.1:5432/takt?sslmode=disable"
export TAKT_SECRET_KEY="change-me-to-a-long-random-passphrase"
./takt server

# On a remote worker host (no DB credentials needed)
export TAKT_SERVER_ADDR="127.0.0.1:9090"
export TAKT_AGENT_ID="edge-sg-1"
export TAKT_AGENT_LABELS="env=edge,region=sg"
./takt agent
```

Verify downloaded archives against `SHA256SUMS.txt` before running. Full documentation is available in [README.md](https://github.com/MiraiNoShiori/takt/blob/main/README.md) and [README.zh-CN.md](https://github.com/MiraiNoShiori/takt/blob/main/README.zh-CN.md).
