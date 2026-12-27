# Takt

<p align="center">
  <strong>基于 Go 的自托管单二进制定时任务、DAG 工作流与 HTTP 拨测平台</strong>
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
  <a href="./README.md">English</a> | 简体中文 | <a href="./CHANGELOG.md">更新日志</a> | <a href="./devlog.md">工程开发日志</a>
</p>

---

**Takt** 填补了脆弱的单机 `cron` 脚本与重型分布式调度集群之间的空白。它编译为单个静态 Go 可执行文件（约 `13.39 MiB`），内置按需懒加载与预压缩的 React + TypeScript 控制台（`go:embed`）；单机可直接通过零依赖崩溃安全 `WALStore`（`--local`）一键启动，分布式场景无缝切换 PostgreSQL 16（`FOR UPDATE SKIP LOCKED`），内置工作流 DAG 编排，并通过自研零依赖分帧 TCP 协议（`TKT1`）接入零数据库凭据的远端 Worker Agent。

## 设计亮点

- **极简依赖、单二进制交付**：全仓仅保留 3 个直接 Go 依赖（`uuid`、`pgx/v5`、`x/sys`）。控制面调度器、Go 标准库 `http.ServeMux` REST + SSE API、`TKT1` Agent 中心、Prometheus `/metrics` 与预压缩 Web 控制台（首屏入口 `18.14 kB` / gzip `6.14 kB`）全部打入单个 `14.04 MB` 二进制 `takt`。
- **单机零库与分布式双存储**：执行 `takt server --local` 即可在无 Docker / PostgreSQL 环境下使用内置崩溃安全 `WALStore`（支持 `local://`、`file://`、`memory://`）；生产集群只需配置 `TAKT_DATABASE_URL=postgres://...`，即刻启用 `FOR UPDATE SKIP LOCKED` 零重复认领与 JSONB `@>` 标签路由。
- **工作流 DAG 编排**：任务支持配置上游依赖 `depends_on` 与触发条件 `trigger_condition`（`on_success`、`on_failure`、`always`），创建和更新时通过 DFS 拦截循环依赖与缺失父任务，仅在父任务进入最终终态后触发下游并记录 `parent_run_id` 谱系。
- **默认安全边界**：`shell` 执行器、内网 HTTP 探测、`pprof` 调试端点均默认关闭；密文经 AES-256-GCM 加密落库，运行期日志在写库和 SSE 推送前自动脱敏为 `[REDACTED]`。
- **远端 Agent 零数据库凭据**：边缘节点只需运行 `takt agent` 主动建立一条 `TKT1` 分帧双向 TCP 通道（`:9090`），支持常量时间 Token 鉴权、心跳租约续期、实时日志回传、控制面取消与断线秒级故障转移。

## 系统架构

```mermaid
flowchart LR
    UI["嵌入式 Web 控制台 (React + TS / 预压缩 go:embed)"] -->|REST + SSE :8090| API["标准库 http.ServeMux API 与认证中间件"]
    API --> SVC["业务编排层、DAG 环路校验与 AES-256-GCM Vault"]
    SVC --> STORE[("WALStore (--local) 或 PostgreSQL 16 (SKIP LOCKED / JSONB @>)")]
    SCH["调度引擎与僵尸租约回收器 (cronCache + locCache)"] --> STORE
    STORE --> LR["本地 Worker 池与 DAG 下游触发器"]
    STORE --> HUB["远端 Agent Hub (TKT1 分帧 TCP :9090)"]
    HUB <-->|TKT1 双向 TCP 复用流| AG1["takt agent (env=edge, region=sg)"]
    HUB <-->|TKT1 双向 TCP 复用流| AG2["takt agent (env=prod, zone=eu)"]
    LR --> BUS["LogBus (MemoryBroker / 可选 Redis RESP2)"]
    HUB --> BUS
    BUS -->|实时 SSE| API
    LR --> AL["多渠道告警 (Webhook / 飞书 / 钉钉 / Telegram)"]
    HUB --> AL
    API --> MET["Prometheus /metrics 与受保护 /debug/pprof"]
```

## 核心能力

| 模块 | 能力说明 |
| --- | --- |
| **调度引擎** | 支持 5 段 Cron、`@hourly`/`@daily`/`@weekly`/`@monthly`/`@every` 与 IANA 时区；支持 `skip` / `queue` / `replace` 重叠策略；内置有界并发 `cronCache` 与 `locCache`；幂等调度槽位 |
| **双模式存储** | 零外部依赖嵌入式崩溃安全 `WALStore`（`local://`、`file://`、`memory://`，支持 Windows 安全原子压缩）+ PostgreSQL 16 `FOR UPDATE SKIP LOCKED` 分布式存储 |
| **DAG 编排** | `depends_on` 上游任务关联、`trigger_condition`（`on_success`/`on_failure`/`always`）、DFS 环路校验、`GET /api/v1/jobs/{id}/dag`、终态下游传播与 `parent_run_id` / `trigger_type=dag` 谱系追踪 |
| **远端 `TKT1` Agent** | 自研零依赖双向分帧 TCP 协议（`internal/transport`，`4 MiB` 帧上限、`8s` 握手超时）、常量时间 `TAKT_AGENT_TOKEN` 鉴权、最低负载标签路由、实时 `CancelRun` 下发与断线 `RequeueRun` 故障转移 |
| **可观测性与基准** | 纯标准库 Prometheus `0.0.4` `/metrics`、全链路 W3C `traceparent` 透传、受认证保护的 `/debug/pprof/*`、离线 `takt bench` JSON 基准命令 |
| **密文与认证** | AES-256-GCM 密文库（`TAKT_SECRET_KEY`）、服务端内存展开 `${{secrets.NAME}}` 与 `[REDACTED]` 日志脱敏、可选 Bearer Token + HMAC-SHA256 `HttpOnly` Cookie 登录 |
| **告警与实时日志** | 支持 HMAC 签名 Webhook（`X-Takt-Signature`）、飞书、钉钉、Telegram 及防风暴滑窗限流与恢复通知；内存 `MemoryBroker` + 可选零依赖 RESP2 `RedisBroker` |

## 安全默认策略

| 配置项 | 默认值 | 保护机制 |
| --- | --- | --- |
| `TAKT_ENABLE_SHELL` | `false` | 控制面与远端 Agent 默认禁用 Shell 执行器；显式开启后，超时强杀整个子进程组（Unix `Setpgid` + `kill(-pid, SIGKILL)`；Windows Win32 Job Objects） |
| `TAKT_HTTP_ALLOW_PRIVATE` | `false` | `http_probe` 与告警 Webhook 先解析全部 A/AAAA 记录，拦截回环、内网、链路本地与元数据网段，直连校验后的 IP，绕过代理并对每次重定向复检 |
| `TAKT_ENABLE_PPROF` | `false` | `/debug/pprof/*` 默认不挂载；开启后若启用了认证，自动叠加认证中间件保护 |
| 密文日志脱敏 | 始终开启 | 密文仅在控制面内存解密展开，写库与 SSE 推流前自动抹除为 `[REDACTED]` |

## 快速开始

### 方式一：零依赖单机模式（最快，无需 Docker / PostgreSQL）

从 [GitHub Releases](https://github.com/MiraiNoShiori/takt/releases) 下载对应平台压缩包，核对 `SHA256SUMS.txt` 后直接启动：

```bash
# 使用内置 WALStore 一键启动（默认数据文件 ./data/takt.wal）
./takt server --local

# 或自定义路径 / 纯内存模式：
# TAKT_DATABASE_URL="local://./my-takt.wal" ./takt server
# TAKT_DATABASE_URL="memory://" ./takt server
```

浏览器访问 `http://127.0.0.1:8090` 即可使用控制台。

### 方式二：Docker Compose（PostgreSQL + 控制面 + 可选远端 Agent）

```bash
# 启动 PostgreSQL 与 Takt 控制面（自动在容器内构建嵌入式前端和二进制）
docker compose up -d --build

# 可选：同时启动一个远端 TKT1 Worker Agent 示例容器
docker compose --profile agent up -d --build

# 访问嵌入式 Web 控制台
# http://127.0.0.1:8090
```

### 方式三：分布式单二进制（PostgreSQL + 远端 `TKT1` Agent）

```bash
# 终端 1：启动控制面（HTTP :8090，TKT1 Agent TCP :9090）
export TAKT_DATABASE_URL="postgres://takt:takt@127.0.0.1:5432/takt?sslmode=disable"
export TAKT_SECRET_KEY="change-me-to-a-long-random-passphrase"
./takt server

# 终端 2：启动远端 Worker Agent（无需数据库凭据）
export TAKT_SERVER_ADDR="127.0.0.1:9090"
export TAKT_AGENT_ID="edge-sg-1"
export TAKT_AGENT_LABELS="env=edge,region=sg"
./takt agent
```

### 方式四：源码构建

需准备 Go（版本见 `go.mod`）与 Node.js 22+：

```bash
make web-install
make build
../bin/takt version
../bin/takt bench
```

CLI 子命令：`takt server [--local]`（默认）、`takt agent`、`takt migrate [--local]`、`takt bench`、`takt version`。

## 性能基准与轻量化对比

以下数据均在 Windows 11 `amd64`（AMD Ryzen 7 5700X，Go `1.27.4`）环境下实测获得。

### 1. v0.4.0 对比 v0.3.0 轻量化成果

| 指标 | v0.3.0 基线 | v0.4.0 实测 | 变化幅度 |
| --- | --- | --- | --- |
| 单二进制体积（`windows/amd64`） | `19,635,712 B`（`18.73 MiB`） | **`14,041,088 B`（`13.39 MiB`）** | **-28.49%（-5.59 MB）** |
| `go.mod` 直接 / 间接依赖 | `4` 直接 / `9` 间接 | **`3` 直接 / `5` 间接** | 移除 `chi/v5`、`grpc`、`protobuf`、`genproto`、`x/net` |
| `go.sum` 行数 / 模块数 | `33` 行 / `19` 模块 | **`16` 行 / `8` 模块** | **-51.5% 行数 / -57.9% 模块数** |
| 前端首屏入口 `index-*.js` | `268,350 B`（gzip `81.06 kB`） | **`18,144 B`（gzip `6.14 kB`）** | **-93.2% 入口分片**（`react-vendor` + 5 个懒加载分片） |
| `GET /` 传输体积（gzip） | `707 B`（无压缩、无 `ETag`） | **`422 B`（`gzip` + `ETag` + `304`）** | **-40.3% 传输字节** |
| 无 PostgreSQL 冷启动（`local://`） | 失败退出（`exit 1`） | **`606.54 ms` 就绪 `/healthz` 200** | 常驻内存 `18.02 MiB` |

### 2. 核心微基准（`make bench` 与 `takt bench`）

| 基准项 | 实测耗时 | 内存分配 |
| --- | ---: | ---: |
| `BenchmarkParseCron-16` | `393.9 – 402.4 ns/op` | `256 B/op` / `9 allocs/op` |
| `BenchmarkCronNext-16` | `556.5 – 567.0 ns/op` | `0 B/op` / `0 allocs/op` |
| `BenchmarkSchedulerTick100DueJobs-16` | `34,930 – 35,335 ns/op`（较无缓存提速 `2.08x`） | `1,600 B/op` / `100 allocs/op` |
| `BenchmarkTransportRoundtrip-16`（`TKT1` TCP） | `35,351 – 35,993 ns/op` | `256 – 258 B/op` / `9 allocs/op` |
| `BenchmarkWALStoreClaim-16` | `115,456 – 118,197 ns/op` | `14,403 – 14,411 B/op` / `46 allocs/op` |
| PostgreSQL 16 `SKIP LOCKED`（`200` 任务 / `8` 并发） | `42 ms` 排空 / **`4,792.8 runs/s`** | `0` 重复认领（`P50 1.59 ms`） |

### 3. 本地复现测试与基准

```bash
# Go 单元测试 + 竞态检测 + 前端测试
CGO_ENABLED=1 go test -race -count=1 ./...
node --test web/tests/console.test.mjs

# 全量单元测试 + PostgreSQL 16 真库集成测试
docker compose -p takt-test -f compose.test.yml up -d --wait
CGO_ENABLED=1 TAKT_TEST_DATABASE_URL="postgres://takt:takt@127.0.0.1:15432/takt_test?sslmode=disable" \
  go test -race -count=1 -v ./...
docker compose -p takt-test -f compose.test.yml down -v

# Go 微基准与内置离线压测
make bench
../bin/takt bench
```

## 常用配置速查

完整配置项见 [.env.example](.env.example)。

| 环境变量 | 默认值 | 用途 |
| --- | --- | --- |
| `TAKT_HTTP_ADDR` | `:8090` | HTTP API、SSE、嵌入式控制台与 `/metrics` 监听地址 |
| `TAKT_GRPC_ADDR`（别名 `TAKT_AGENT_LISTEN_ADDR`） | `:9090` | 远端 `takt agent` `TKT1` 分帧 TCP 监听地址（设为 `disabled` 关闭） |
| `TAKT_DATABASE_URL` | `postgres://...`（`--local` 默认 `local://./data/takt.wal`） | 存储连接串：`postgres://`、`postgresql://`、`local://<path>`、`file://<path>`、`memory://` |
| `TAKT_SECRET_KEY` | 空 | AES-256-GCM 密文库与告警凭据主密钥 |
| `TAKT_ADMIN_PASSWORD` / `TAKT_AUTH_TOKEN` | 空 | 开启控制台 Cookie 登录与 API Bearer 鉴权 |
| `TAKT_AGENT_TOKEN` | 空 | 远端 `TKT1` Agent 握手校验的共享令牌（常量时间比较） |
| `TAKT_REDIS_ADDR` | 空 | 可选 Redis `host:port`，开启多控制面节点 SSE 扇出 |
| `TAKT_METRICS_ENABLED` | `true` | 是否暴露 Prometheus `/metrics` |
| `TAKT_SERVER_ADDR` / `TAKT_AGENT_ID` / `TAKT_AGENT_LABELS` | `127.0.0.1:9090` / 主机名 / 空 | `takt agent` 控制面地址、节点标识与 `k=v` 标签 |

## 许可证

基于 MIT License 开源，详见 [LICENSE](LICENSE)。
