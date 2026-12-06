# Takt

<p align="center">
  <strong>基于 Go 与 PostgreSQL 的自托管单二进制分布式定时任务与 HTTP 拨测平台</strong>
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

**Takt** 填补了脆弱的单机 `cron` 脚本与重型分布式调度集群之间的空白。它编译为单个 Go 可执行文件，内置 React + TypeScript 控制台（`go:embed`），以 PostgreSQL 为核心实现无重复认领（`FOR UPDATE SKIP LOCKED`）与崩溃恢复，并支持通过 gRPC 双向流接入零数据库凭据的远端 Worker Agent。

## 设计亮点

- **单二进制交付**：控制面调度器、REST + SSE API、gRPC Agent 中心、Prometheus `/metrics` 导出与约 84 KB gzip 的 Web 控制台全部打入单一二进制 `takt`。
- **PostgreSQL 原生分布式协同**：用 `(job_id, scheduled_at)` 唯一约束保证调度槽位幂等，用 `FOR UPDATE SKIP LOCKED` 实现多 Worker 并发抢占零重复，用 JSONB `@>` 完成远端 Agent 标签原子匹配。无需引入 ZooKeeper、etcd 或额外消息队列。
- **默认安全边界**：`shell` 执行器、内网 HTTP 探测、`pprof` 调试端点均默认关闭；密文经 AES-256-GCM 加密落库，运行期日志在写库和 SSE 推送前自动替换为 `[REDACTED]`。
- **远端 Agent 零数据库凭据**：边缘节点或跨地域宿主机只需运行 `takt agent` 主动建立一条 HTTP/2 gRPC 双向流（`:9090`），即可获得租约续期、实时日志回传、控制面取消与断线自动故障转移。

## 系统架构

```mermaid
flowchart LR
    UI["嵌入式 Web 控制台 (React + TS / go:embed)"] -->|REST + SSE :8090| API["HTTP API 与认证中间件"]
    API --> SVC["业务编排层与 AES-256-GCM Vault"]
    SVC --> PG[("PostgreSQL 16 (SKIP LOCKED / JSONB @> / Lease)")]
    SCH["调度引擎与僵尸租约回收器 (cronCache + locCache)"] --> PG
    PG --> LR["本地 Worker 池 (http_probe / 受控 shell)"]
    PG --> HUB["远端 Agent Hub (gRPC :9090)"]
    HUB <-->|gRPC 双向流| AG1["takt agent (env=edge, region=sg)"]
    HUB <-->|gRPC 双向流| AG2["takt agent (env=prod, zone=eu)"]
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
| **调度引擎** | 支持 5 段 Cron、`@hourly`/`@daily`/`@weekly`/`@monthly`/`@every` 与 IANA 时区；支持 `skip` / `queue` / `replace` 重叠策略；内置有界并发 `cronCache` 与 `locCache`；数据库级幂等槽位 |
| **并发与容错** | PostgreSQL `FOR UPDATE SKIP LOCKED` 并发认领、有界 Worker 池、心跳租约续期、僵尸租约回收、指数退避重试、优雅停机排空 |
| **远端 gRPC Agent** | `proto/agent/v1` HTTP/2 双向流、可选 `TAKT_AGENT_TOKEN` 鉴权、最低负载标签路由（`jobs.target_labels`）、控制面实时 `CancelRun` 下发、断线即时 `RequeueRun` 故障转移 |
| **可观测性** | 纯标准库 Prometheus `0.0.4` `/metrics` 指标导出、全链路 W3C `traceparent` 透传、受认证保护的可选 `/debug/pprof/*` |
| **密文与认证** | AES-256-GCM 密文库（`TAKT_SECRET_KEY`）、服务端内存展开 `${{secrets.NAME}}` 与日志自动脱敏 `[REDACTED]`、可选 Bearer Token + HMAC-SHA256 `HttpOnly` Cookie 登录 |
| **告警与防风暴** | 支持 HMAC 签名 Webhook（`X-Takt-Signature`）、飞书、钉钉、Telegram，内置按 `(job, channel)` 维度的滑动窗口限流与自动恢复通知 |
| **实时日志总线** | 默认内存 `MemoryBroker`，可选零第三方依赖 RESP2 `RedisBroker`（`TAKT_REDIS_ADDR`）实现多控制面节点 SSE 扇出 |

## 安全默认策略

| 配置项 | 默认值 | 保护机制 |
| --- | --- | --- |
| `TAKT_ENABLE_SHELL` | `false` | 控制面与远端 Agent 默认禁用 Shell 执行器；显式开启后，超时强杀整个子进程组（Unix `Setpgid` + `kill(-pid, SIGKILL)`；Windows Win32 Job Objects） |
| `TAKT_HTTP_ALLOW_PRIVATE` | `false` | `http_probe` 与告警 Webhook 先解析全部 A/AAAA 记录，拦截回环、内网、链路本地与元数据网段，直连校验后的 IP，绕过代理并对每次重定向复检 |
| `TAKT_ENABLE_PPROF` | `false` | `/debug/pprof/*` 默认不挂载；开启后若启用了认证，自动叠加认证中间件保护 |
| 密文日志脱敏 | 始终开启 | 密文仅在控制面内存解密展开，写库与 SSE 推流前自动抹除为 `[REDACTED]` |

## 快速开始

### 方式一：Docker Compose 一键启动

```bash
# 启动 PostgreSQL 与 Takt 控制面（自动在容器内构建嵌入式前端和二进制）
docker compose up -d --build

# 可选：同时启动一个远端 gRPC Worker Agent 示例容器
docker compose --profile agent up -d --build

# 访问嵌入式 Web 控制台
# http://127.0.0.1:8090
```

### 方式二：使用预编译单二进制

从 [GitHub Releases](https://github.com/MiraiNoShiori/takt/releases) 下载对应平台压缩包，核对 `SHA256SUMS.txt` 后直接运行：

```bash
# 终端 1：启动控制面（HTTP :8090，gRPC :9090）
export TAKT_DATABASE_URL="postgres://takt:takt@127.0.0.1:5432/takt?sslmode=disable"
export TAKT_SECRET_KEY="change-me-to-a-long-random-passphrase"
./takt server

# 终端 2：启动远端 gRPC Worker Agent（无需数据库凭据）
export TAKT_SERVER_ADDR="127.0.0.1:9090"
export TAKT_AGENT_ID="edge-sg-1"
export TAKT_AGENT_LABELS="env=edge,region=sg"
./takt agent
```

### 方式三：源码构建

需准备 Go（版本见 `go.mod`）与 Node.js 22+：

```bash
make web-install
make build
../bin/takt version
```

CLI 子命令：`takt server`（默认）、`takt agent`、`takt migrate`、`takt version`。

## 性能基准与验证数据

以下数据均在 Windows 11 `amd64`（AMD Ryzen 7 5700X，Go `1.27.4`，Docker `postgres:16-alpine`）环境下实测获得。

### 1. 调度器 Tick 性能优化（`make bench`）

| 基准项 | 优化前 | 优化后（`cronCache` + `locCache`） | 提升幅度 |
| --- | --- | --- | --- |
| `BenchmarkSchedulerTick100DueJobs-16` | `70,124 ns/op` / `20,800 B/op` / `800 allocs/op` | `33,774 ns/op` / `1,600 B/op` / `100 allocs/op` | 耗时 **-51.8%（2.08x）**，内存 **-92.3%**，分配次数 **-87.5%** |

### 2. PostgreSQL 16 高并发 `SKIP LOCKED` 认领压测

测试函数 `TestPostgres_M3HighConcurrencyClaimLatency`（200 条到期任务，8 并发 Worker，批大小 4）：

| 指标 | 实测结果 |
| --- | --- |
| 总排空耗时 | `42 ms` |
| 有效认领吞吐 | `4,792.8 runs/s` |
| 数据库认领查询 / 重复认领数 | `52` 次 / `0` 重复 |
| 单次认领查询延迟 | `P50 = 1.59 ms`，`P95 = 31.52 ms`，`P99 = 37.89 ms` |

### 3. 本地复现测试与基准

```bash
# 单元测试 + 竞态检测
CGO_ENABLED=1 go test -race -count=1 ./...

# 全量单元测试 + PostgreSQL 16 真库集成测试（11 个包 / 39 项测试）
docker compose -p takt-test -f compose.test.yml up -d --wait
CGO_ENABLED=1 TAKT_TEST_DATABASE_URL="postgres://takt:takt@127.0.0.1:15432/takt_test?sslmode=disable" \
  go test -race -count=1 -v ./...
docker compose -p takt-test -f compose.test.yml down -v

# 调度器 CPU 与内存分配基准
make bench
```

## 常用配置速查

完整配置项见 [.env.example](.env.example)。

| 环境变量 | 默认值 | 用途 |
| --- | --- | --- |
| `TAKT_HTTP_ADDR` | `:8090` | HTTP API、SSE、嵌入式控制台与 `/metrics` 监听地址 |
| `TAKT_GRPC_ADDR` | `:9090` | 远端 `takt agent` gRPC 双向流监听地址 |
| `TAKT_DATABASE_URL` | `postgres://...` | PostgreSQL 连接串（仅控制面需要） |
| `TAKT_SECRET_KEY` | 空 | AES-256-GCM 密文库与告警凭据主密钥 |
| `TAKT_ADMIN_PASSWORD` / `TAKT_AUTH_TOKEN` | 空 | 开启控制台 Cookie 登录与 API Bearer 鉴权 |
| `TAKT_AGENT_TOKEN` | 空 | 远端 gRPC Agent 连接校验的共享 Bearer Token |
| `TAKT_REDIS_ADDR` | 空 | 可选 Redis `host:port`，开启多控制面节点 SSE 扇出 |
| `TAKT_METRICS_ENABLED` | `true` | 是否暴露 Prometheus `/metrics` |
| `TAKT_SERVER_ADDR` / `TAKT_AGENT_ID` / `TAKT_AGENT_LABELS` | `127.0.0.1:9090` / 主机名 / 空 | `takt agent` 控制面地址、节点标识与 `k=v` 标签 |

## 许可证

基于 MIT License 开源，详见 [LICENSE](LICENSE)。
