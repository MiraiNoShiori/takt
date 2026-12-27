# Takt Devlog

记录架构取舍与踩坑笔记，方便后续迭代与技术复盘。

## 2026-12-28 — M4 轻量化架构升级：TKT1 协议、嵌入式 WALStore 与 DAG 编排

### 1. 去重型依赖：自研 `TKT1` 分帧 TCP 协议与标准库路由
- **替换 gRPC / Protobuf (`internal/transport`)**：原有远端 Agent 仅使用单一双向 JSON 帧流，却拉入了 `grpc`、`protobuf`、`genproto` 与 `x/net`，占去数 MB 编译体积。M4 以标准库 `net` + `bufio` + `sync.Pool` 实现定长头分帧协议 `TKT1`（4B 魔数 + 1B 帧类型 + 1B 标志 + 4B 负载长度，上限 `4 MiB` 防 OOM，握手 `8s` 读超时，`subtle.ConstantTimeCompare` 校验 `TAKT_AGENT_TOKEN`），完整保留标签路由、实时日志脱敏、`CancelRun` 与断线秒级 Failover。
- **替换 `go-chi/chi/v5` (`internal/api`)**：迁移至 Go 标准库 `http.ServeMux`（`r.PathValue`），自研响应包装中间件显式实现 `Unwrap() http.ResponseWriter` 与 `Flush()`，确保 SSE `/api/v1/runs/{id}/logs/stream` 实时刷盘不受影响；同时在静态资源回退前拦截未匹配 `/api/*` 与已禁用的 `/debug/pprof/*`。

### 2. 零外部依赖崩溃安全 `WALStore` (`internal/repository/wal.go`)
- 为让用户无需 Docker / PostgreSQL 即可 `takt server --local` 单机开箱即用，在保留 `PostgresStore`（`jackc/pgx/v5`）的同时实现嵌入式 `WALStore`（支持 `local://`、`file://`、`memory://`）。
- **Windows 文件锁踩坑**：Windows 下无法对仍处于打开状态的 WAL 文件执行原子重命名覆盖。`Compact()` 严格在写锁保护下执行“刷盘并关闭 WAL -> 写临时快照并 `Sync()` -> `os.Rename` 原子替换 -> 截断并重开 WAL”，并扩展回放缓冲至 `8 MiB` 且自动容忍崩溃残留截断尾行。

### 3. 工作流 DAG 编排与前端轻量化
- `service.ValidateDAG` 在创建与更新时通过 DFS 阻止环路、自依赖与悬空父任务；`runner.TriggerDownstream` 仅在父任务进入最终终态（`succeeded`，或重试耗尽后的 `failed`/`timed_out`）时按 `on_success` / `on_failure` / `always` 触发下游并唤醒本地与远端执行器。
- `web/embed.go` 初始化阶段预压缩静态资源并区分 `-gzip`/`-raw` 强 `ETag`（支持 `304`）；`App.tsx` 将重型模态框与面板改为 `React.lazy` 懒加载，首屏入口 JS 从 `268.35 kB` 降至 `18.14 kB`（`-93.2%`），单二进制体积从 `19.64 MB` 降至 `14.04 MB`（`-28.49%`）。

## 2026-12-06 — M3 分布式 gRPC Agent、可观测性与高并发调度调优

### 1. 远端 Agent 架构：控制面收口 + PostgreSQL JSONB 原子路由
- **协议与零 `protoc` 维护成本**：在 `proto/agent/v1/agent.proto` 完整定义双向流契约 `AgentService.Connect(stream AgentMessage) returns (stream ServerMessage)`，并通过显式注册 gRPC codec（`takt-json`）在标准 `google.golang.org/grpc` HTTP/2 双向流上运行（含 Keepalive、Metadata Bearer 认证、Context 取消传播），避免开发者和 CI 环境被外部 `protoc` 插件版本锁死。
- **零数据库凭据下放**：远端 `takt agent` 只连接 Server 的 gRPC 端口（默认 `:9090`），不直连 PostgreSQL、不持有 `TAKT_SECRET_KEY`。Server 在下发前内存中展开 Secrets，并在收到 Agent 流式 `LogChunk` 时立即做 `[REDACTED]` 脱敏后再写 `run_logs` 和广播至 `logbus`（SSE 终端无缝实时消费）。
- **原子标签路由**：本地 Runner 认领 `j.target_labels = '{}'::jsonb` 的任务；远端 Agent Hub 按在线节点负载率从低到高排序，通过 PostgreSQL 原生 JSONB 包含运算符 `$agentLabels::jsonb @> j.target_labels` 搭配 `FOR UPDATE OF r SKIP LOCKED` 原子认领任务，且当 Agent 未开启 `TAKT_ENABLE_SHELL=true` 时自动过滤 `shell` 类型任务。
- **断线秒级 Failover**：当远端 Agent 的 gRPC 流意外中断，Hub 在 `cleanupSession` 中立刻将该节点标记 `offline`，并对全部在途任务调用 `RequeueRun`（重置为 `pending`、`attempt+1`）并唤醒其他健康同标签 Agent 接管，同时保留 PostgreSQL `lease_until` 作为 Server 自身崩溃时的最终兜底。

### 2. 可观测性与诊断边界（`internal/telemetry`）
- 零外部重量级监控依赖，直接实现标准 Prometheus Text Exposition Format (`0.0.4`) 暴露 `/metrics`（包含 `takt_scheduler_lag_seconds`、`takt_db_claim_duration_seconds`、`takt_run_duration_seconds` 三个核心直方图以及在线 Agent、Failover、告警、HTTP 与 Go Runtime 指标）。
- 通过 `HTTPMiddleware` 与 `AssignRun.TraceParent` 串联 W3C `traceparent`，任务启动日志自动输出 `trace_id`，便于跨 HTTP 控制面与远端 Agent 串联排查。
- `/debug/pprof/*` 遵守安全底线默认关闭（`TAKT_ENABLE_PPROF=false`），开启后若系统启用了认证会自动套用 `Auth.Middleware`。

### 3. 性能基准压测与热点优化实录
在 Windows 11 `amd64`（AMD Ryzen 7 5700X 8C16T，Go `1.27.4`）与 Docker `postgres:16-alpine` 上完成两轮实测：

1. **调度器 Tick 热点定位与缓存优化（`BenchmarkSchedulerTick100DueJobs-16`）**：
   - **基线实测**：每轮处理 100 个到期任务耗时 `~70.1 µs/op`，分配 **`20,800 B/op`**、**`800 allocs/op`**。定位发现 `dispatchJob` 每次都重复执行 `ParseCron(job.Schedule)`（单次 9 allocs / 256 B）与 `time.LoadLocation(job.Timezone)`。
   - **优化方案**：在 `Scheduler` 内增加有界并发安全缓存（`cronCache` 上限 4096、`locCache` 上限 256，UTC 直返 `time.UTC`）。
   - **优化后复测**：耗时降至 **`~33.8 µs/op`**（提速 **2.08×**，延迟降低 **51.8%**），内存分配降至 **`1,600 B/op` / `100 allocs/op`**（体积降低 **92.3%**，剩余 100 allocs 为 `uuid.New()` 生成 RunID 的 16B 逃逸）。
2. **PostgreSQL `FOR UPDATE SKIP LOCKED` 高并发认领压测（`TestPostgres_M3HighConcurrencyClaimLatency`）**：
   - 场景：预置 200 条到期 `pending` 任务，8 个并发 Worker 每批认领 4 条。
   - 实测结果：总排空耗时 **`42ms`**，认领吞吐 **`4,792.8 runs/s`**，累计 52 次数据库认领查询，**零重复认领**；单次认领查询延迟 **`P50 = 1.59ms`**、`P95 = 31.52ms`、`P99 = 37.89ms`。

## 2026-12-06 — M2 嵌入式控制台、加密密钥盒、防风暴告警与可选 Redis 日志总线

### 1. 零新增第三方 Go 依赖
- AES-256-GCM 密钥盒（`internal/security/crypto.go`）、HMAC-SHA256 认证与 Session Cookie（`internal/security/auth.go`）、Webhook/飞书/钉钉/Telegram 告警发送器与滑动窗口限流（`internal/notify`）、以及 RESP2 Pub/Sub `RedisBroker`（`internal/logbus/redis.go`）全部基于 Go 标准库实现，`go.mod` 保持极简且离线可构建。

### 2. SSE 同源 Cookie 鉴权与最早边界脱敏
- 浏览器原生 `EventSource` 不支持自定义 `Authorization` 请求头，因此登录接口 `/api/v1/auth/login` 签发 `HttpOnly` + `SameSite=Lax` 的 HMAC-SHA256 Session Cookie，同时保留 `Authorization: Bearer <token>` 供 API/CLI 使用。
- `runner.executeRun` 仅在内存副本中展开 `${{secrets.NAME}}`，并将实际注入的明文按长度降序构造成不可变 `Redactor`，在写 `run_logs` 表和发布到 `logbus` 之前完成 `[REDACTED]` 替换，防止任何明文落库或流入 SSE。

### 3. 出站告警复用防 SSRF 客户端
- `notify.Dispatcher` 直接复用 `executor.NewSafeHTTPClient`，杜绝通过配置内网 Webhook 地址绕过 SSRF 防护的旁路。

### 4. 真实浏览器双视口实测修复
- 在 `1440×900` 桌面端与 `390×844` 移动端实测嵌入式 React + TypeScript 控制台，验证了 Cron 实时预览、任务触发与深墨终端 `[REDACTED]` 高亮，同时定位并修复了 390px 移动端顶栏 `New job` 按钮与右侧导航标签重叠、1440px 桌面端 Secrets 表操作列溢出的问题。

## 2026-11-28 — M1 骨架与安全底线落地

### 1. M1 刻意克制边界
- 不提前创建 M2/M3 目录（`notify/`、`security/`、`telemetry/`、`agent/`、`proto/`、`web/`），也不写无调用方的空接口。
- 零 Redis 依赖：`logbus` 只实现具体类型 `MemoryBroker`，`docker-compose.yml` 只拉起 `postgres` 和 `takt`，把复杂度集中在调度与执行可靠性上。
- 前端选型定为 **React + TypeScript + Vite**，留待 M2 接入并通过 `go:embed` 打包进单二进制。

### 2. 防 SSRF 的核心要点（`internal/executor/ssrf.go`）
- 仅在创建任务时做 URL 字符串校验是不够的，还必须防御 **DNS Rebinding**、**多 A/AAAA 记录混杂内网 IP**、**IPv4-mapped IPv6 (`::ffff:127.0.0.1`)** 以及 **302 重定向到 `169.254.169.254`**。
- 做法：禁用默认环境 `Proxy`，在自定义 `DialContext` 里先解析全部 IP、调用 `addr.Unmap()` 统一校验黑名单网段，全部通过后再直接 Dial 校验过的 IP 字面量；`CheckRedirect` 对每一跳复检协议与主机。

### 3. Windows / Unix 跨平台子进程组强杀（踩坑记录）
- **Unix (`proc_unix.go`)**：设置 `SysProcAttr{Setpgid: true}`，超时后 `syscall.Kill(-pid, syscall.SIGKILL)` 杀掉整组。
- **Windows (`proc_windows.go`)**：单靠 `cmd.Process.Kill()` 只会杀掉 `cmd.exe`，其派生的子进程会残留。改用 Win32 Job Object（`CreateJobObject` + `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` + `AssignProcessToJobObject` + `TerminateJobObject`）统一终止进程树。
- **实测踩坑**：在 Windows 上使用 `exec.Command("cmd.exe", "/C", command)` 时，Go 的 `syscall.EscapeArg` 会把 `command` 中的双引号转义成 `\"`，而 `cmd.exe` 不识别 `\"` 导致带引号命令直接退出码 1。改为在 `proc_windows.go` 通过 `SysProcAttr{CmdLine: "cmd.exe /C " + command}` 传原始命令行后，子进程组超时强杀单测一次通过。
