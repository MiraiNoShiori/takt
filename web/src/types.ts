export type JobKind = 'http_probe' | 'shell'
export type OverlapPolicy = 'skip' | 'queue' | 'replace'
export type TriggerCondition = 'on_success' | 'on_failure' | 'always'
export type RunStatus =
  | 'pending'
  | 'running'
  | 'succeeded'
  | 'failed'
  | 'timed_out'
  | 'canceled'
export type LogStream = 'stdout' | 'stderr' | 'system'
export type AlertChannelKind = 'webhook' | 'feishu' | 'dingtalk' | 'telegram'
export type AlertEventType = 'failed' | 'timed_out' | 'recovered' | 'test'
export type AlertDeliveryStatus = 'sent' | 'suppressed' | 'failed'

export interface HTTPProbeSpec {
  url: string
  method?: string
  headers?: Record<string, string>
  body?: string
  expected_status?: number
  body_contains?: string
}

export interface ShellSpec {
  command: string
  work_dir?: string
  env?: Record<string, string>
}

export interface Job {
  id: string
  name: string
  kind: JobKind
  schedule: string
  timezone: string
  overlap_policy: OverlapPolicy
  timeout_seconds: number
  max_retries: number
  spec: HTTPProbeSpec | ShellSpec
  enabled: boolean
  alert_channel_ids: string[]
  alert_on_recovery: boolean
  target_labels?: Record<string, string>
  depends_on?: string[]
  trigger_condition?: TriggerCondition
  next_run_at?: string
  created_at: string
  updated_at: string
}

export interface JobInput {
  name: string
  kind: JobKind
  schedule: string
  timezone: string
  overlap_policy: OverlapPolicy
  timeout_seconds: number
  max_retries: number
  spec: HTTPProbeSpec | ShellSpec
  enabled: boolean
  alert_channel_ids: string[]
  alert_on_recovery: boolean
  target_labels?: Record<string, string>
  depends_on?: string[]
  trigger_condition?: TriggerCondition
}

export interface JobDAGResponse {
  job: Job
  upstream: Job[]
  downstream: Job[]
}

export interface JobListFilter {
  q?: string
  kind?: JobKind | ''
  enabled?: 'true' | 'false' | ''
}

export interface JobRun {
  id: string
  job_id: string
  job_name?: string
  trigger_type: 'schedule' | 'manual' | 'dag'
  parent_run_id?: string | null
  scheduled_at: string
  status: RunStatus
  attempt: number
  worker_id?: string
  exit_code?: number | null
  error_message?: string
  started_at?: string
  finished_at?: string
  created_at: string
}

export interface RunLog {
  id?: number
  run_id: string
  seq: number
  stream: LogStream
  content: string
  created_at: string
}

export interface SecretItem {
  id: string
  name: string
  description?: string
  created_at: string
  updated_at: string
}

export interface AlertChannelConfig {
  url?: string
  secret?: string
  bot_token?: string
  chat_id?: string
}

export interface AlertChannel {
  id: string
  name: string
  kind: AlertChannelKind
  target_hint?: string
  enabled: boolean
  created_at: string
  updated_at: string
}

export interface AlertEvent {
  id: string
  job_id?: string
  job_name?: string
  run_id?: string
  channel_id?: string
  channel_name?: string
  event_type: AlertEventType
  status: AlertDeliveryStatus
  message?: string
  error_message?: string
  created_at: string
}

export interface AuthState {
  auth_enabled: boolean
  authenticated: boolean
  shell_enabled: boolean
  secret_key_configured: boolean
  logbus: string
  grpc_addr?: string
  metrics_enabled?: boolean
  pprof_enabled?: boolean
}

export interface AgentNode {
  id: string
  hostname: string
  version: string
  labels: Record<string, string>
  concurrency: number
  active_runs: number
  shell_enabled: boolean
  status: 'online' | 'offline'
  last_heartbeat_at: string
  connected_at: string
  disconnected_at?: string
}

export interface MetricsSummary {
  scheduler_ticks: number
  runs_enqueued: number
  leases_reaped: number
  active_local_runs: number
  active_remote_runs: number
  online_agents: number
  agent_failovers: number
  scheduler_lag_p50_ms: number
  scheduler_lag_p95_ms: number
  db_claim_p95_ms: number
  runs_completed_total: number
  alerts_sent_total: number
  alerts_suppressed_total: number
  goroutines: number
  mem_alloc_bytes: number
  uptime_seconds: number
}

export interface CronPreviewResult {
  schedule: string
  timezone: string
  next_times: string[]
}
