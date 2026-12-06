import { useState } from 'react'
import type { AgentNode, MetricsSummary } from '../types'

interface Props {
  agents: AgentNode[]
  metrics: MetricsSummary | null
  grpcAddr: string
  metricsEnabled: boolean
  onRefresh: () => Promise<void>
}

function formatLabels(labels: Record<string, string> | undefined): string {
  if (!labels) return ''
  return Object.entries(labels)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([k, v]) => `${k}=${v}`)
    .join(', ')
}

function formatBytes(bytes: number): string {
  if (!bytes || bytes < 1024) return `${bytes || 0} B`
  const mb = bytes / (1024 * 1024)
  if (mb >= 1) return `${mb.toFixed(1)} MiB`
  return `${(bytes / 1024).toFixed(1)} KiB`
}

export function AgentsView({ agents, metrics, grpcAddr, metricsEnabled, onRefresh }: Props) {
  const [copiedCmd, setCopiedCmd] = useState(false)

  const onlineAgents = agents.filter((a) => a.status === 'online')
  const totalSlots = onlineAgents.reduce((sum, a) => sum + a.concurrency, 0)
  const usedSlots = onlineAgents.reduce((sum, a) => sum + a.active_runs, 0)

  const connectTarget = grpcAddr
    ? grpcAddr.startsWith(':')
      ? `127.0.0.1${grpcAddr}`
      : grpcAddr
    : '127.0.0.1:9090'
  const sampleCmd = `TAKT_SERVER_ADDR=${connectTarget} TAKT_AGENT_LABELS=env=edge takt agent`

  const handleCopy = () => {
    void navigator.clipboard?.writeText(sampleCmd)
    setCopiedCmd(true)
    window.setTimeout(() => setCopiedCmd(false), 1600)
  }

  return (
    <div>
      <div className="page-header">
        <div>
          <h1>Agents & telemetry</h1>
          <p className="page-subtitle">
            Monitor remote gRPC workers, label routing capacity, automatic failover, and scheduler latency.
          </p>
        </div>
        <div className="actions-inline">
          {metricsEnabled && (
            <a
              href="/metrics"
              target="_blank"
              rel="noreferrer"
              className="btn-secondary"
              style={{ textDecoration: 'none' }}
            >
              Prometheus /metrics
            </a>
          )}
          <button type="button" className="btn-secondary" onClick={() => void onRefresh()}>
            Refresh
          </button>
        </div>
      </div>

      <section className="metrics-strip" aria-label="Distributed runtime telemetry">
        <div className="metric-cell">
          <div className="metric-label">Online agents</div>
          <div className="metric-value">
            {onlineAgents.length} / {agents.length}
          </div>
          <div className="metric-sub">
            {usedSlots} / {totalSlots} remote slots busy
          </div>
        </div>
        <div className="metric-cell">
          <div className="metric-label">Scheduler lag (P50 / P95)</div>
          <div className="metric-value tabular">
            {metrics
              ? `${metrics.scheduler_lag_p50_ms}ms / ${metrics.scheduler_lag_p95_ms}ms`
              : '—'}
          </div>
          <div className="metric-sub">
            DB claim P95: {metrics ? `${metrics.db_claim_p95_ms}ms` : '—'}
          </div>
        </div>
        <div className="metric-cell">
          <div className="metric-label">Failover & leases</div>
          <div className="metric-value tabular">{metrics ? metrics.agent_failovers : 0}</div>
          <div className="metric-sub">
            {metrics ? `${metrics.leases_reaped} expired leases reaped` : 'Lease guard active'}
          </div>
        </div>
        <div className="metric-cell">
          <div className="metric-label">Server runtime</div>
          <div className="metric-value tabular">
            {metrics ? `${metrics.goroutines} goroutines` : '—'}
          </div>
          <div className="metric-sub">
            {metrics ? `${formatBytes(metrics.mem_alloc_bytes)} heap, ${metrics.runs_completed_total} runs` : 'Idle'}
          </div>
        </div>
      </section>

      <div className="panel" style={{ marginBottom: 18 }}>
        <div className="panel-header">
          <h2 className="panel-title">Connect a remote worker</h2>
          <button type="button" className="btn-secondary" onClick={handleCopy}>
            {copiedCmd ? 'Copied' : 'Copy command'}
          </button>
        </div>
        <div style={{ padding: '14px 18px' }}>
          <div className="cmd-snippet mono">{sampleCmd}</div>
          <div className="field-hint" style={{ marginTop: 8 }}>
            Jobs with matching <span className="mono">target_labels</span> are atomically claimed over PostgreSQL{' '}
            <span className="mono">FOR UPDATE SKIP LOCKED</span> and streamed via gRPC ({grpcAddr || 'disabled'}).
          </div>
        </div>
      </div>

      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Registered agents</h2>
          <span className="field-hint mono">gRPC: {grpcAddr || 'disabled'}</span>
        </div>
        <div className="table-scroll">
          <table className="data-table">
            <thead>
              <tr>
                <th>Status</th>
                <th>Agent</th>
                <th>Labels</th>
                <th>Capacity</th>
                <th>Capabilities</th>
                <th>Last heartbeat</th>
              </tr>
            </thead>
            <tbody>
              {agents.length === 0 ? (
                <tr>
                  <td colSpan={6} className="empty-state">
                    No remote agents have connected yet. Start a worker with <span className="mono">takt agent</span> to execute label-routed jobs.
                  </td>
                </tr>
              ) : (
                agents.map((ag) => {
                  const labelStr = formatLabels(ag.labels)
                  return (
                    <tr key={ag.id}>
                      <td>
                        <span className={`status-cell status-${ag.status}`}>{ag.status}</span>
                      </td>
                      <td>
                        <div className="row-primary mono">{ag.id}</div>
                        <div className="row-secondary">
                          {ag.hostname || 'unknown host'} · {ag.version || 'dev'}
                        </div>
                      </td>
                      <td className="mono">{labelStr || '—'}</td>
                      <td className="tabular mono">
                        {ag.active_runs} / {ag.concurrency}
                      </td>
                      <td className="mono row-secondary">
                        http_probe{ag.shell_enabled ? ', shell' : ''}
                      </td>
                      <td className="tabular row-secondary">
                        {new Date(ag.last_heartbeat_at).toLocaleString()}
                      </td>
                    </tr>
                  )
                })
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  )
}
