import { useEffect, useMemo, useRef, useState } from 'react'
import { api } from '../api'
import type { Job, JobRun, RunLog } from '../types'

interface Props {
  jobs: Job[]
  runs: JobRun[]
  initialJobFilter: string
  selectedRunID: string | null
  onSelectRun: (runID: string) => void
  onRefresh: () => Promise<void>
}

function formatDuration(run: JobRun): string {
  if (!run.started_at) return 'Queued'
  const start = new Date(run.started_at).getTime()
  const end = run.finished_at ? new Date(run.finished_at).getTime() : Date.now()
  const ms = Math.max(0, end - start)
  if (ms < 1000) return `${ms}ms`
  return `${(ms / 1000).toFixed(1)}s`
}

function renderRedactedText(content: string) {
  const parts = content.split('[REDACTED]')
  if (parts.length === 1) return content
  return parts.map((part, idx) => (
    <span key={idx}>
      {part}
      {idx < parts.length - 1 && <span className="redacted-token">[REDACTED]</span>}
    </span>
  ))
}

export function RunsView({
  jobs,
  runs,
  initialJobFilter,
  selectedRunID,
  onSelectRun,
  onRefresh,
}: Props) {
  const [jobFilter, setJobFilter] = useState(initialJobFilter)
  const [statusFilter, setStatusFilter] = useState('all')
  const [logs, setLogs] = useState<RunLog[]>([])
  const [streamState, setStreamState] = useState<'idle' | 'streaming' | 'closed'>('idle')
  const [autoScroll, setAutoScroll] = useState(true)
  const [copied, setCopied] = useState(false)
  const termRef = useRef<HTMLDivElement | null>(null)

  useEffect(() => {
    setJobFilter(initialJobFilter)
  }, [initialJobFilter])

  const filteredRuns = useMemo(() => {
    return runs.filter((r) => {
      if (jobFilter && r.job_id !== jobFilter) return false
      if (statusFilter !== 'all' && r.status !== statusFilter) return false
      return true
    })
  }, [runs, jobFilter, statusFilter])

  const activeRun = useMemo(() => {
    if (selectedRunID) {
      const found = filteredRuns.find((r) => r.id === selectedRunID)
      if (found) return found
    }
    return filteredRuns[0] ?? null
  }, [filteredRuns, selectedRunID])

  const parentRunExists = useMemo(() => {
    if (!activeRun?.parent_run_id) return false
    return runs.some((r) => r.id === activeRun.parent_run_id)
  }, [runs, activeRun?.parent_run_id])

  useEffect(() => {
    if (!activeRun) {
      setLogs([])
      setStreamState('idle')
      return
    }
    setLogs([])
    setStreamState('streaming')

    const seenSeq = new Set<number>()
    const es = new EventSource(`/api/v1/runs/${activeRun.id}/logs/stream`)

    es.addEventListener('log', (evt) => {
      try {
        const entry = JSON.parse((evt as MessageEvent).data) as RunLog
        if (seenSeq.has(entry.seq)) return
        seenSeq.add(entry.seq)
        setLogs((prev) => [...prev, entry])
      } catch {
        // Ignore malformed chunks.
      }
    })

    es.addEventListener('done', () => {
      setStreamState('closed')
      es.close()
      void onRefresh()
    })

    es.onerror = () => {
      setStreamState('closed')
      es.close()
    }

    return () => {
      es.close()
    }
  }, [activeRun?.id])

  useEffect(() => {
    if (autoScroll && termRef.current) {
      termRef.current.scrollTop = termRef.current.scrollHeight
    }
  }, [logs, autoScroll])

  const handleCancel = async (runID: string) => {
    await api.cancelRun(runID)
    await onRefresh()
  }

  const copyLogs = () => {
    const text = logs
      .map((l) => `[${new Date(l.created_at).toLocaleTimeString()}] [${l.stream}] ${l.content}`)
      .join('\n')
    void navigator.clipboard?.writeText(text)
    setCopied(true)
    window.setTimeout(() => setCopied(false), 1500)
  }

  return (
    <div>
      <div className="page-header">
        <div>
          <h1>Run history and live logs</h1>
          <p className="page-subtitle">
            Inspect execution outcomes and stream real-time SSE output with automatic secret redaction.
          </p>
        </div>
        <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', alignItems: 'center' }}>
          <select
            aria-label="Filter by job"
            value={jobFilter}
            onChange={(e) => setJobFilter(e.target.value)}
            style={{
              padding: '7px 10px',
              border: '1px solid var(--border-strong)',
              borderRadius: 6,
              background: 'var(--surface)',
              fontSize: 'var(--text-sm)',
            }}
          >
            <option value="">All jobs</option>
            {jobs.map((j) => (
              <option key={j.id} value={j.id}>
                {j.name}
              </option>
            ))}
          </select>

          <div className="segmented" role="tablist" aria-label="Status filter">
            {['all', 'running', 'succeeded', 'failed'].map((st) => (
              <button
                key={st}
                type="button"
                className={statusFilter === st ? 'active' : ''}
                onClick={() => setStatusFilter(st)}
              >
                {st === 'all' ? 'All' : st}
              </button>
            ))}
          </div>
        </div>
      </div>

      <div className="runs-split">
        <div className="panel">
          <div className="panel-header">
            <h2 className="panel-title">Recent runs ({filteredRuns.length})</h2>
            <button type="button" className="btn-secondary" onClick={() => void onRefresh()}>
              Refresh
            </button>
          </div>
          <div className="runs-list">
            {filteredRuns.length === 0 ? (
              <div className="empty-state">No runs match the current filter.</div>
            ) : (
              filteredRuns.map((run) => (
                <button
                  key={run.id}
                  type="button"
                  className={`run-item ${activeRun?.id === run.id ? 'selected' : ''}`}
                  onClick={() => onSelectRun(run.id)}
                >
                  <div className="run-item-top">
                    <span className="row-primary">{run.job_name || run.job_id.slice(0, 8)}</span>
                    <span className={`status-cell status-${run.status}`}>{run.status}</span>
                  </div>
                  <div className="run-item-meta">
                    <span className="run-badges mono">
                      <span>#{run.attempt}</span>
                      {run.trigger_type === 'dag' ? (
                        <span className="dag-badge">dag</span>
                      ) : (
                        <span>{run.trigger_type}</span>
                      )}
                      {run.parent_run_id && (
                        <span className="lineage-badge" title={`Parent run ${run.parent_run_id}`}>
                          parent:{run.parent_run_id.slice(0, 8)}
                        </span>
                      )}
                      <span>{formatDuration(run)}</span>
                    </span>
                    <span className="tabular">{new Date(run.created_at).toLocaleTimeString()}</span>
                  </div>
                  {run.error_message && (
                    <div className="row-secondary" style={{ color: 'var(--err)' }}>
                      {run.error_message}
                    </div>
                  )}
                </button>
              ))
            )}
          </div>
        </div>

        <div className="terminal-panel">
          <div className="terminal-header">
            <div>
              <div className="terminal-title">
                {activeRun ? `${activeRun.job_name || 'Run'} (${activeRun.id.slice(0, 8)})` : 'Select a run'}
              </div>
              <div className="terminal-sub mono">
                {activeRun
                  ? `status=${activeRun.status} trigger=${activeRun.trigger_type}${
                      activeRun.parent_run_id
                        ? ` parent=${activeRun.parent_run_id.slice(0, 8)}`
                        : ''
                    } exit=${activeRun.exit_code ?? '-'} stream=${streamState}`
                  : 'No active stream'}
              </div>
            </div>
            <div className="terminal-actions">
              {activeRun?.parent_run_id && parentRunExists && (
                <button
                  type="button"
                  className="terminal-btn"
                  onClick={() => {
                    setJobFilter('')
                    setStatusFilter('all')
                    onSelectRun(activeRun.parent_run_id!)
                  }}
                >
                  Parent run
                </button>
              )}
              {activeRun && (activeRun.status === 'running' || activeRun.status === 'pending') && (
                <button
                  type="button"
                  className="terminal-btn"
                  onClick={() => void handleCancel(activeRun.id)}
                >
                  Cancel run
                </button>
              )}
              <button
                type="button"
                className="terminal-btn"
                onClick={() => setAutoScroll((v) => !v)}
              >
                {autoScroll ? 'Auto-scroll: On' : 'Auto-scroll: Off'}
              </button>
              <button type="button" className="terminal-btn" onClick={copyLogs}>
                {copied ? 'Copied' : 'Copy logs'}
              </button>
            </div>
          </div>

          <div ref={termRef} className="terminal-body">
            {!activeRun ? (
              <div style={{ color: 'var(--term-muted)' }}>
                Trigger a job or pick a run from the left list to stream logs.
              </div>
            ) : logs.length === 0 ? (
              <div style={{ color: 'var(--term-muted)' }}>
                {streamState === 'streaming'
                  ? 'Waiting for log chunks...'
                  : 'No log lines were emitted for this run.'}
              </div>
            ) : (
              logs.map((entry) => (
                <div key={entry.seq} className="log-line">
                  <span className="log-seq">{entry.seq}</span>
                  <span className="log-time">
                    {new Date(entry.created_at).toLocaleTimeString([], { hour12: false })}
                  </span>
                  <span className={`log-${entry.stream}`}>{renderRedactedText(entry.content)}</span>
                </div>
              ))
            )}
          </div>
        </div>
      </div>
    </div>
  )
}
