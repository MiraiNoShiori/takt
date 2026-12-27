import { useEffect, useMemo, useState } from 'react'
import { api } from '../api'
import {
  formatTriggerCondition,
  getAvailableUpstreamJobs,
  normalizeDependsOn,
  wouldCreateCycle,
} from '../lib/dag.ts'
import type {
  AgentNode,
  AlertChannel,
  HTTPProbeSpec,
  Job,
  JobInput,
  JobKind,
  OverlapPolicy,
  SecretItem,
  ShellSpec,
  TriggerCondition,
} from '../types'

interface Props {
  initialJob: Job | null
  jobs: Job[]
  shellEnabled: boolean
  channels: AlertChannel[]
  secrets: SecretItem[]
  agents: AgentNode[]
  onClose: () => void
  onSaved: () => Promise<void>
}

const CRON_PRESETS = [
  { label: 'Every 1m', value: '*/1 * * * *' },
  { label: 'Every 5m', value: '*/5 * * * *' },
  { label: 'Hourly', value: '0 * * * *' },
  { label: 'Daily 00:00', value: '0 0 * * *' },
  { label: 'Every 30s', value: '@every 30s' },
]

const COMMON_TIMEZONES = ['UTC', 'Asia/Shanghai', 'America/New_York', 'Europe/London', 'Asia/Tokyo']

const TRIGGER_CONDITIONS: TriggerCondition[] = ['on_success', 'on_failure', 'always']

export function JobModal({
  initialJob,
  jobs,
  shellEnabled,
  channels,
  secrets,
  agents,
  onClose,
  onSaved,
}: Props) {
  const isEdit = initialJob !== null
  const initHTTP = initialJob?.kind === 'http_probe' ? (initialJob.spec as HTTPProbeSpec) : null
  const initShell = initialJob?.kind === 'shell' ? (initialJob.spec as ShellSpec) : null
  const initLabels = initialJob?.target_labels ?? {}
  const initLabelStr = Object.entries(initLabels)
    .map(([k, v]) => `${k}=${v}`)
    .join(', ')

  const [name, setName] = useState(initialJob?.name ?? '')
  const [kind, setKind] = useState<JobKind>(initialJob?.kind ?? 'http_probe')
  const [schedule, setSchedule] = useState(initialJob?.schedule ?? '*/5 * * * *')
  const [timezone, setTimezone] = useState(initialJob?.timezone ?? 'UTC')
  const [overlapPolicy, setOverlapPolicy] = useState<OverlapPolicy>(
    initialJob?.overlap_policy ?? 'skip',
  )
  const [timeoutSeconds, setTimeoutSeconds] = useState(initialJob?.timeout_seconds ?? 30)
  const [maxRetries, setMaxRetries] = useState(initialJob?.max_retries ?? 0)
  const [enabled, setEnabled] = useState(initialJob?.enabled ?? true)
  const [alertChannelIDs, setAlertChannelIDs] = useState<string[]>(
    initialJob?.alert_channel_ids ?? [],
  )
  const [alertOnRecovery, setAlertOnRecovery] = useState(initialJob?.alert_on_recovery ?? true)
  const [targetMode, setTargetMode] = useState<'local' | 'remote'>(
    Object.keys(initLabels).length > 0 ? 'remote' : 'local',
  )
  const [targetLabelsText, setTargetLabelsText] = useState(initLabelStr)
  const [dependsOn, setDependsOn] = useState<string[]>(() =>
    normalizeDependsOn(initialJob?.depends_on ?? [], initialJob?.id),
  )
  const [triggerCondition, setTriggerCondition] = useState<TriggerCondition>(
    initialJob?.trigger_condition ?? 'on_success',
  )

  // HTTP probe fields
  const [url, setUrl] = useState(initHTTP?.url ?? 'https://example.com/health')
  const [method, setMethod] = useState(initHTTP?.method ?? 'GET')
  const [expectedStatus, setExpectedStatus] = useState(initHTTP?.expected_status ?? 200)
  const [bodyContains, setBodyContains] = useState(initHTTP?.body_contains ?? '')
  const [headersJSON, setHeadersJSON] = useState(
    initHTTP?.headers ? JSON.stringify(initHTTP.headers, null, 2) : '{}',
  )
  const [body, setBody] = useState(initHTTP?.body ?? '')

  // Shell fields
  const [command, setCommand] = useState(initShell?.command ?? '')
  const [workDir, setWorkDir] = useState(initShell?.work_dir ?? '')
  const [envJSON, setEnvJSON] = useState(
    initShell?.env ? JSON.stringify(initShell.env, null, 2) : '{}',
  )

  const [previewTimes, setPreviewTimes] = useState<string[]>([])
  const [previewError, setPreviewError] = useState<string | null>(null)
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [copiedSecret, setCopiedSecret] = useState<string | null>(null)

  const upstreamCandidates = useMemo(
    () => getAvailableUpstreamJobs(jobs, initialJob?.id),
    [jobs, initialJob?.id],
  )

  useEffect(() => {
    const timer = window.setTimeout(async () => {
      const expr = schedule.trim()
      if (!expr) {
        setPreviewTimes([])
        setPreviewError('Schedule cannot be empty')
        return
      }
      try {
        const res = await api.previewCron(expr, timezone, 5)
        setPreviewTimes(res.next_times)
        setPreviewError(null)
      } catch (err) {
        setPreviewTimes([])
        setPreviewError(err instanceof Error ? err.message : 'Invalid schedule')
      }
    }, 220)
    return () => window.clearTimeout(timer)
  }, [schedule, timezone])

  const toggleChannel = (id: string) => {
    setAlertChannelIDs((prev) =>
      prev.includes(id) ? prev.filter((item) => item !== id) : [...prev, id],
    )
  }

  const toggleDependency = (id: string) => {
    setDependsOn((prev) =>
      prev.includes(id) ? prev.filter((item) => item !== id) : [...prev, id],
    )
  }

  const copySecretPlaceholder = (secretName: string) => {
    const snippet = `\${{secrets.${secretName}}}`
    void navigator.clipboard?.writeText(snippet)
    setCopiedSecret(secretName)
    window.setTimeout(() => setCopiedSecret(null), 1500)
  }

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    setError(null)

    let spec: HTTPProbeSpec | ShellSpec
    if (kind === 'http_probe') {
      let headers: Record<string, string> | undefined
      const rawH = headersJSON.trim()
      if (rawH && rawH !== '{}') {
        try {
          headers = JSON.parse(rawH) as Record<string, string>
        } catch {
          setError('Headers must be a valid JSON object')
          return
        }
      }
      spec = {
        url: url.trim(),
        method,
        expected_status: Number(expectedStatus) || 0,
        body_contains: bodyContains.trim() || undefined,
        headers,
        body: body || undefined,
      }
    } else {
      let env: Record<string, string> | undefined
      const rawE = envJSON.trim()
      if (rawE && rawE !== '{}') {
        try {
          env = JSON.parse(rawE) as Record<string, string>
        } catch {
          setError('Environment variables must be a valid JSON object')
          return
        }
      }
      spec = {
        command: command.trim(),
        work_dir: workDir.trim() || undefined,
        env,
      }
    }

    const targetLabels: Record<string, string> = {}
    if (targetMode === 'remote') {
      const pairs = targetLabelsText
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
      if (pairs.length === 0) {
        setError('Specify at least one label (e.g. env=edge) when routing to remote agents')
        return
      }
      for (const pair of pairs) {
        const idx = pair.indexOf('=')
        if (idx <= 0 || idx === pair.length - 1) {
          setError(`Invalid target label "${pair}" (expected key=value)`)
          return
        }
        targetLabels[pair.slice(0, idx).trim()] = pair.slice(idx + 1).trim()
      }
    }

    const payload: JobInput = {
      name: name.trim(),
      kind,
      schedule: schedule.trim(),
      timezone,
      overlap_policy: overlapPolicy,
      timeout_seconds: Number(timeoutSeconds) || 30,
      max_retries: Number(maxRetries) || 0,
      spec,
      enabled,
      alert_channel_ids: alertChannelIDs,
      alert_on_recovery: alertOnRecovery,
      target_labels: targetLabels,
      depends_on: normalizeDependsOn(dependsOn, initialJob?.id),
      trigger_condition: triggerCondition,
    }

    setSaving(true)
    try {
      if (isEdit && initialJob) {
        await api.updateJob(initialJob.id, payload)
      } else {
        await api.createJob(payload)
      }
      await onSaved()
      onClose()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to save job')
    } finally {
      setSaving(false)
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true" onClick={onClose}>
      <div className="modal-drawer" onClick={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <h2>{isEdit ? 'Edit scheduled job' : 'Create scheduled job'}</h2>
          <button type="button" className="btn-secondary" onClick={onClose}>
            Close
          </button>
        </div>

        <form onSubmit={handleSubmit} className="modal-body">
          {error && <div className="banner error">{error}</div>}

          <div className="field-grid">
            <div className="field full">
              <label htmlFor="job-name">Job name</label>
              <input
                id="job-name"
                required
                placeholder="checkout-api-health"
                value={name}
                onChange={(e) => setName(e.target.value)}
              />
            </div>

            <div className="field">
              <label>Executor kind</label>
              <div className="segmented" role="radiogroup" aria-label="Executor kind">
                <button
                  type="button"
                  className={kind === 'http_probe' ? 'active' : ''}
                  onClick={() => setKind('http_probe')}
                >
                  HTTP Probe
                </button>
                <button
                  type="button"
                  className={kind === 'shell' ? 'active' : ''}
                  onClick={() => setKind('shell')}
                >
                  Shell
                </button>
              </div>
              {kind === 'shell' && !shellEnabled && targetMode === 'local' && (
                <span className="field-hint">
                  Shell execution is disabled on this server (set TAKT_ENABLE_SHELL=true or route to a remote agent).
                </span>
              )}
            </div>

            <div className="field full">
              <label>Execution target</label>
              <div className="segmented" role="radiogroup" aria-label="Execution target">
                <button
                  type="button"
                  className={targetMode === 'local' ? 'active' : ''}
                  onClick={() => setTargetMode('local')}
                >
                  Local server
                </button>
                <button
                  type="button"
                  className={targetMode === 'remote' ? 'active' : ''}
                  onClick={() => setTargetMode('remote')}
                >
                  Remote agent (labels)
                </button>
              </div>
              {targetMode === 'remote' && (
                <>
                  <input
                    id="job-target-labels"
                    className="mono"
                    style={{ marginTop: 6 }}
                    value={targetLabelsText}
                    onChange={(e) => setTargetLabelsText(e.target.value)}
                    placeholder="env=edge, region=sg"
                  />
                  {agents.some((a) => a.status === 'online' && Object.keys(a.labels ?? {}).length > 0) && (
                    <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6, marginTop: 6 }}>
                      {agents
                        .filter((a) => a.status === 'online')
                        .map((a) => {
                          const s = Object.entries(a.labels ?? {})
                            .map(([k, v]) => `${k}=${v}`)
                            .join(', ')
                          if (!s) return null
                          return (
                            <button
                              key={a.id}
                              type="button"
                              className="btn-secondary mono"
                              onClick={() => setTargetLabelsText(s)}
                            >
                              {a.id}: {s}
                            </button>
                          )
                        })}
                    </div>
                  )}
                </>
              )}
            </div>

            <div className="field">
              <label htmlFor="job-overlap">Overlap policy</label>
              <select
                id="job-overlap"
                value={overlapPolicy}
                onChange={(e) => setOverlapPolicy(e.target.value as OverlapPolicy)}
              >
                <option value="skip">skip (drop overlapping trigger)</option>
                <option value="queue">queue (run sequentially)</option>
                <option value="replace">replace (cancel active run)</option>
              </select>
            </div>

            <div className="field full">
              <label htmlFor="job-schedule">Schedule expression</label>
              <div className="segmented" style={{ marginBottom: 6 }}>
                {CRON_PRESETS.map((preset) => (
                  <button
                    key={preset.value}
                    type="button"
                    className={schedule.trim() === preset.value ? 'active' : ''}
                    onClick={() => setSchedule(preset.value)}
                  >
                    {preset.label}
                  </button>
                ))}
              </div>
              <input
                id="job-schedule"
                className="mono"
                required
                value={schedule}
                onChange={(e) => setSchedule(e.target.value)}
                placeholder="*/5 * * * * or @every 30s"
              />
            </div>

            <div className="field">
              <label htmlFor="job-tz">Timezone</label>
              <select
                id="job-tz"
                value={timezone}
                onChange={(e) => setTimezone(e.target.value)}
              >
                {COMMON_TIMEZONES.map((tz) => (
                  <option key={tz} value={tz}>
                    {tz}
                  </option>
                ))}
              </select>
            </div>

            <div className="field">
              <label htmlFor="job-timeout">Timeout (seconds) / Max retries</label>
              <div style={{ display: 'flex', gap: 8 }}>
                <input
                  id="job-timeout"
                  type="number"
                  min={1}
                  max={3600}
                  value={timeoutSeconds}
                  onChange={(e) => setTimeoutSeconds(Number(e.target.value))}
                />
                <input
                  aria-label="Max retries"
                  type="number"
                  min={0}
                  max={10}
                  value={maxRetries}
                  onChange={(e) => setMaxRetries(Number(e.target.value))}
                />
              </div>
            </div>

            <div className="field full">
              <div className="cron-preview-box">
                <strong>Next 5 scheduled triggers ({timezone})</strong>
                {previewError ? (
                  <div style={{ color: 'var(--err)', marginTop: 4 }}>{previewError}</div>
                ) : (
                  <ol className="cron-preview-list">
                    {previewTimes.map((t) => (
                      <li key={t}>{new Date(t).toLocaleString()}</li>
                    ))}
                  </ol>
                )}
              </div>
            </div>
          </div>

          <div className="dag-section">
            <div className="field-grid">
              <div className="field full">
                <label htmlFor="job-trigger-condition">DAG downstream trigger condition</label>
                <select
                  id="job-trigger-condition"
                  value={triggerCondition}
                  onChange={(e) => setTriggerCondition(e.target.value as TriggerCondition)}
                >
                  {TRIGGER_CONDITIONS.map((cond) => (
                    <option key={cond} value={cond}>
                      {cond} — {formatTriggerCondition(cond)}
                    </option>
                  ))}
                </select>
              </div>

              <div className="field full">
                <label>Upstream dependencies ({dependsOn.length} selected)</label>
                {upstreamCandidates.length === 0 ? (
                  <span className="field-hint">
                    Create another job first to chain downstream DAG triggers.
                  </span>
                ) : (
                  <div className="checkbox-list dag-picker" role="group" aria-label="Upstream jobs">
                    {upstreamCandidates.map((candidate) => {
                      const cyclic = wouldCreateCycle(jobs, initialJob?.id, candidate.id)
                      return (
                        <label
                          key={candidate.id}
                          className={`checkbox-row ${cyclic ? 'muted-row' : ''}`}
                        >
                          <input
                            type="checkbox"
                            disabled={cyclic}
                            checked={dependsOn.includes(candidate.id)}
                            onChange={() => toggleDependency(candidate.id)}
                          />
                          <span>
                            {candidate.name}{' '}
                            <span className="mono row-secondary">
                              ({candidate.kind} · {candidate.schedule}
                              {!candidate.enabled ? ' · paused' : ''}
                              {cyclic ? ' · cycle blocked' : ''})
                            </span>
                          </span>
                        </label>
                      )
                    })}
                  </div>
                )}
              </div>
            </div>
          </div>

          {kind === 'http_probe' ? (
            <div className="field-grid">
              <div className="field">
                <label htmlFor="http-method">Method</label>
                <select
                  id="http-method"
                  value={method}
                  onChange={(e) => setMethod(e.target.value)}
                >
                  {['GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE'].map((m) => (
                    <option key={m} value={m}>
                      {m}
                    </option>
                  ))}
                </select>
              </div>
              <div className="field">
                <label htmlFor="http-status">Expected HTTP status</label>
                <input
                  id="http-status"
                  type="number"
                  min={0}
                  max={599}
                  value={expectedStatus}
                  onChange={(e) => setExpectedStatus(Number(e.target.value))}
                />
              </div>
              <div className="field full">
                <label htmlFor="http-url">Target URL</label>
                <input
                  id="http-url"
                  className="mono"
                  required
                  value={url}
                  onChange={(e) => setUrl(e.target.value)}
                  placeholder="https://api.example.com/health"
                />
              </div>
              <div className="field full">
                <label htmlFor="http-contains">Body contains (optional)</label>
                <input
                  id="http-contains"
                  className="mono"
                  value={bodyContains}
                  onChange={(e) => setBodyContains(e.target.value)}
                  placeholder="ok"
                />
              </div>
              <div className="field full">
                <label htmlFor="http-headers">Headers JSON (supports ${'{{secrets.NAME}}'})</label>
                <textarea
                  id="http-headers"
                  className="mono"
                  value={headersJSON}
                  onChange={(e) => setHeadersJSON(e.target.value)}
                />
              </div>
              {method !== 'GET' && method !== 'HEAD' && (
                <div className="field full">
                  <label htmlFor="http-body">Request body</label>
                  <textarea
                    id="http-body"
                    className="mono"
                    value={body}
                    onChange={(e) => setBody(e.target.value)}
                  />
                </div>
              )}
            </div>
          ) : (
            <div className="field-grid">
              <div className="field full">
                <label htmlFor="shell-cmd">Shell command (supports ${'{{secrets.NAME}}'})</label>
                <textarea
                  id="shell-cmd"
                  className="mono"
                  required
                  value={command}
                  onChange={(e) => setCommand(e.target.value)}
                  placeholder="echo backup complete"
                />
              </div>
              <div className="field full">
                <label htmlFor="shell-workdir">Working directory (optional)</label>
                <input
                  id="shell-workdir"
                  className="mono"
                  value={workDir}
                  onChange={(e) => setWorkDir(e.target.value)}
                />
              </div>
              <div className="field full">
                <label htmlFor="shell-env">Environment variables JSON</label>
                <textarea
                  id="shell-env"
                  className="mono"
                  value={envJSON}
                  onChange={(e) => setEnvJSON(e.target.value)}
                />
              </div>
            </div>
          )}

          {secrets.length > 0 && (
            <div className="cron-preview-box">
              <div style={{ fontWeight: 500, marginBottom: 6 }}>
                Available encrypted secrets (click to copy placeholder)
              </div>
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
                {secrets.map((s) => (
                  <button
                    key={s.id}
                    type="button"
                    className="btn-secondary mono"
                    onClick={() => copySecretPlaceholder(s.name)}
                  >
                    {copiedSecret === s.name ? 'Copied' : `\${{secrets.${s.name}}}`}
                  </button>
                ))}
              </div>
            </div>
          )}

          <div className="field">
            <label>Alert channels</label>
            {channels.length === 0 ? (
              <span className="field-hint">No alert channels configured yet.</span>
            ) : (
              <div className="checkbox-list">
                {channels.map((ch) => (
                  <label key={ch.id} className="checkbox-row">
                    <input
                      type="checkbox"
                      checked={alertChannelIDs.includes(ch.id)}
                      onChange={() => toggleChannel(ch.id)}
                    />
                    <span>
                      {ch.name} ({ch.kind})
                    </span>
                  </label>
                ))}
              </div>
            )}
          </div>

          <div style={{ display: 'flex', gap: 20, flexWrap: 'wrap' }}>
            <label className="checkbox-row">
              <input
                type="checkbox"
                checked={enabled}
                onChange={(e) => setEnabled(e.target.checked)}
              />
              <span>Enable schedule immediately</span>
            </label>
            <label className="checkbox-row">
              <input
                type="checkbox"
                checked={alertOnRecovery}
                onChange={(e) => setAlertOnRecovery(e.target.checked)}
              />
              <span>Send recovery alert when failing job succeeds</span>
            </label>
          </div>

          <div className="modal-footer" style={{ padding: '14px 0 0', marginTop: 4 }}>
            <button type="button" className="btn-secondary" onClick={onClose}>
              Cancel
            </button>
            <button type="submit" className="btn-primary" disabled={saving || Boolean(previewError)}>
              {saving ? 'Saving...' : isEdit ? 'Save changes' : 'Create job'}
            </button>
          </div>
        </form>
      </div>
    </div>
  )
}
