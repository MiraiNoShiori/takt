import { Suspense, lazy, useCallback, useEffect, useMemo, useState } from 'react'
import { APIError, api } from './api'
import { filterJobs, resolveJobNames, toJobUpdateInput } from './lib/dag.ts'
import type {
  AgentNode,
  AlertChannel,
  AlertEvent,
  AuthState,
  Job,
  JobKind,
  JobRun,
  MetricsSummary,
  SecretItem,
} from './types'

const RunsView = lazy(() =>
  import('./components/RunsView').then((m) => ({ default: m.RunsView })),
)
const AgentsView = lazy(() =>
  import('./components/AgentsView').then((m) => ({ default: m.AgentsView })),
)
const AlertsView = lazy(() =>
  import('./components/AlertsView').then((m) => ({ default: m.AlertsView })),
)
const SecretsView = lazy(() =>
  import('./components/SecretsView').then((m) => ({ default: m.SecretsView })),
)
const JobModal = lazy(() =>
  import('./components/JobModal').then((m) => ({ default: m.JobModal })),
)

type Tab = 'jobs' | 'runs' | 'agents' | 'alerts' | 'secrets'

export function App() {
  const [auth, setAuth] = useState<AuthState | null>(null)
  const [loginInput, setLoginInput] = useState('')
  const [loginError, setLoginError] = useState<string | null>(null)
  const [loggingIn, setLoggingIn] = useState(false)

  const [tab, setTab] = useState<Tab>('jobs')
  const [jobs, setJobs] = useState<Job[]>([])
  const [runs, setRuns] = useState<JobRun[]>([])
  const [channels, setChannels] = useState<AlertChannel[]>([])
  const [events, setEvents] = useState<AlertEvent[]>([])
  const [secrets, setSecrets] = useState<SecretItem[]>([])
  const [agents, setAgents] = useState<AgentNode[]>([])
  const [metrics, setMetrics] = useState<MetricsSummary | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)

  const [searchQuery, setSearchQuery] = useState('')
  const [kindFilter, setKindFilter] = useState<JobKind | ''>('')
  const [enabledFilter, setEnabledFilter] = useState<'true' | 'false' | ''>('')
  const [autoRefresh, setAutoRefresh] = useState(false)

  const [modalOpen, setModalOpen] = useState(false)
  const [editingJob, setEditingJob] = useState<Job | null>(null)
  const [runsJobFilter, setRunsJobFilter] = useState('')
  const [selectedRunID, setSelectedRunID] = useState<string | null>(null)

  const loadAuth = useCallback(async () => {
    try {
      const state = await api.getAuthMe()
      setAuth(state)
      return state
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to reach Takt server')
      return null
    }
  }, [])

  const loadWorkspace = useCallback(async () => {
    setError(null)
    try {
      const [j, r, c, e, s, ag, m] = await Promise.all([
        api.listJobs(),
        api.listRecentRuns(80),
        api.listAlertChannels(),
        api.listAlertEvents(60),
        api.listSecrets(),
        api.listAgents(),
        api.getMetricsSummary(),
      ])
      setJobs(j)
      setRuns(r)
      setChannels(c)
      setEvents(e)
      setSecrets(s)
      setAgents(ag)
      setMetrics(m)
    } catch (err) {
      if (err instanceof APIError && err.status === 401) {
        setAuth((prev) => (prev ? { ...prev, authenticated: false } : prev))
        return
      }
      setError(err instanceof Error ? err.message : 'Failed to load workspace data')
    }
  }, [])

  useEffect(() => {
    void (async () => {
      const state = await loadAuth()
      if (state?.authenticated) {
        await loadWorkspace()
      }
    })()
  }, [loadAuth, loadWorkspace])

  useEffect(() => {
    if (!autoRefresh || !auth?.authenticated) return
    const timer = window.setInterval(() => {
      void loadWorkspace()
    }, 5000)
    return () => window.clearInterval(timer)
  }, [autoRefresh, auth?.authenticated, loadWorkspace])

  const handleLogin = async (e: React.FormEvent) => {
    e.preventDefault()
    setLoginError(null)
    setLoggingIn(true)
    try {
      await api.login(loginInput)
      setLoginInput('')
      const state = await loadAuth()
      if (state?.authenticated) {
        await loadWorkspace()
      }
    } catch (err) {
      setLoginError(err instanceof Error ? err.message : 'Sign-in failed')
    } finally {
      setLoggingIn(false)
    }
  }

  const handleLogout = async () => {
    await api.logout()
    setAutoRefresh(false)
    setJobs([])
    setRuns([])
    setChannels([])
    setEvents([])
    setSecrets([])
    setAgents([])
    setMetrics(null)
    await loadAuth()
  }

  const handleTrigger = async (job: Job) => {
    setError(null)
    try {
      const run = await api.triggerJob(job.id)
      setNotice(`Triggered "${job.name}" (run ${run.id.slice(0, 8)}).`)
      await loadWorkspace()
      setRunsJobFilter(job.id)
      setSelectedRunID(run.id)
      setTab('runs')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to trigger job')
    }
  }

  const handleToggleEnabled = async (job: Job) => {
    setError(null)
    try {
      await api.updateJob(job.id, toJobUpdateInput(job, { enabled: !job.enabled }))
      await loadWorkspace()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to update job')
    }
  }

  const handleDeleteJob = async (job: Job) => {
    if (!window.confirm(`Delete job "${job.name}" and cancel active runs?`)) return
    await api.deleteJob(job.id)
    await loadWorkspace()
  }

  const filteredJobs = useMemo(
    () =>
      filterJobs(jobs, {
        q: searchQuery,
        kind: kindFilter,
        enabled: enabledFilter,
      }),
    [jobs, searchQuery, kindFilter, enabledFilter],
  )

  const modalJobs = useMemo(
    () => jobs.filter((j) => j.id !== editingJob?.id),
    [jobs, editingJob?.id],
  )

  const stats = useMemo(() => {
    const activeJobs = jobs.filter((j) => j.enabled).length
    const terminal = runs.filter(
      (r) => r.status === 'succeeded' || r.status === 'failed' || r.status === 'timed_out',
    )
    const ok = terminal.filter((r) => r.status === 'succeeded').length
    const rate = terminal.length > 0 ? Math.round((ok / terminal.length) * 100) : null
    const suppressed = events.filter((e) => e.status === 'suppressed').length
    const onlineAgents = agents.filter((a) => a.status === 'online').length
    return { activeJobs, rate, terminalCount: terminal.length, suppressed, onlineAgents }
  }, [jobs, runs, events, agents])

  if (!auth) {
    return (
      <div className="auth-shell">
        <div className="auth-box">
          <div className="brand">
            <span className="brand-mark">T</span>
            <span>Takt</span>
          </div>
          <h1>Connecting to server</h1>
          <p className="page-subtitle">
            {error || 'Checking runtime status and authentication policy...'}
          </p>
        </div>
      </div>
    )
  }

  if (auth.auth_enabled && !auth.authenticated) {
    return (
      <div className="auth-shell">
        <form className="auth-box" onSubmit={handleLogin}>
          <div className="brand">
            <span className="brand-mark">T</span>
            <span>Takt</span>
          </div>
          <h1>Sign in to Takt</h1>
          <p className="page-subtitle" style={{ marginBottom: 18 }}>
            Enter your admin password or API token to manage jobs and stream run logs.
          </p>
          {loginError && <div className="banner error">{loginError}</div>}
          <div className="field" style={{ marginBottom: 14 }}>
            <label htmlFor="auth-cred">Password or API token</label>
            <input
              id="auth-cred"
              type="password"
              required
              autoFocus
              value={loginInput}
              onChange={(e) => setLoginInput(e.target.value)}
            />
          </div>
          <button type="submit" className="btn-primary" style={{ width: '100%' }} disabled={loggingIn}>
            {loggingIn ? 'Signing in...' : 'Sign in'}
          </button>
        </form>
      </div>
    )
  }

  return (
    <div>
      <header className="topbar">
        <div className="topbar-inner">
          <div className="topbar-left">
            <a
              href="#jobs"
              className="brand"
              onClick={(e) => {
                e.preventDefault()
                setTab('jobs')
              }}
            >
              <span className="brand-mark">T</span>
              <span>Takt</span>
            </a>

            <nav className="nav-tabs" aria-label="Primary navigation">
              {(
                [
                  ['jobs', 'Jobs'],
                  ['runs', 'Runs & Logs'],
                  ['agents', 'Agents'],
                  ['alerts', 'Alerts'],
                  ['secrets', 'Secrets'],
                ] as [Tab, string][]
              ).map(([key, label]) => (
                <button
                  key={key}
                  type="button"
                  className={`nav-tab ${tab === key ? 'active' : ''}`}
                  onClick={() => {
                    setNotice(null)
                    setTab(key)
                  }}
                >
                  {label}
                </button>
              ))}
            </nav>
          </div>

          <div className="topbar-right">
            <div className="runtime-meta mono">
              <span>shell:{auth.shell_enabled ? 'on' : 'off'}</span>
              <span>bus:{auth.logbus}</span>
            </div>
            {auth.auth_enabled && (
              <button type="button" className="btn-secondary" onClick={() => void handleLogout()}>
                Sign out
              </button>
            )}
            <button
              type="button"
              className="btn-primary"
              onClick={() => {
                setEditingJob(null)
                setModalOpen(true)
              }}
            >
              New job
            </button>
          </div>
        </div>
      </header>

      <main className="workspace">
        {error && <div className="banner error">{error}</div>}
        {notice && <div className="banner ok">{notice}</div>}

        {tab === 'jobs' && (
          <div>
            <div className="page-header">
              <div>
                <h1>Scheduled jobs</h1>
                <p className="page-subtitle">
                  Manage recurring HTTP probes, guarded shell jobs, and downstream DAG workflows.
                </p>
              </div>
            </div>

            <section className="metrics-strip" aria-label="Runtime overview">
              <div className="metric-cell">
                <div className="metric-label">Active schedules</div>
                <div className="metric-value">
                  {stats.activeJobs} / {jobs.length}
                </div>
                <div className="metric-sub">Enabled jobs</div>
              </div>
              <div className="metric-cell">
                <div className="metric-label">Recent success rate</div>
                <div className="metric-value">
                  {stats.rate !== null ? `${stats.rate}%` : 'No runs'}
                </div>
                <div className="metric-sub">{stats.terminalCount} completed runs</div>
              </div>
              <div className="metric-cell">
                <div className="metric-label">Remote agents & lag</div>
                <div className="metric-value tabular">
                  {stats.onlineAgents} online
                </div>
                <div className="metric-sub">
                  {metrics
                    ? `P95 lag ${metrics.scheduler_lag_p95_ms}ms · ${metrics.agent_failovers} failovers`
                    : `${channels.length} alert channels`}
                </div>
              </div>
              <div className="metric-cell">
                <div className="metric-label">Security posture</div>
                <div className="metric-value">
                  {auth.secret_key_configured ? 'Vault ready' : 'Key unset'}
                </div>
                <div className="metric-sub">
                  {secrets.length} secrets, shell {auth.shell_enabled ? 'enabled' : 'disabled'}
                </div>
              </div>
            </section>

            <div className="panel">
              <div className="panel-header">
                <h2 className="panel-title">
                  Job inventory ({filteredJobs.length}
                  {filteredJobs.length !== jobs.length ? ` of ${jobs.length}` : ''})
                </h2>
                <div className="filter-bar">
                  <input
                    type="search"
                    aria-label="Search jobs"
                    className="filter-input"
                    placeholder="Filter name, schedule, URL..."
                    value={searchQuery}
                    onChange={(e) => setSearchQuery(e.target.value)}
                  />
                  <select
                    aria-label="Filter by kind"
                    className="filter-select"
                    value={kindFilter}
                    onChange={(e) => setKindFilter(e.target.value as JobKind | '')}
                  >
                    <option value="">All kinds</option>
                    <option value="http_probe">http_probe</option>
                    <option value="shell">shell</option>
                  </select>
                  <select
                    aria-label="Filter by status"
                    className="filter-select"
                    value={enabledFilter}
                    onChange={(e) =>
                      setEnabledFilter(e.target.value as 'true' | 'false' | '')
                    }
                  >
                    <option value="">All states</option>
                    <option value="true">Enabled</option>
                    <option value="false">Paused</option>
                  </select>
                  <label className="checkbox-row" style={{ whiteSpace: 'nowrap' }}>
                    <input
                      type="checkbox"
                      checked={autoRefresh}
                      onChange={(e) => setAutoRefresh(e.target.checked)}
                    />
                    <span>Live 5s</span>
                  </label>
                  <button type="button" className="btn-secondary" onClick={() => void loadWorkspace()}>
                    Refresh
                  </button>
                </div>
              </div>
              <div className="table-scroll">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Enabled</th>
                      <th>Job</th>
                      <th>Schedule</th>
                      <th>Next trigger</th>
                      <th>Policy & DAG</th>
                      <th>Actions</th>
                    </tr>
                  </thead>
                  <tbody>
                    {filteredJobs.length === 0 ? (
                      <tr>
                        <td colSpan={6} className="empty-state">
                          {jobs.length === 0
                            ? 'No jobs defined yet. Click New job to create your first HTTP probe or scheduled task.'
                            : 'No jobs match the current search or filter criteria.'}
                        </td>
                      </tr>
                    ) : (
                      filteredJobs.map((job) => {
                        const upstreamNames = resolveJobNames(jobs, job.depends_on)
                        return (
                          <tr key={job.id}>
                            <td>
                              <label className="switch" aria-label={`Toggle ${job.name}`}>
                                <input
                                  type="checkbox"
                                  checked={job.enabled}
                                  onChange={() => void handleToggleEnabled(job)}
                                />
                                <span className="switch-track" />
                              </label>
                            </td>
                            <td>
                              <div className="row-primary">{job.name}</div>
                              <div className="row-secondary mono">
                                {job.kind}{' '}
                                {job.kind === 'http_probe'
                                  ? (job.spec as { url?: string }).url
                                  : (job.spec as { command?: string }).command}
                              </div>
                            </td>
                            <td>
                              <div className="mono">{job.schedule}</div>
                              <div className="row-secondary">{job.timezone}</div>
                            </td>
                            <td className="tabular row-secondary">
                              {job.next_run_at ? new Date(job.next_run_at).toLocaleString() : 'Paused'}
                            </td>
                            <td>
                              <div className="mono">{job.overlap_policy}</div>
                              <div className="row-secondary">
                                {job.timeout_seconds}s · {job.max_retries} retries
                                {job.target_labels && Object.keys(job.target_labels).length > 0
                                  ? ` · remote(${Object.entries(job.target_labels)
                                      .map(([k, v]) => `${k}=${v}`)
                                      .join(',')})`
                                  : ' · local'}
                              </div>
                              {upstreamNames.length > 0 && (
                                <div className="row-secondary mono" style={{ marginTop: 4 }}>
                                  <span className="dag-badge">dag:{job.trigger_condition ?? 'on_success'}</span>{' '}
                                  after {upstreamNames.join(', ')}
                                </div>
                              )}
                            </td>
                            <td>
                              <div className="actions-inline">
                                <button
                                  type="button"
                                  className="btn-link"
                                  onClick={() => void handleTrigger(job)}
                                >
                                  Run now
                                </button>
                                <button
                                  type="button"
                                  className="btn-link"
                                  onClick={() => {
                                    setRunsJobFilter(job.id)
                                    setSelectedRunID(null)
                                    setTab('runs')
                                  }}
                                >
                                  Logs
                                </button>
                                <button
                                  type="button"
                                  className="btn-link"
                                  onClick={() => {
                                    setEditingJob(job)
                                    setModalOpen(true)
                                  }}
                                >
                                  Edit
                                </button>
                                <button
                                  type="button"
                                  className="btn-link danger"
                                  onClick={() => void handleDeleteJob(job)}
                                >
                                  Delete
                                </button>
                              </div>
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
        )}

        <Suspense
          fallback={
            tab !== 'jobs' ? (
              <div className="panel" style={{ padding: 24, color: 'var(--text-muted)' }}>
                Loading view...
              </div>
            ) : null
          }
        >
          {tab === 'runs' && (
            <RunsView
              jobs={jobs}
              runs={runs}
              initialJobFilter={runsJobFilter}
              selectedRunID={selectedRunID}
              onSelectRun={setSelectedRunID}
              onRefresh={loadWorkspace}
            />
          )}

          {tab === 'agents' && (
            <AgentsView
              agents={agents}
              metrics={metrics}
              grpcAddr={auth.grpc_addr ?? ''}
              metricsEnabled={Boolean(auth.metrics_enabled)}
              onRefresh={loadWorkspace}
            />
          )}

          {tab === 'alerts' && (
            <AlertsView
              secretKeyConfigured={auth.secret_key_configured}
              channels={channels}
              events={events}
              onRefresh={loadWorkspace}
            />
          )}

          {tab === 'secrets' && (
            <SecretsView
              secretKeyConfigured={auth.secret_key_configured}
              secrets={secrets}
              onRefresh={loadWorkspace}
            />
          )}
        </Suspense>
      </main>

      {modalOpen && (
        <Suspense fallback={null}>
          <JobModal
            initialJob={editingJob}
            jobs={modalJobs}
            shellEnabled={auth.shell_enabled}
            channels={channels}
            secrets={secrets}
            agents={agents}
            onClose={() => setModalOpen(false)}
            onSaved={loadWorkspace}
          />
        </Suspense>
      )}
    </div>
  )
}
