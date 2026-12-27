import { buildJobsQueryString } from './lib/dag.ts'
import type {
  AgentNode,
  AlertChannel,
  AlertChannelConfig,
  AlertChannelKind,
  AlertEvent,
  AuthState,
  CronPreviewResult,
  Job,
  JobDAGResponse,
  JobInput,
  JobListFilter,
  JobRun,
  MetricsSummary,
  SecretItem,
} from './types.ts'

export class APIError extends Error {
  status: number
  constructor(status: number, message: string) {
    super(message)
    this.status = status
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    credentials: 'same-origin',
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
    ...init,
  })
  if (res.status === 204) {
    return undefined as T
  }
  const text = await res.text()
  let data: unknown = null
  if (text) {
    try {
      data = JSON.parse(text)
    } catch {
      data = { error: text }
    }
  }
  if (!res.ok) {
    const errMsg =
      typeof data === 'object' && data !== null && 'error' in data
        ? String((data as { error: unknown }).error)
        : `Request failed with HTTP ${res.status}`
    throw new APIError(res.status, errMsg)
  }
  return data as T
}

export const api = {
  getAuthMe: () => request<AuthState>('/api/v1/auth/me'),
  login: (credential: string) =>
    request<{ authenticated: boolean }>('/api/v1/auth/login', {
      method: 'POST',
      body: JSON.stringify({ credential }),
    }),
  logout: () =>
    request<{ authenticated: boolean }>('/api/v1/auth/logout', {
      method: 'POST',
    }),

  previewCron: (schedule: string, timezone: string, count = 5) =>
    request<CronPreviewResult>('/api/v1/cron/preview', {
      method: 'POST',
      body: JSON.stringify({ schedule, timezone, count }),
    }),

  listJobs: async (filter?: JobListFilter) =>
    (await request<{ items: Job[] }>(`/api/v1/jobs${buildJobsQueryString(filter)}`)).items,
  getJobDAG: (id: string) => request<JobDAGResponse>(`/api/v1/jobs/${id}/dag`),
  createJob: (input: JobInput) =>
    request<Job>('/api/v1/jobs', {
      method: 'POST',
      body: JSON.stringify(input),
    }),
  updateJob: (id: string, input: JobInput) =>
    request<Job>(`/api/v1/jobs/${id}`, {
      method: 'PUT',
      body: JSON.stringify(input),
    }),
  deleteJob: (id: string) =>
    request<void>(`/api/v1/jobs/${id}`, { method: 'DELETE' }),
  triggerJob: (id: string) =>
    request<JobRun>(`/api/v1/jobs/${id}/trigger`, { method: 'POST' }),

  listRecentRuns: async (limit = 80) =>
    (await request<{ items: JobRun[] }>(`/api/v1/runs?limit=${limit}`)).items,
  listJobRuns: async (jobId: string, limit = 50) =>
    (await request<{ items: JobRun[] }>(`/api/v1/jobs/${jobId}/runs?limit=${limit}`)).items,
  getRun: (id: string) => request<JobRun>(`/api/v1/runs/${id}`),
  cancelRun: (id: string) =>
    request<{ status: string }>(`/api/v1/runs/${id}/cancel`, { method: 'POST' }),

  listSecrets: async () =>
    (await request<{ items: SecretItem[] }>('/api/v1/secrets')).items,
  upsertSecret: (input: { name: string; value: string; description: string }) =>
    request<SecretItem>('/api/v1/secrets', {
      method: 'POST',
      body: JSON.stringify(input),
    }),
  deleteSecret: (id: string) =>
    request<void>(`/api/v1/secrets/${id}`, { method: 'DELETE' }),

  listAlertChannels: async () =>
    (await request<{ items: AlertChannel[] }>('/api/v1/alert-channels')).items,
  createAlertChannel: (input: {
    name: string
    kind: AlertChannelKind
    config: AlertChannelConfig
    enabled: boolean
  }) =>
    request<AlertChannel>('/api/v1/alert-channels', {
      method: 'POST',
      body: JSON.stringify(input),
    }),
  deleteAlertChannel: (id: string) =>
    request<void>(`/api/v1/alert-channels/${id}`, { method: 'DELETE' }),
  testAlertChannel: (id: string) =>
    request<AlertEvent>(`/api/v1/alert-channels/${id}/test`, { method: 'POST' }),
  listAlertEvents: async (limit = 60) =>
    (await request<{ items: AlertEvent[] }>(`/api/v1/alert-events?limit=${limit}`)).items,

  listAgents: async () => (await request<{ items: AgentNode[] }>('/api/v1/agents')).items,
  getMetricsSummary: () => request<MetricsSummary>('/api/v1/metrics/summary'),
}
