import type {
  HTTPProbeSpec,
  Job,
  JobInput,
  JobListFilter,
  ShellSpec,
  TriggerCondition,
} from '../types.ts'

export function buildJobsQueryString(filter?: JobListFilter): string {
  if (!filter) return ''
  const params = new URLSearchParams()
  const q = filter.q?.trim()
  if (q) params.set('q', q)
  if (filter.kind) params.set('kind', filter.kind)
  if (filter.enabled === 'true' || filter.enabled === 'false') {
    params.set('enabled', filter.enabled)
  }
  const encoded = params.toString()
  return encoded ? `?${encoded}` : ''
}

export function filterJobs(jobs: Job[], filter: JobListFilter): Job[] {
  const q = (filter.q ?? '').trim().toLowerCase()
  return jobs.filter((job) => {
    if (filter.kind && job.kind !== filter.kind) return false
    if (filter.enabled === 'true' && !job.enabled) return false
    if (filter.enabled === 'false' && job.enabled) return false
    if (!q) return true

    const target =
      job.kind === 'http_probe'
        ? (job.spec as HTTPProbeSpec).url ?? ''
        : (job.spec as ShellSpec).command ?? ''
    const haystack = `${job.name} ${job.kind} ${job.schedule} ${target}`.toLowerCase()
    return haystack.includes(q)
  })
}

export function normalizeDependsOn(ids: string[], selfID?: string | null): string[] {
  const seen = new Set<string>()
  const out: string[] = []
  for (const raw of ids) {
    const id = raw.trim()
    if (!id || (selfID && id === selfID) || seen.has(id)) continue
    seen.add(id)
    out.push(id)
  }
  return out
}

export function wouldCreateCycle(
  jobs: Job[],
  jobID: string | null | undefined,
  candidateParentID: string,
): boolean {
  if (!jobID) return false
  if (candidateParentID === jobID) return true

  const byID = new Map<string, Job>()
  for (const job of jobs) {
    byID.set(job.id, job)
  }

  const visited = new Set<string>()
  const stack = [candidateParentID]
  while (stack.length > 0) {
    const curr = stack.pop()!
    if (curr === jobID) return true
    if (visited.has(curr)) continue
    visited.add(curr)
    const node = byID.get(curr)
    if (!node?.depends_on) continue
    for (const parent of node.depends_on) {
      if (!visited.has(parent)) {
        stack.push(parent)
      }
    }
  }
  return false
}

export function getAvailableUpstreamJobs(jobs: Job[], currentJobID?: string | null): Job[] {
  return jobs.filter((job) => job.id !== currentJobID)
}

export function resolveJobNames(jobs: Job[], ids?: string[]): string[] {
  if (!ids || ids.length === 0) return []
  const byID = new Map<string, string>()
  for (const job of jobs) {
    byID.set(job.id, job.name)
  }
  return ids.map((id) => byID.get(id) ?? id.slice(0, 8))
}

export function formatTriggerCondition(cond?: TriggerCondition): string {
  switch (cond) {
    case 'on_failure':
      return 'On upstream failure'
    case 'always':
      return 'Always on completion'
    case 'on_success':
    default:
      return 'On upstream success'
  }
}

export function toJobUpdateInput(job: Job, overrides?: Partial<JobInput>): JobInput {
  return {
    name: job.name,
    kind: job.kind,
    schedule: job.schedule,
    timezone: job.timezone,
    overlap_policy: job.overlap_policy,
    timeout_seconds: job.timeout_seconds,
    max_retries: job.max_retries,
    spec: job.spec,
    enabled: job.enabled,
    alert_channel_ids: job.alert_channel_ids ?? [],
    alert_on_recovery: job.alert_on_recovery,
    target_labels: job.target_labels ?? {},
    depends_on: job.depends_on ?? [],
    trigger_condition: job.trigger_condition ?? 'on_success',
    ...overrides,
  }
}
