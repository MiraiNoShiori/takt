import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'

import { APIError, api } from '../src/api.ts'
import {
  buildJobsQueryString,
  filterJobs,
  formatTriggerCondition,
  getAvailableUpstreamJobs,
  normalizeDependsOn,
  resolveJobNames,
  toJobUpdateInput,
  wouldCreateCycle,
} from '../src/lib/dag.ts'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const webRoot = path.resolve(__dirname, '..')
const distDir = path.join(webRoot, 'dist')
const assetsDir = path.join(distDir, 'assets')

function makeJob(overrides = {}) {
  return {
    id: '11111111-1111-1111-1111-111111111111',
    name: 'api-health',
    kind: 'http_probe',
    schedule: '*/5 * * * *',
    timezone: 'UTC',
    overlap_policy: 'skip',
    timeout_seconds: 30,
    max_retries: 1,
    spec: { url: 'https://example.com/healthz', method: 'GET', expected_status: 200 },
    enabled: true,
    alert_channel_ids: ['chan-1'],
    alert_on_recovery: true,
    target_labels: { env: 'prod' },
    depends_on: [],
    trigger_condition: 'on_success',
    created_at: '2026-01-01T00:00:00Z',
    updated_at: '2026-01-01T00:00:00Z',
    ...overrides,
  }
}

test('buildJobsQueryString omits empty params and serializes active filters', () => {
  assert.equal(buildJobsQueryString(), '')
  assert.equal(buildJobsQueryString({ q: '   ', kind: '', enabled: '' }), '')
  assert.equal(
    buildJobsQueryString({ q: '  probe ', kind: 'http_probe', enabled: 'true' }),
    '?q=probe&kind=http_probe&enabled=true',
  )
  assert.equal(buildJobsQueryString({ enabled: 'false' }), '?enabled=false')
})

test('filterJobs filters by query, kind, and enabled state', () => {
  const jobs = [
    makeJob({ id: 'a', name: 'edge-http', kind: 'http_probe', enabled: true }),
    makeJob({
      id: 'b',
      name: 'nightly-cleanup',
      kind: 'shell',
      schedule: '0 2 * * *',
      spec: { command: 'rm -rf /tmp/cache' },
      enabled: false,
    }),
  ]

  assert.equal(filterJobs(jobs, {}).length, 2)
  assert.deepEqual(
    filterJobs(jobs, { q: 'cache' }).map((j) => j.id),
    ['b'],
  )
  assert.deepEqual(
    filterJobs(jobs, { kind: 'http_probe' }).map((j) => j.id),
    ['a'],
  )
  assert.deepEqual(
    filterJobs(jobs, { enabled: 'false' }).map((j) => j.id),
    ['b'],
  )
})

test('DAG helpers validate cycles, deduplicate depends_on, and resolve names', () => {
  const jobA = makeJob({ id: 'job-a', name: 'fetch-data', depends_on: [] })
  const jobB = makeJob({ id: 'job-b', name: 'transform-data', depends_on: ['job-a'] })
  const jobC = makeJob({ id: 'job-c', name: 'publish-report', depends_on: ['job-b'] })
  const all = [jobA, jobB, jobC]

  assert.deepEqual(normalizeDependsOn([' job-a ', 'job-b', 'job-a', 'job-b'], 'job-b'), [
    'job-a',
  ])
  assert.deepEqual(
    getAvailableUpstreamJobs(all, 'job-b').map((j) => j.id),
    ['job-a', 'job-c'],
  )

  // jobA -> jobB -> jobC: setting jobA to depend on jobC or jobB would create a cycle
  assert.equal(wouldCreateCycle(all, 'job-a', 'job-a'), true)
  assert.equal(wouldCreateCycle(all, 'job-a', 'job-b'), true)
  assert.equal(wouldCreateCycle(all, 'job-a', 'job-c'), true)
  // jobC depending on jobA is acyclic
  assert.equal(wouldCreateCycle(all, 'job-c', 'job-a'), false)

  assert.deepEqual(resolveJobNames(all, ['job-a', '99999999-aaaa']), [
    'fetch-data',
    '99999999',
  ])
  assert.equal(formatTriggerCondition('on_success'), 'On upstream success')
  assert.equal(formatTriggerCondition('on_failure'), 'On upstream failure')
  assert.equal(formatTriggerCondition('always'), 'Always on completion')
})

test('toJobUpdateInput preserves DAG depends_on and trigger_condition when toggling enabled', () => {
  const job = makeJob({
    id: 'job-child',
    enabled: true,
    depends_on: ['job-parent-1', 'job-parent-2'],
    trigger_condition: 'always',
  })
  const payload = toJobUpdateInput(job, { enabled: false })
  assert.equal(payload.enabled, false)
  assert.deepEqual(payload.depends_on, ['job-parent-1', 'job-parent-2'])
  assert.equal(payload.trigger_condition, 'always')
  assert.deepEqual(payload.target_labels, { env: 'prod' })
  assert.deepEqual(payload.alert_channel_ids, ['chan-1'])
})

test('api client serializes job filters, calls DAG endpoint, and surfaces APIError', async () => {
  const originalFetch = globalThis.fetch
  const calls = []

  globalThis.fetch = async (url, init) => {
    calls.push({ url: String(url), init })
    if (String(url).endsWith('/dag')) {
      return new Response(
        JSON.stringify({
          job: makeJob({ id: 'job-b', depends_on: ['job-a'] }),
          upstream: [makeJob({ id: 'job-a' })],
          downstream: [],
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      )
    }
    if (init?.method === 'POST') {
      return new Response(JSON.stringify({ error: 'dependency cycle detected' }), {
        status: 400,
        headers: { 'Content-Type': 'application/json' },
      })
    }
    return new Response(JSON.stringify({ items: [makeJob()] }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  }

  try {
    const unfiltered = await api.listJobs()
    assert.equal(unfiltered.length, 1)
    assert.equal(calls[0].url, '/api/v1/jobs')

    await api.listJobs({ q: 'api', kind: 'http_probe', enabled: 'true' })
    assert.equal(calls[1].url, '/api/v1/jobs?q=api&kind=http_probe&enabled=true')

    const dag = await api.getJobDAG('job-b')
    assert.equal(calls[2].url, '/api/v1/jobs/job-b/dag')
    assert.equal(dag.upstream.length, 1)
    assert.equal(dag.upstream[0].id, 'job-a')

    await assert.rejects(
      () => api.createJob(toJobUpdateInput(makeJob())),
      (err) => err instanceof APIError && err.status === 400 && /cycle/.test(err.message),
    )
  } finally {
    globalThis.fetch = originalFetch
  }
})

test('built dist/ bundle meets <= 195 KB initial index JS budget and code-splits secondary views', () => {
  assert.equal(fs.existsSync(path.join(distDir, 'index.html')), true, 'dist/index.html must exist')
  const html = fs.readFileSync(path.join(distDir, 'index.html'), 'utf8')
  const assetFiles = fs.readdirSync(assetsDir)

  const indexChunks = assetFiles.filter((f) => /^index-.*\.js$/.test(f))
  assert.equal(indexChunks.length, 1, `expected single index-*.js chunk, found: ${indexChunks}`)

  const indexPath = path.join(assetsDir, indexChunks[0])
  const indexBytes = fs.statSync(indexPath).size
  assert.ok(
    indexBytes <= 195 * 1024,
    `expected ${indexChunks[0]} <= 195 KB (${195 * 1024} B), got ${indexBytes} B`,
  )
  assert.match(html, new RegExp(`assets/${indexChunks[0].replace('.', '\\.')}`))

  for (const prefix of ['AgentsView-', 'AlertsView-', 'SecretsView-', 'RunsView-', 'JobModal-']) {
    const matches = assetFiles.filter((f) => f.startsWith(prefix) && f.endsWith('.js'))
    assert.equal(matches.length, 1, `expected lazy chunk for ${prefix}*.js, found: ${matches}`)
  }
})
