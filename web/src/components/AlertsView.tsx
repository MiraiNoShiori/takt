import { useState } from 'react'
import { api } from '../api'
import type { AlertChannel, AlertChannelKind, AlertEvent } from '../types'

interface Props {
  secretKeyConfigured: boolean
  channels: AlertChannel[]
  events: AlertEvent[]
  onRefresh: () => Promise<void>
}

export function AlertsView({ secretKeyConfigured, channels, events, onRefresh }: Props) {
  const [name, setName] = useState('')
  const [kind, setKind] = useState<AlertChannelKind>('webhook')
  const [url, setUrl] = useState('')
  const [secret, setSecret] = useState('')
  const [botToken, setBotToken] = useState('')
  const [chatID, setChatID] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const [testingID, setTestingID] = useState<string | null>(null)
  const [feedback, setFeedback] = useState<{ type: 'ok' | 'error'; text: string } | null>(null)

  const handleCreate = async (e: React.FormEvent) => {
    e.preventDefault()
    setFeedback(null)
    setSubmitting(true)
    try {
      const config =
        kind === 'telegram'
          ? { bot_token: botToken.trim(), chat_id: chatID.trim(), url: url.trim() || undefined }
          : { url: url.trim(), secret: secret.trim() || undefined }
      await api.createAlertChannel({
        name: name.trim(),
        kind,
        config,
        enabled: true,
      })
      setName('')
      setUrl('')
      setSecret('')
      setBotToken('')
      setChatID('')
      setFeedback({ type: 'ok', text: 'Alert channel created with encrypted credentials.' })
      await onRefresh()
    } catch (err) {
      setFeedback({
        type: 'error',
        text: err instanceof Error ? err.message : 'Failed to create alert channel',
      })
    } finally {
      setSubmitting(false)
    }
  }

  const handleTest = async (ch: AlertChannel) => {
    setFeedback(null)
    setTestingID(ch.id)
    try {
      await api.testAlertChannel(ch.id)
      setFeedback({ type: 'ok', text: `Test notification sent via "${ch.name}".` })
      await onRefresh()
    } catch (err) {
      setFeedback({
        type: 'error',
        text: err instanceof Error ? err.message : `Test failed for "${ch.name}"`,
      })
      await onRefresh()
    } finally {
      setTestingID(null)
    }
  }

  const handleDelete = async (ch: AlertChannel) => {
    if (!window.confirm(`Delete alert channel "${ch.name}"?`)) return
    await api.deleteAlertChannel(ch.id)
    await onRefresh()
  }

  return (
    <div>
      <div className="page-header">
        <div>
          <h1>Alert channels and delivery log</h1>
          <p className="page-subtitle">
            Deliver failure and recovery alerts with sliding-window throttling to stop alert storms.
          </p>
        </div>
      </div>

      {!secretKeyConfigured && (
        <div className="banner warn">
          Set TAKT_SECRET_KEY on the server before creating alert channels so webhook URLs and bot
          tokens can be encrypted at rest with AES-256-GCM.
        </div>
      )}

      {feedback && <div className={`banner ${feedback.type}`}>{feedback.text}</div>}

      <div className="two-col-section">
        <div className="panel">
          <div className="panel-header">
            <h2 className="panel-title">Add alert channel</h2>
          </div>
          <form onSubmit={handleCreate} style={{ padding: 18, display: 'flex', flexDirection: 'column', gap: 12 }}>
            <div className="field">
              <label htmlFor="ch-name">Channel name</label>
              <input
                id="ch-name"
                required
                placeholder="ops-feishu-group"
                value={name}
                onChange={(e) => setName(e.target.value)}
              />
            </div>

            <div className="field">
              <label>Provider</label>
              <div className="segmented">
                {(['webhook', 'feishu', 'dingtalk', 'telegram'] as AlertChannelKind[]).map((k) => (
                  <button
                    key={k}
                    type="button"
                    className={kind === k ? 'active' : ''}
                    onClick={() => setKind(k)}
                  >
                    {k}
                  </button>
                ))}
              </div>
            </div>

            {kind === 'telegram' ? (
              <>
                <div className="field">
                  <label htmlFor="ch-bot">Bot token</label>
                  <input
                    id="ch-bot"
                    type="password"
                    required
                    value={botToken}
                    onChange={(e) => setBotToken(e.target.value)}
                    placeholder="123456:ABC-DEF..."
                  />
                </div>
                <div className="field">
                  <label htmlFor="ch-chat">Chat ID</label>
                  <input
                    id="ch-chat"
                    className="mono"
                    required
                    value={chatID}
                    onChange={(e) => setChatID(e.target.value)}
                    placeholder="-1001234567890"
                  />
                </div>
                <div className="field">
                  <label htmlFor="ch-api-base">API base URL (optional)</label>
                  <input
                    id="ch-api-base"
                    className="mono"
                    value={url}
                    onChange={(e) => setUrl(e.target.value)}
                    placeholder="https://api.telegram.org"
                  />
                </div>
              </>
            ) : (
              <>
                <div className="field">
                  <label htmlFor="ch-url">Webhook URL</label>
                  <input
                    id="ch-url"
                    className="mono"
                    required
                    value={url}
                    onChange={(e) => setUrl(e.target.value)}
                    placeholder="https://open.feishu.cn/open-apis/bot/v2/hook/..."
                  />
                </div>
                <div className="field">
                  <label htmlFor="ch-secret">Signing secret (optional)</label>
                  <input
                    id="ch-secret"
                    type="password"
                    value={secret}
                    onChange={(e) => setSecret(e.target.value)}
                    placeholder="HMAC signing key"
                  />
                </div>
              </>
            )}

            <button
              type="submit"
              className="btn-primary"
              disabled={!secretKeyConfigured || submitting}
            >
              {submitting ? 'Saving...' : 'Create channel'}
            </button>
          </form>
        </div>

        <div style={{ display: 'flex', flexDirection: 'column', gap: 18 }}>
          <div className="panel">
            <div className="panel-header">
              <h2 className="panel-title">Configured channels ({channels.length})</h2>
            </div>
            <div className="table-scroll">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Name</th>
                    <th>Provider</th>
                    <th>Target</th>
                    <th>Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {channels.length === 0 ? (
                    <tr>
                      <td colSpan={4} className="empty-state">
                        No alert channels yet.
                      </td>
                    </tr>
                  ) : (
                    channels.map((ch) => (
                      <tr key={ch.id}>
                        <td className="row-primary">{ch.name}</td>
                        <td className="mono">{ch.kind}</td>
                        <td className="mono row-secondary">{ch.target_hint || '-'}</td>
                        <td>
                          <div className="actions-inline">
                            <button
                              type="button"
                              className="btn-link"
                              disabled={testingID === ch.id}
                              onClick={() => void handleTest(ch)}
                            >
                              {testingID === ch.id ? 'Sending...' : 'Test'}
                            </button>
                            <button
                              type="button"
                              className="btn-link danger"
                              onClick={() => void handleDelete(ch)}
                            >
                              Delete
                            </button>
                          </div>
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </div>

          <div className="panel">
            <div className="panel-header">
              <h2 className="panel-title">Recent alert events</h2>
              <button type="button" className="btn-secondary" onClick={() => void onRefresh()}>
                Refresh
              </button>
            </div>
            <div className="table-scroll">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Job</th>
                    <th>Channel</th>
                    <th>Event</th>
                    <th>Status</th>
                    <th>Detail</th>
                  </tr>
                </thead>
                <tbody>
                  {events.length === 0 ? (
                    <tr>
                      <td colSpan={6} className="empty-state">
                        No alert deliveries recorded yet.
                      </td>
                    </tr>
                  ) : (
                    events.map((ev) => (
                      <tr key={ev.id}>
                        <td className="tabular row-secondary">
                          {new Date(ev.created_at).toLocaleString()}
                        </td>
                        <td className="row-primary">{ev.job_name || '-'}</td>
                        <td>{ev.channel_name || '-'}</td>
                        <td className="mono">{ev.event_type}</td>
                        <td>
                          <span className={`status-cell status-${ev.status}`}>{ev.status}</span>
                        </td>
                        <td className="row-secondary">{ev.error_message || ev.message || '-'}</td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </div>
    </div>
  )
}
