import { useState } from 'react'
import { api } from '../api'
import type { SecretItem } from '../types'

interface Props {
  secretKeyConfigured: boolean
  secrets: SecretItem[]
  onRefresh: () => Promise<void>
}

export function SecretsView({ secretKeyConfigured, secrets, onRefresh }: Props) {
  const [name, setName] = useState('')
  const [value, setValue] = useState('')
  const [description, setDescription] = useState('')
  const [saving, setSaving] = useState(false)
  const [copiedID, setCopiedID] = useState<string | null>(null)
  const [feedback, setFeedback] = useState<{ type: 'ok' | 'error'; text: string } | null>(null)

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    setFeedback(null)
    setSaving(true)
    try {
      await api.upsertSecret({
        name: name.trim(),
        value,
        description: description.trim(),
      })
      setName('')
      setValue('')
      setDescription('')
      setFeedback({
        type: 'ok',
        text: 'Secret encrypted with AES-256-GCM. Plaintext is never returned by the API.',
      })
      await onRefresh()
    } catch (err) {
      setFeedback({
        type: 'error',
        text: err instanceof Error ? err.message : 'Failed to store secret',
      })
    } finally {
      setSaving(false)
    }
  }

  const handleCopy = (sec: SecretItem) => {
    void navigator.clipboard?.writeText(`\${{secrets.${sec.name}}}`)
    setCopiedID(sec.id)
    window.setTimeout(() => setCopiedID(null), 1500)
  }

  const handleDelete = async (sec: SecretItem) => {
    if (!window.confirm(`Delete secret "${sec.name}"?`)) return
    await api.deleteSecret(sec.id)
    await onRefresh()
  }

  return (
    <div>
      <div className="page-header">
        <div>
          <h1>Encrypted secrets vault</h1>
          <p className="page-subtitle">
            Reference secrets as <span className="mono">${'{{secrets.NAME}}'}</span> in job specs;
            values are decrypted only in memory and redacted from all persisted and streamed logs.
          </p>
        </div>
      </div>

      {!secretKeyConfigured && (
        <div className="banner warn">
          TAKT_SECRET_KEY is not configured on the server. Set it in your environment to enable
          encrypted secret storage.
        </div>
      )}

      {feedback && <div className={`banner ${feedback.type}`}>{feedback.text}</div>}

      <div className="two-col-section">
        <div className="panel">
          <div className="panel-header">
            <h2 className="panel-title">Add or rotate secret</h2>
          </div>
          <form onSubmit={handleSubmit} style={{ padding: 18, display: 'flex', flexDirection: 'column', gap: 12 }}>
            <div className="field">
              <label htmlFor="sec-name">Secret name</label>
              <input
                id="sec-name"
                className="mono"
                required
                placeholder="API_BEARER_TOKEN"
                value={name}
                onChange={(e) => setName(e.target.value)}
              />
              <span className="field-hint">Letters, digits, and underscores only.</span>
            </div>

            <div className="field">
              <label htmlFor="sec-value">Secret value</label>
              <textarea
                id="sec-value"
                className="mono"
                required
                value={value}
                onChange={(e) => setValue(e.target.value)}
                placeholder="Paste token or password"
              />
            </div>

            <div className="field">
              <label htmlFor="sec-desc">Description (optional)</label>
              <input
                id="sec-desc"
                value={description}
                onChange={(e) => setDescription(e.target.value)}
                placeholder="Used by billing health probe"
              />
            </div>

            <button type="submit" className="btn-primary" disabled={!secretKeyConfigured || saving}>
              {saving ? 'Encrypting...' : 'Save encrypted secret'}
            </button>
          </form>
        </div>

        <div className="panel">
          <div className="panel-header">
            <h2 className="panel-title">Stored secrets ({secrets.length})</h2>
          </div>
          <div className="table-scroll">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Name</th>
                  <th>Usage placeholder</th>
                  <th>Updated</th>
                  <th>Actions</th>
                </tr>
              </thead>
              <tbody>
                {secrets.length === 0 ? (
                  <tr>
                    <td colSpan={4} className="empty-state">
                      No encrypted secrets stored yet.
                    </td>
                  </tr>
                ) : (
                  secrets.map((sec) => (
                    <tr key={sec.id}>
                      <td>
                        <div className="row-primary mono">{sec.name}</div>
                        {sec.description && <div className="row-secondary">{sec.description}</div>}
                      </td>
                      <td className="mono row-secondary">{`\${{secrets.${sec.name}}}`}</td>
                      <td className="tabular row-secondary">
                        {new Date(sec.updated_at).toLocaleString()}
                      </td>
                      <td>
                        <div className="actions-inline">
                          <button
                            type="button"
                            className="btn-link"
                            onClick={() => handleCopy(sec)}
                          >
                            {copiedID === sec.id ? 'Copied' : 'Copy ref'}
                          </button>
                          <button
                            type="button"
                            className="btn-link danger"
                            onClick={() => void handleDelete(sec)}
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
      </div>
    </div>
  )
}
