import { useState, type FormEvent } from 'react'
import { Link } from 'react-router-dom'
import { ApiError, api } from '../api'
import { EmptyState, ErrorBanner, LoadingState, Notice } from '../components/States'
import { formatDateTime, formatRelative } from '../format'
import { usePolling } from '../hooks/usePolling'

export function QueuesPage() {
  const queues = usePolling(api.getQueues, 5000)
  const [name, setName] = useState('')
  const [description, setDescription] = useState('')
  const [maxAttempts, setMaxAttempts] = useState('3')
  const [submitting, setSubmitting] = useState(false)
  const [formError, setFormError] = useState<string>()
  const [created, setCreated] = useState<string>()

  const submit = async (e: FormEvent) => {
    e.preventDefault()
    setFormError(undefined)
    setCreated(undefined)
    const trimmed = name.trim()
    if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(trimmed)) {
      setFormError('Queue name must be lowercase letters, digits, dashes or underscores, up to 64 characters.')
      return
    }
    const attempts = Number(maxAttempts)
    if (!Number.isInteger(attempts) || attempts < 1 || attempts > 100) {
      setFormError('Default max attempts must be a whole number between 1 and 100.')
      return
    }
    setSubmitting(true)
    try {
      const queue = await api.createQueue({
        name: trimmed,
        description: description.trim(),
        default_max_attempts: attempts,
      })
      setCreated(`Queue "${queue.name}" created.`)
      setName('')
      setDescription('')
      setMaxAttempts('3')
      queues.refresh()
    } catch (err) {
      setFormError(err instanceof ApiError ? err.message : 'Could not create the queue.')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <div className="stack">
      <div className="page-head">
        <div>
          <h1>Queues</h1>
          <p className="subtitle">Named job streams. Each queue has its own default max attempts.</p>
        </div>
        <div className="head-actions">
          <button type="button" className="btn btn-small" onClick={queues.refresh}>
            Refresh
          </button>
        </div>
      </div>

      <section className="card" aria-labelledby="create-queue-heading">
        <div className="card-head">
          <h2 id="create-queue-heading">Create queue</h2>
        </div>
        <form className="form-grid" onSubmit={submit} noValidate>
          <div className="field">
            <label htmlFor="queue-name">Name</label>
            <input
              id="queue-name"
              name="name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="emails"
              autoComplete="off"
              aria-describedby="queue-name-hint"
              aria-invalid={Boolean(formError && formError.startsWith('Queue name'))}
              required
            />
            <p id="queue-name-hint" className="hint">
              Lowercase letters, digits, dashes or underscores. Must start with a letter or digit.
            </p>
          </div>
          <div className="field">
            <label htmlFor="queue-description">Description</label>
            <input
              id="queue-description"
              name="description"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              placeholder="Outbound transactional email"
              autoComplete="off"
            />
          </div>
          <div className="field field-narrow">
            <label htmlFor="queue-attempts">Default max attempts</label>
            <input
              id="queue-attempts"
              name="default_max_attempts"
              type="number"
              min={1}
              max={100}
              value={maxAttempts}
              onChange={(e) => setMaxAttempts(e.target.value)}
              aria-describedby="queue-attempts-hint"
            />
            <p id="queue-attempts-hint" className="hint">
              1–100. Jobs can override this.
            </p>
          </div>
          <div className="form-actions">
            <button type="submit" className="btn btn-primary" disabled={submitting}>
              {submitting ? 'Creating…' : 'Create queue'}
            </button>
          </div>
        </form>
        {formError ? (
          <div className="banner banner-error" role="alert">
            {formError}
          </div>
        ) : null}
        {created ? <Notice>{created}</Notice> : null}
      </section>

      <section className="card" aria-labelledby="queues-list-heading">
        <div className="card-head">
          <h2 id="queues-list-heading">All queues</h2>
          <span className="muted small">{queues.data ? `${queues.data.length} total` : ''}</span>
        </div>
        {queues.loading && !queues.data ? (
          <LoadingState label="Loading queues…" />
        ) : queues.error && !queues.data ? (
          <ErrorBanner message={queues.error} onRetry={queues.refresh} />
        ) : queues.data && queues.data.length === 0 ? (
          <EmptyState title="No queues yet" message="Create the first queue with the form above." />
        ) : (
          <>
            {queues.error ? <ErrorBanner message={`Showing last known data. ${queues.error}`} onRetry={queues.refresh} /> : null}
            <div className="table-wrap">
              <table className="table">
                <caption className="sr-only">Queues and job counts</caption>
                <thead>
                  <tr>
                    <th scope="col">Queue</th>
                    <th scope="col">Description</th>
                    <th scope="col">Max attempts</th>
                    <th scope="col">Active</th>
                    <th scope="col">Completed</th>
                    <th scope="col">Dead-letter</th>
                    <th scope="col">Created</th>
                  </tr>
                </thead>
                <tbody>
                  {(queues.data ?? []).map((q) => {
                    const c = q.counts
                    const active = (c.queued ?? 0) + (c.scheduled ?? 0) + (c.running ?? 0) + (c.blocked ?? 0)
                    return (
                      <tr key={q.name}>
                        <td>
                          <Link to={`/jobs?queue=${encodeURIComponent(q.name)}`} className="id-link">
                            {q.name}
                          </Link>
                        </td>
                        <td>{q.description || <span className="muted">—</span>}</td>
                        <td className="num">{q.default_max_attempts}</td>
                        <td className="num">{active}</td>
                        <td className="num">{c.completed ?? 0}</td>
                        <td className="num">
                          {(c.dead ?? 0) > 0 ? <span className="badge badge-dead">{c.dead}</span> : 0}
                        </td>
                        <td title={formatDateTime(q.created_at)}>{formatRelative(q.created_at)}</td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            </div>
          </>
        )}
      </section>
    </div>
  )
}
