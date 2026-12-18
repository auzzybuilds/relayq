import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { ApiError, api } from '../api'
import { AttemptBadge, StateBadge } from '../components/Badges'
import { ErrorBanner, LoadingState } from '../components/States'
import { formatDateTime, formatDuration, formatRelative, prettyJSON, shortId } from '../format'
import { usePolling } from '../hooks/usePolling'
import type { JobDetail } from '../types'

const CANCELLABLE = new Set(['blocked', 'scheduled', 'queued', 'running'])
const RETRYABLE = new Set(['failed', 'dead', 'cancelled'])

export function JobDetailPage() {
  const { id = '' } = useParams()
  const job = usePolling(() => api.getJob(id), 2000, id)
  const [busy, setBusy] = useState<'cancel' | 'retry' | undefined>()
  const [actionError, setActionError] = useState<string>()
  const [actionMessage, setActionMessage] = useState<string>()

  const runAction = async (kind: 'cancel' | 'retry') => {
    setBusy(kind)
    setActionError(undefined)
    setActionMessage(undefined)
    try {
      if (kind === 'cancel') {
        const updated = await api.cancelJob(id)
        setActionMessage(updated.state === 'running' ? 'Cancellation requested. The worker will stop the job at its next heartbeat.' : 'Job cancelled.')
      } else {
        const updated = await api.retryJob(id)
        setActionMessage(updated.state === 'queued' ? 'Job requeued. A worker will pick it up shortly.' : `Job is now ${updated.state}.`)
      }
      job.refresh()
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'Action failed. Try again.')
    } finally {
      setBusy(undefined)
    }
  }

  if (job.loading && !job.data) {
    return <LoadingState label="Loading job…" />
  }
  if (!job.data) {
    return (
      <div className="stack">
        <BackLink />
        <ErrorBanner message={job.error ?? 'Job not found.'} onRetry={job.refresh} />
      </div>
    )
  }

  const d: JobDetail = job.data
  const canCancel = CANCELLABLE.has(d.state)
  const canRetry = RETRYABLE.has(d.state)

  return (
    <div className="stack">
      <BackLink />
      <div className="page-head">
        <div>
          <h1 className="mono job-title">
            Job {shortId(d.id)}
            <StateBadge state={d.state} />
            {d.cancel_requested && d.state === 'running' ? <span className="badge badge-cancelled">Cancel requested</span> : null}
          </h1>
          <p className="subtitle mono" title={d.id}>
            {d.id}
          </p>
        </div>
        <div className="head-actions">
          <button type="button" className="btn btn-small" onClick={job.refresh}>
            Refresh
          </button>
          {canCancel ? (
            <button
              type="button"
              className="btn btn-danger"
              onClick={() => void runAction('cancel')}
              disabled={busy !== undefined || (d.state === 'running' && d.cancel_requested)}
            >
              {busy === 'cancel' ? 'Cancelling…' : d.state === 'running' ? 'Cancel running job' : 'Cancel job'}
            </button>
          ) : null}
          {canRetry ? (
            <button
              type="button"
              className="btn btn-primary"
              onClick={() => void runAction('retry')}
              disabled={busy !== undefined}
            >
              {busy === 'retry' ? 'Requeuing…' : d.state === 'dead' ? 'Requeue from dead-letter' : 'Retry job'}
            </button>
          ) : null}
        </div>
      </div>

      {job.error ? <ErrorBanner message={`Showing last known data. ${job.error}`} onRetry={job.refresh} /> : null}
      {actionError ? (
        <div className="banner banner-error" role="alert">
          {actionError}
        </div>
      ) : null}
      {actionMessage ? (
        <div className="banner banner-info" role="status">
          {actionMessage}
        </div>
      ) : null}

      {d.last_error ? (
        <section className="banner banner-error error-detail" aria-labelledby="last-error-heading">
          <div>
            <h2 id="last-error-heading">Last error</h2>
            <p className="mono">{d.last_error}</p>
          </div>
        </section>
      ) : null}

      <section className="card" aria-labelledby="details-heading">
        <div className="card-head">
          <h2 id="details-heading">Details</h2>
        </div>
        <dl className="def-grid">
          <div>
            <dt>Queue</dt>
            <dd>
              <Link to={`/jobs?queue=${encodeURIComponent(d.queue)}`} className="id-link">
                {d.queue}
              </Link>
            </dd>
          </div>
          <div>
            <dt>Kind</dt>
            <dd className="mono">{d.kind}</dd>
          </div>
          <div>
            <dt>Attempts</dt>
            <dd>
              {d.attempt} / {d.max_attempts}
            </dd>
          </div>
          <div>
            <dt>Priority</dt>
            <dd>{d.priority}</dd>
          </div>
          <div>
            <dt>Timeout</dt>
            <dd>{formatDuration(d.timeout_ms)}</dd>
          </div>
          <div>
            <dt>Run at</dt>
            <dd title={d.run_at}>{formatDateTime(d.run_at)}</dd>
          </div>
          <div>
            <dt>Created</dt>
            <dd title={d.created_at}>{formatDateTime(d.created_at)}</dd>
          </div>
          <div>
            <dt>Started</dt>
            <dd title={d.started_at}>{d.started_at ? formatDateTime(d.started_at) : '—'}</dd>
          </div>
          <div>
            <dt>Finished</dt>
            <dd title={d.finished_at}>{d.finished_at ? formatDateTime(d.finished_at) : '—'}</dd>
          </div>
          <div>
            <dt>Runtime</dt>
            <dd>{d.started_at && d.finished_at ? formatDuration(new Date(d.finished_at).getTime() - new Date(d.started_at).getTime()) : '—'}</dd>
          </div>
          <div>
            <dt>Worker</dt>
            <dd className="mono">{d.leased_by ?? '—'}</dd>
          </div>
          <div>
            <dt>Lease expires</dt>
            <dd title={d.lease_expires_at}>{d.lease_expires_at ? formatRelative(d.lease_expires_at) : '—'}</dd>
          </div>
          {d.idempotency_key ? (
            <div>
              <dt>Idempotency key</dt>
              <dd className="mono">{d.idempotency_key}</dd>
            </div>
          ) : null}
          {d.unique_key ? (
            <div>
              <dt>Unique key</dt>
              <dd className="mono">{d.unique_key}</dd>
            </div>
          ) : null}
          {d.workflow_id ? (
            <div>
              <dt>Workflow</dt>
              <dd className="mono">
                {shortId(d.workflow_id)} · {d.workflow_step ?? 'step'}
              </dd>
            </div>
          ) : null}
        </dl>
      </section>

      <div className="two-col">
        <section className="card" aria-labelledby="payload-heading">
          <div className="card-head">
            <h2 id="payload-heading">Payload</h2>
          </div>
          <pre className="code-block" tabIndex={0} aria-label="Job payload JSON">
            {prettyJSON(d.payload)}
          </pre>
        </section>
        <section className="card" aria-labelledby="result-heading">
          <div className="card-head">
            <h2 id="result-heading">Result</h2>
          </div>
          {d.result !== undefined && d.result !== null ? (
            <pre className="code-block" tabIndex={0} aria-label="Job result JSON">
              {prettyJSON(d.result)}
            </pre>
          ) : (
            <p className="muted">No result recorded yet.</p>
          )}
        </section>
      </div>

      <section className="card" aria-labelledby="attempts-heading">
        <div className="card-head">
          <h2 id="attempts-heading">Attempts</h2>
          <span className="muted small">{d.attempts.length} recorded</span>
        </div>
        {d.attempts.length === 0 ? (
          <p className="muted">This job has not been picked up by a worker yet.</p>
        ) : (
          <div className="table-wrap">
            <table className="table">
              <caption className="sr-only">Attempt history</caption>
              <thead>
                <tr>
                  <th scope="col">#</th>
                  <th scope="col">Status</th>
                  <th scope="col">Worker</th>
                  <th scope="col">Started</th>
                  <th scope="col">Duration</th>
                  <th scope="col">Error</th>
                </tr>
              </thead>
              <tbody>
                {d.attempts.map((a) => (
                  <tr key={a.id}>
                    <td className="num">{a.attempt}</td>
                    <td>
                      <AttemptBadge status={a.status} />
                    </td>
                    <td className="mono">{a.worker_id || '—'}</td>
                    <td title={a.started_at}>{formatDateTime(a.started_at)}</td>
                    <td>{formatDuration(a.duration_ms)}</td>
                    <td className="error-cell">{a.error ?? '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  )
}

function BackLink() {
  return (
    <Link to="/jobs" className="back-link">
      ← Back to jobs
    </Link>
  )
}
