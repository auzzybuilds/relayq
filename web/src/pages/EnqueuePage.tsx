import { useEffect, useState, type FormEvent } from 'react'
import { Link } from 'react-router-dom'
import { ApiError, api } from '../api'
import { ErrorBanner, LoadingState } from '../components/States'
import { shortId } from '../format'
import { usePolling } from '../hooks/usePolling'
import type { EnqueueResponse } from '../types'

const KINDS = ['echo', 'sleep', 'flaky', 'fail']

export function EnqueuePage() {
  const queues = usePolling(api.getQueues, 15000)
  const [queue, setQueue] = useState('')
  const [kind, setKind] = useState('echo')
  const [payload, setPayload] = useState('{\n  "hello": "world"\n}')
  const [priority, setPriority] = useState('0')
  const [delayMS, setDelayMS] = useState('0')
  const [maxAttempts, setMaxAttempts] = useState('')
  const [timeoutMS, setTimeoutMS] = useState('')
  const [idempotencyKey, setIdempotencyKey] = useState('')
  const [uniqueKey, setUniqueKey] = useState('')
  const [fieldError, setFieldError] = useState<string>()
  const [submitError, setSubmitError] = useState<string>()
  const [conflictId, setConflictId] = useState<string>()
  const [submitting, setSubmitting] = useState(false)
  const [result, setResult] = useState<EnqueueResponse>()

  useEffect(() => {
    if (queue || !queues.data || queues.data.length === 0) return
    const names = queues.data.map((q) => q.name)
    setQueue(names.includes('default') ? 'default' : names[0])
  }, [queues.data, queue])

  const submit = async (e: FormEvent) => {
    e.preventDefault()
    setFieldError(undefined)
    setSubmitError(undefined)
    setConflictId(undefined)
    setResult(undefined)

    if (!queue) {
      setFieldError('Choose a queue first.')
      return
    }
    if (!/^[a-zA-Z0-9._-]{1,64}$/.test(kind.trim())) {
      setFieldError('Kind must be 1–64 characters: letters, digits, dot, dash or underscore.')
      return
    }
    let parsedPayload: unknown
    try {
      parsedPayload = payload.trim() === '' ? {} : JSON.parse(payload)
    } catch {
      setFieldError('Payload must be valid JSON, for example {"hello": "world"}.')
      return
    }
    const priorityNum = Number(priority || '0')
    if (!Number.isInteger(priorityNum) || priorityNum < -1000 || priorityNum > 1000) {
      setFieldError('Priority must be a whole number between -1000 and 1000.')
      return
    }
    const delayNum = Number(delayMS || '0')
    if (!Number.isInteger(delayNum) || delayNum < 0) {
      setFieldError('Delay must be a whole number of milliseconds, zero or more.')
      return
    }
    let maxAttemptsNum: number | undefined
    if (maxAttempts.trim() !== '') {
      maxAttemptsNum = Number(maxAttempts)
      if (!Number.isInteger(maxAttemptsNum) || maxAttemptsNum < 1 || maxAttemptsNum > 100) {
        setFieldError('Max attempts must be a whole number between 1 and 100.')
        return
      }
    }
    let timeoutNum: number | undefined
    if (timeoutMS.trim() !== '') {
      timeoutNum = Number(timeoutMS)
      if (!Number.isInteger(timeoutNum) || timeoutNum < 100 || timeoutNum > 3600000) {
        setFieldError('Timeout must be a whole number between 100 and 3600000 milliseconds.')
        return
      }
    }

    setSubmitting(true)
    try {
      const res = await api.enqueueJob({
        queue,
        kind: kind.trim(),
        payload: parsedPayload,
        priority: priorityNum,
        delay_ms: delayNum,
        ...(maxAttemptsNum !== undefined ? { max_attempts: maxAttemptsNum } : {}),
        ...(timeoutNum !== undefined ? { timeout_ms: timeoutNum } : {}),
        ...(idempotencyKey.trim() ? { idempotency_key: idempotencyKey.trim() } : {}),
        ...(uniqueKey.trim() ? { unique_key: uniqueKey.trim() } : {}),
      })
      setResult(res)
      if (!res.deduplicated) {
        setIdempotencyKey('')
        setUniqueKey('')
      }
    } catch (err) {
      if (err instanceof ApiError) {
        setSubmitError(err.message)
        const existing = err.details?.existing_job_id
        if (err.code === 'unique_conflict' && typeof existing === 'string') {
          setConflictId(existing)
        }
      } else {
        setSubmitError('Could not enqueue the job.')
      }
    } finally {
      setSubmitting(false)
    }
  }

  const reset = () => {
    setKind('echo')
    setPayload('{\n  "hello": "world"\n}')
    setPriority('0')
    setDelayMS('0')
    setMaxAttempts('')
    setTimeoutMS('')
    setIdempotencyKey('')
    setUniqueKey('')
    setFieldError(undefined)
    setSubmitError(undefined)
    setConflictId(undefined)
    setResult(undefined)
  }

  return (
    <div className="stack">
      <div className="page-head">
        <div>
          <h1>Enqueue job</h1>
          <p className="subtitle">
            Create a job over the REST API. Check the <Link to="/queues">Queues</Link> page to add a queue first.
          </p>
        </div>
      </div>

      <section className="card" aria-labelledby="enqueue-heading">
        <div className="card-head">
          <h2 id="enqueue-heading">New job</h2>
        </div>
        {queues.loading && !queues.data ? (
          <LoadingState label="Loading queues…" />
        ) : queues.error && !queues.data ? (
          <ErrorBanner message={queues.error} onRetry={queues.refresh} />
        ) : (
          <form className="form-grid" onSubmit={submit} noValidate>
            <div className="field">
              <label htmlFor="job-queue">Queue</label>
              <select id="job-queue" value={queue} onChange={(e) => setQueue(e.target.value)} required>
                {(queues.data ?? []).map((q) => (
                  <option key={q.name} value={q.name}>
                    {q.name}
                  </option>
                ))}
              </select>
            </div>
            <div className="field">
              <label htmlFor="job-kind">Kind</label>
              <input
                id="job-kind"
                list="job-kinds"
                value={kind}
                onChange={(e) => setKind(e.target.value)}
                autoComplete="off"
                aria-describedby="job-kind-hint"
                required
              />
              <datalist id="job-kinds">
                {KINDS.map((k) => (
                  <option key={k} value={k} />
                ))}
              </datalist>
              <p id="job-kind-hint" className="hint">
                Built-in handlers: echo, sleep, flaky, fail.
              </p>
            </div>
            <div className="field field-narrow">
              <label htmlFor="job-priority">Priority</label>
              <input
                id="job-priority"
                type="number"
                min={-1000}
                max={1000}
                value={priority}
                onChange={(e) => setPriority(e.target.value)}
                aria-describedby="job-priority-hint"
              />
              <p id="job-priority-hint" className="hint">
                Higher runs first. -1000 to 1000.
              </p>
            </div>
            <div className="field field-narrow">
              <label htmlFor="job-delay">Delay (ms)</label>
              <input
                id="job-delay"
                type="number"
                min={0}
                value={delayMS}
                onChange={(e) => setDelayMS(e.target.value)}
                aria-describedby="job-delay-hint"
              />
              <p id="job-delay-hint" className="hint">
                Scheduled for now + delay.
              </p>
            </div>
            <div className="field field-narrow">
              <label htmlFor="job-max-attempts">Max attempts</label>
              <input
                id="job-max-attempts"
                type="number"
                min={1}
                max={100}
                placeholder="queue default"
                value={maxAttempts}
                onChange={(e) => setMaxAttempts(e.target.value)}
              />
            </div>
            <div className="field field-narrow">
              <label htmlFor="job-timeout">Timeout (ms)</label>
              <input
                id="job-timeout"
                type="number"
                min={100}
                max={3600000}
                placeholder="30000"
                value={timeoutMS}
                onChange={(e) => setTimeoutMS(e.target.value)}
              />
            </div>
            <div className="field field-wide">
              <label htmlFor="job-payload">Payload (JSON)</label>
              <textarea
                id="job-payload"
                className="mono textarea"
                rows={7}
                spellCheck={false}
                value={payload}
                onChange={(e) => setPayload(e.target.value)}
                aria-describedby="job-payload-hint"
                aria-invalid={Boolean(fieldError?.startsWith('Payload'))}
              />
              <p id="job-payload-hint" className="hint">
                Must be valid JSON. For sleep use {'{"ms": 500}'}; for flaky use {'{"fail_until_attempt": 1}'}.
              </p>
            </div>
            <div className="field">
              <label htmlFor="job-idempotency">Idempotency key (optional)</label>
              <input
                id="job-idempotency"
                value={idempotencyKey}
                onChange={(e) => setIdempotencyKey(e.target.value)}
                autoComplete="off"
                placeholder="order-1234"
                aria-describedby="job-idempotency-hint"
              />
              <p id="job-idempotency-hint" className="hint">
                Repeating this key returns the original job instead of creating a new one.
              </p>
            </div>
            <div className="field">
              <label htmlFor="job-unique">Unique key (optional)</label>
              <input
                id="job-unique"
                value={uniqueKey}
                onChange={(e) => setUniqueKey(e.target.value)}
                autoComplete="off"
                placeholder="daily-report:2026-12-18"
                aria-describedby="job-unique-hint"
              />
              <p id="job-unique-hint" className="hint">
                Only one active job may hold this key at a time.
              </p>
            </div>
            <div className="form-actions field-wide">
              <button type="submit" className="btn btn-primary" disabled={submitting}>
                {submitting ? 'Enqueuing…' : 'Enqueue job'}
              </button>
              <button type="button" className="btn btn-ghost" onClick={reset} disabled={submitting}>
                Reset
              </button>
            </div>
          </form>
        )}

        {fieldError ? (
          <div className="banner banner-error" role="alert">
            {fieldError}
          </div>
        ) : null}
        {submitError ? (
          <div className="banner banner-error" role="alert">
            {submitError}
            {conflictId ? (
              <>
                {' '}
                <Link to={`/jobs/${conflictId}`} className="id-link">
                  Open existing job {shortId(conflictId)}
                </Link>
              </>
            ) : null}
          </div>
        ) : null}
        {result ? (
          <div className="banner banner-info" role="status">
            {result.deduplicated
              ? 'Idempotency key matched an existing job. No new job was created. '
              : 'Job enqueued. '}
            <Link to={`/jobs/${result.job.id}`} className="id-link">
              View job {shortId(result.job.id)}
            </Link>{' '}
            · state: {result.job.state}
          </div>
        ) : null}
      </section>
    </div>
  )
}
