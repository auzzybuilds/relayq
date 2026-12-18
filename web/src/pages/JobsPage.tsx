import { useEffect, useState, type FormEvent } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { api } from '../api'
import { JobsTable } from '../components/JobsTable'
import { EmptyState, ErrorBanner, LoadingState } from '../components/States'
import { usePolling } from '../hooks/usePolling'
import { JOB_STATES } from '../types'

const PAGE_SIZE = 25

export function JobsPage() {
  const [searchParams, setSearchParams] = useSearchParams()
  const queue = searchParams.get('queue') ?? ''
  const state = searchParams.get('state') ?? ''
  const q = searchParams.get('q') ?? ''
  const offset = Math.max(0, Number(searchParams.get('offset') ?? '0') || 0)
  const [searchInput, setSearchInput] = useState(q)

  useEffect(() => {
    setSearchInput(q)
  }, [q])

  const queues = usePolling(api.getQueues, 15000)
  const queryKey = `${queue}|${state}|${q}|${offset}`
  const jobs = usePolling(
    () =>
      api.getJobs({
        queue: queue || undefined,
        state: state || undefined,
        q: q || undefined,
        limit: PAGE_SIZE,
        offset,
      }),
    3000,
    queryKey,
  )

  const update = (patch: Record<string, string>) => {
    const next = new URLSearchParams(searchParams)
    for (const [k, v] of Object.entries(patch)) {
      if (v) next.set(k, v)
      else next.delete(k)
    }
    if (!('offset' in patch)) next.delete('offset')
    setSearchParams(next)
  }

  const submitSearch = (e: FormEvent) => {
    e.preventDefault()
    update({ q: searchInput.trim() })
  }

  const clear = () => {
    setSearchInput('')
    setSearchParams(new URLSearchParams())
  }

  const hasFilters = Boolean(queue || state || q)
  const total = jobs.data?.total ?? 0
  const rows = jobs.data?.jobs ?? []
  const from = total === 0 ? 0 : offset + 1
  const to = offset + rows.length

  return (
    <div className="stack">
      <div className="page-head">
        <div>
          <h1>Jobs</h1>
          <p className="subtitle">Filter by queue or state, search by id, kind, payload or key, then open a job for details.</p>
        </div>
        <div className="head-actions">
          <Link to="/enqueue" className="btn btn-primary btn-small">
            Enqueue job
          </Link>
          <button type="button" className="btn btn-small" onClick={jobs.refresh}>
            Refresh
          </button>
        </div>
      </div>

      <section className="card" aria-labelledby="filters-heading">
        <h2 id="filters-heading" className="sr-only">
          Filters
        </h2>
        <form className="filters" onSubmit={submitSearch}>
          <div className="field">
            <label htmlFor="filter-queue">Queue</label>
            <select id="filter-queue" value={queue} onChange={(e) => update({ queue: e.target.value })}>
              <option value="">All queues</option>
              {(queues.data ?? []).map((qu) => (
                <option key={qu.name} value={qu.name}>
                  {qu.name}
                </option>
              ))}
            </select>
          </div>
          <div className="field">
            <label htmlFor="filter-state">State</label>
            <select id="filter-state" value={state} onChange={(e) => update({ state: e.target.value })}>
              <option value="">All states</option>
              {JOB_STATES.map((s) => (
                <option key={s} value={s}>
                  {s}
                </option>
              ))}
            </select>
          </div>
          <div className="field field-grow">
            <label htmlFor="filter-search">Search</label>
            <input
              id="filter-search"
              type="search"
              value={searchInput}
              onChange={(e) => setSearchInput(e.target.value)}
              placeholder="job id, kind, payload, idempotency or unique key"
            />
          </div>
          <div className="filter-actions">
            <button type="submit" className="btn">
              Search
            </button>
            <button type="button" className="btn btn-ghost" onClick={clear} disabled={!hasFilters && !searchInput}>
              Clear
            </button>
          </div>
        </form>
      </section>

      <section className="card" aria-labelledby="jobs-heading">
        <div className="card-head">
          <h2 id="jobs-heading">Results</h2>
          {jobs.data ? (
            <span className="muted small" data-testid="jobs-range">
              {from}–{to} of {total}
            </span>
          ) : null}
        </div>

        {jobs.error ? <ErrorBanner message={jobs.error} onRetry={jobs.refresh} /> : null}
        {jobs.loading && !jobs.data ? (
          <LoadingState label="Loading jobs…" />
        ) : rows.length === 0 ? (
          <EmptyState
            title={hasFilters ? 'No jobs match these filters' : 'No jobs yet'}
            message={
              hasFilters
                ? 'Try a different queue, state or search term, or clear the filters.'
                : 'Enqueue your first job and it will show up here.'
            }
            action={
              hasFilters ? (
                <button type="button" className="btn" onClick={clear}>
                  Clear filters
                </button>
              ) : (
                <Link to="/enqueue" className="btn btn-primary">
                  Enqueue job
                </Link>
              )
            }
          />
        ) : (
          <>
            <JobsTable jobs={rows} />
            <div className="pagination">
              <button
                type="button"
                className="btn btn-small"
                disabled={offset === 0}
                onClick={() => update({ offset: String(Math.max(0, offset - PAGE_SIZE)) })}
              >
                Previous
              </button>
              <span className="muted small">
                Page {Math.floor(offset / PAGE_SIZE) + 1} of {Math.max(1, Math.ceil(total / PAGE_SIZE))}
              </span>
              <button
                type="button"
                className="btn btn-small"
                disabled={offset + PAGE_SIZE >= total}
                onClick={() => update({ offset: String(offset + PAGE_SIZE) })}
              >
                Next
              </button>
            </div>
          </>
        )}
      </section>
    </div>
  )
}
