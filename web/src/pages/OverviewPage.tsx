import { Link } from 'react-router-dom'
import { api } from '../api'
import { ActiveBadge } from '../components/Badges'
import { EmptyState, ErrorBanner, LoadingState, StatCard } from '../components/States'
import { ThroughputChart } from '../components/ThroughputChart'
import { formatDateTime, formatDuration, formatNumber, formatRelative } from '../format'
import { usePolling } from '../hooks/usePolling'

export function OverviewPage() {
  const stats = usePolling(api.getStats, 3000)
  const workers = usePolling(api.getWorkers, 5000)

  if (stats.loading && !stats.data) {
    return <LoadingState label="Loading cluster overview…" />
  }
  if (!stats.data) {
    return <ErrorBanner message={stats.error ?? 'Could not load stats.'} onRetry={stats.refresh} />
  }

  const s = stats.data
  const totals = s.totals
  const tp = s.throughput

  return (
    <div className="stack">
      <div className="page-head">
        <div>
          <h1>Overview</h1>
          <p className="subtitle">Live queue health, throughput and workers. Refreshes every few seconds.</p>
        </div>
        <div className="head-actions">
          {stats.updatedAt ? (
            <span className="muted small">Updated {formatRelative(new Date(stats.updatedAt).toISOString())}</span>
          ) : null}
          <button type="button" className="btn btn-small" onClick={stats.refresh}>
            Refresh
          </button>
        </div>
      </div>

      {stats.error ? <ErrorBanner message={`Showing the last known data. ${stats.error}`} onRetry={stats.refresh} /> : null}

      <section aria-labelledby="totals-heading">
        <h2 id="totals-heading" className="sr-only">
          Job totals
        </h2>
        <div className="stat-grid">
          <StatCard label="Queued" value={formatNumber(totals.queued ?? 0)} tone="accent" hint="Ready for a worker" />
          <StatCard label="Scheduled" value={formatNumber(totals.scheduled ?? 0)} hint="Delayed or retry backoff" />
          <StatCard label="Blocked" value={formatNumber(totals.blocked ?? 0)} hint="Waiting on dependencies" />
          <StatCard label="Running" value={formatNumber(totals.running ?? 0)} tone="warn" />
          <StatCard label="Completed" value={formatNumber(totals.completed ?? 0)} tone="ok" />
          <StatCard label="Failed" value={formatNumber(totals.failed ?? 0)} tone="warn" />
          <StatCard
            label="Dead-letter"
            value={formatNumber(totals.dead ?? 0)}
            tone={(totals.dead ?? 0) > 0 ? 'danger' : 'default'}
            hint="Attempts exhausted"
          />
          <StatCard label="Active workers" value={formatNumber(s.workers_active)} tone="accent" />
        </div>
      </section>

      <section className="card" aria-labelledby="throughput-heading">
        <div className="card-head">
          <div>
            <h2 id="throughput-heading">Throughput</h2>
            <p className="muted small">Finished jobs in 5-second buckets over the last 5 minutes.</p>
          </div>
        </div>
        <div className="mini-stats">
          <div>
            <span className="mini-label">Enqueued / min</span>
            <span className="mini-value">{formatNumber(tp.enqueued_last_minute)}</span>
          </div>
          <div>
            <span className="mini-label">Completed / min</span>
            <span className="mini-value">{formatNumber(tp.completed_last_minute)}</span>
          </div>
          <div>
            <span className="mini-label">Dead-letter / min</span>
            <span className="mini-value">{formatNumber(tp.dead_last_minute)}</span>
          </div>
          <div>
            <span className="mini-label">Avg run time (5m)</span>
            <span className="mini-value">{formatDuration(tp.avg_run_ms)}</span>
          </div>
        </div>
        <ThroughputChart points={s.timeline ?? []} />
      </section>

      <div className="two-col">
        <section className="card" aria-labelledby="workers-heading">
          <div className="card-head">
            <h2 id="workers-heading">Workers</h2>
            <span className="muted small">{s.workers_active} active</span>
          </div>
          {workers.error ? <ErrorBanner message={workers.error} onRetry={workers.refresh} /> : null}
          {workers.loading && !workers.data ? (
            <LoadingState label="Loading workers…" />
          ) : workers.data && workers.data.length === 0 ? (
            <EmptyState
              title="No workers registered"
              message="Start a worker with `relayq-worker` (or the worker service in docker compose) to process jobs."
            />
          ) : (
            <div className="table-wrap">
              <table className="table">
                <caption className="sr-only">Registered workers</caption>
                <thead>
                  <tr>
                    <th scope="col">Worker</th>
                    <th scope="col">Host</th>
                    <th scope="col">Slots</th>
                    <th scope="col">Last heartbeat</th>
                    <th scope="col">Status</th>
                  </tr>
                </thead>
                <tbody>
                  {(workers.data ?? []).map((w) => (
                    <tr key={w.id}>
                      <td className="mono" title={w.id}>
                        {w.id}
                      </td>
                      <td>{w.hostname || '—'}</td>
                      <td className="num">{w.concurrency}</td>
                      <td title={formatDateTime(w.last_heartbeat_at)}>{formatRelative(w.last_heartbeat_at)}</td>
                      <td>
                        <ActiveBadge active={w.active} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>

        <section className="card" aria-labelledby="queues-summary-heading">
          <div className="card-head">
            <h2 id="queues-summary-heading">Queues</h2>
            <Link to="/queues" className="link-small">
              Manage queues
            </Link>
          </div>
          {s.queues.length === 0 ? (
            <EmptyState title="No queues" message="Create a queue to start enqueuing jobs." />
          ) : (
            <ul className="queue-summary">
              {s.queues.map((q) => (
                <li key={q.name}>
                  <div>
                    <Link to={`/jobs?queue=${encodeURIComponent(q.name)}`} className="queue-name">
                      {q.name}
                    </Link>
                    <div className="muted small">
                      {q.counts.queued ?? 0} queued · {q.counts.scheduled ?? 0} scheduled · {q.counts.running ?? 0}{' '}
                      running
                    </div>
                  </div>
                  <div className="queue-counts">
                    {(q.counts.completed ?? 0) > 0 ? (
                      <span className="badge badge-completed">{q.counts.completed} done</span>
                    ) : null}
                    {(q.counts.dead ?? 0) > 0 ? (
                      <span className="badge badge-dead">{q.counts.dead} dead</span>
                    ) : null}
                  </div>
                </li>
              ))}
            </ul>
          )}
        </section>
      </div>
    </div>
  )
}
