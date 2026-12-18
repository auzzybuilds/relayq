import { Link } from 'react-router-dom'
import { formatRelative, shortId } from '../format'
import type { Job } from '../types'
import { StateBadge } from './Badges'

export function JobsTable({ jobs }: { jobs: Job[] }) {
  return (
    <div className="table-wrap">
      <table className="table">
        <caption className="sr-only">Jobs, newest first</caption>
        <thead>
          <tr>
            <th scope="col">Job</th>
            <th scope="col">Queue</th>
            <th scope="col">Kind</th>
            <th scope="col">State</th>
            <th scope="col">Attempt</th>
            <th scope="col">Priority</th>
            <th scope="col">Created</th>
          </tr>
        </thead>
        <tbody>
          {jobs.map((job) => (
            <tr key={job.id}>
              <td className="mono">
                <Link to={`/jobs/${job.id}`} className="id-link" title={job.id}>
                  {shortId(job.id)}
                </Link>
                {job.workflow_id ? <span className="tag">workflow</span> : null}
              </td>
              <td>{job.queue}</td>
              <td className="mono">{job.kind}</td>
              <td>
                <StateBadge state={job.state} />
              </td>
              <td className="num">
                {job.attempt}/{job.max_attempts}
              </td>
              <td className="num">{job.priority}</td>
              <td title={job.created_at}>{formatRelative(job.created_at)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
