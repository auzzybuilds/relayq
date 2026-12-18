import type { Attempt, JobState } from '../types'

const STATE_LABELS: Record<JobState, string> = {
  blocked: 'Blocked',
  scheduled: 'Scheduled',
  queued: 'Queued',
  running: 'Running',
  completed: 'Completed',
  failed: 'Failed',
  dead: 'Dead-letter',
  cancelled: 'Cancelled',
}

export function StateBadge({ state }: { state: JobState }) {
  return (
    <span className={`badge badge-${state}`} data-testid={`state-${state}`}>
      {STATE_LABELS[state] ?? state}
    </span>
  )
}

const ATTEMPT_LABELS: Record<Attempt['status'], string> = {
  running: 'Running',
  succeeded: 'Succeeded',
  failed: 'Failed',
  cancelled: 'Cancelled',
  lost: 'Lease lost',
}

export function AttemptBadge({ status }: { status: Attempt['status'] }) {
  return <span className={`badge badge-attempt-${status}`}>{ATTEMPT_LABELS[status] ?? status}</span>
}

export function ActiveBadge({ active }: { active: boolean }) {
  return <span className={`badge ${active ? 'badge-completed' : 'badge-cancelled'}`}>{active ? 'Active' : 'Inactive'}</span>
}
