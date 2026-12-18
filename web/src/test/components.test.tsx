import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'
import { describe, expect, it, vi } from 'vitest'
import { ActiveBadge, AttemptBadge, StateBadge } from '../components/Badges'
import { JobsTable } from '../components/JobsTable'
import { EmptyState, ErrorBanner, LoadingState, StatCard } from '../components/States'
import { ThroughputChart } from '../components/ThroughputChart'
import { makeJob, makeStats } from './fixtures'

describe('badges', () => {
  it('renders readable labels for job, attempt and worker states', () => {
    render(
      <>
        <StateBadge state="dead" />
        <StateBadge state="queued" />
        <AttemptBadge status="lost" />
        <AttemptBadge status="succeeded" />
        <ActiveBadge active={true} />
        <ActiveBadge active={false} />
      </>,
    )
    expect(screen.getByText('Dead-letter')).toHaveClass('badge-dead')
    expect(screen.getByText('Queued')).toHaveClass('badge-queued')
    expect(screen.getByText('Lease lost')).toBeInTheDocument()
    expect(screen.getByText('Succeeded')).toBeInTheDocument()
    expect(screen.getByText('Active')).toBeInTheDocument()
    expect(screen.getByText('Inactive')).toBeInTheDocument()
  })
})

describe('stat cards and state components', () => {
  it('shows a stat card with label, value and hint', () => {
    render(<StatCard label="Dead-letter" value={4} hint="Attempts exhausted" tone="danger" />)
    expect(screen.getByText('Dead-letter')).toBeInTheDocument()
    expect(screen.getByText('4')).toBeInTheDocument()
    expect(screen.getByText('Attempts exhausted')).toBeInTheDocument()
  })

  it('renders loading, empty and error states', async () => {
    const onRetry = vi.fn()
    render(
      <>
        <LoadingState label="Loading jobs…" />
        <EmptyState title="Nothing here" message="No jobs yet." />
        <ErrorBanner message="API offline" onRetry={onRetry} />
      </>,
    )
    expect(screen.getByRole('status')).toHaveTextContent('Loading jobs…')
    expect(screen.getByRole('heading', { name: 'Nothing here' })).toBeInTheDocument()
    expect(screen.getByRole('alert')).toHaveTextContent('API offline')
    await userEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(onRetry).toHaveBeenCalledTimes(1)
  })
})

describe('ThroughputChart', () => {
  it('shows an empty state when there are no buckets', () => {
    render(<ThroughputChart points={[]} />)
    expect(screen.getByText('No finished jobs yet')).toBeInTheDocument()
  })

  it('renders an accessible stacked chart from timeline points', () => {
    const stats = makeStats()
    render(<ThroughputChart points={stats.timeline} />)
    const img = screen.getByRole('img')
    expect(img).toHaveAccessibleName(/Throughput chart: 25 completed, 1 failed and 1 dead-letter/)
    expect(img.querySelectorAll('rect')).toHaveLength(4)
  })
})

describe('JobsTable', () => {
  it('links each job row to its detail page', () => {
    const job = makeJob({ queue: 'emails', kind: 'send_email', state: 'dead', attempt: 2, max_attempts: 3 })
    render(
      <MemoryRouter>
        <JobsTable jobs={[job]} />
      </MemoryRouter>,
    )
    const row = screen.getByRole('row', { name: /send_email/ })
    const link = within(row).getByRole('link')
    expect(link).toHaveAttribute('href', `/jobs/${job.id}`)
    expect(within(row).getByText('Dead-letter')).toBeInTheDocument()
    expect(within(row).getByText('2/3')).toBeInTheDocument()
  })
})
