import { fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { EnqueuePage } from '../pages/EnqueuePage'
import { JobDetailPage } from '../pages/JobDetailPage'
import { JobsPage } from '../pages/JobsPage'
import { OverviewPage } from '../pages/OverviewPage'
import { QueuesPage } from '../pages/QueuesPage'
import { makeAttempt, makeDetail, makeJob, makeQueue, makeStats, makeWorker, JOB_ID } from './fixtures'

vi.mock('../api', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../api')>()
  return {
    ...actual,
    api: {
      getStats: vi.fn(),
      getQueues: vi.fn(),
      createQueue: vi.fn(),
      getJobs: vi.fn(),
      getJob: vi.fn(),
      enqueueJob: vi.fn(),
      cancelJob: vi.fn(),
      retryJob: vi.fn(),
      getWorkers: vi.fn(),
    },
  }
})

import { ApiError, api } from '../api'

const mockedApi = vi.mocked(api)

beforeEach(() => {
  vi.clearAllMocks()
  mockedApi.getQueues.mockResolvedValue([makeQueue()])
  mockedApi.getWorkers.mockResolvedValue([makeWorker()])
})

function renderWithRouter(ui: React.ReactElement, { route = '/' } = {}) {
  return render(<MemoryRouter initialEntries={[route]}>{ui}</MemoryRouter>)
}

describe('OverviewPage', () => {
  it('shows live totals, throughput, chart and workers', async () => {
    mockedApi.getStats.mockResolvedValue(makeStats())
    renderWithRouter(<OverviewPage />)

    await screen.findByRole('heading', { name: 'Overview' })
    await waitFor(() => expect(screen.getAllByText('Dead-letter').length).toBeGreaterThan(0))
    const deadLabel = screen.getAllByText('Dead-letter').find((el) => el.closest('.stat-card'))
    const deadCard = deadLabel?.closest('.stat-card') as HTMLElement
    expect(within(deadCard).getByText('4')).toBeInTheDocument()
    expect(screen.getByText('worker-abc123')).toBeInTheDocument()
    expect(screen.getByRole('img')).toHaveAccessibleName(/Throughput chart/)
    expect(screen.getByText('43 ms')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'emails' })).toHaveAttribute('href', '/jobs?queue=emails')
  })

  it('shows an error state with retry when stats fail', async () => {
    mockedApi.getStats.mockRejectedValue(new ApiError(0, 'network_error', 'Cannot reach the relayq API.'))
    renderWithRouter(<OverviewPage />)
    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('Cannot reach the relayq API.')
    expect(within(alert).getByRole('button', { name: 'Retry' })).toBeInTheDocument()
  })
})

describe('QueuesPage', () => {
  it('lists queues and creates a new one', async () => {
    const user = userEvent.setup()
    mockedApi.getQueues.mockResolvedValue([makeQueue({ name: 'emails', description: 'Outbound email' })])
    mockedApi.createQueue.mockResolvedValue(makeQueue({ name: 'billing', description: 'Billing events' }))
    renderWithRouter(<QueuesPage />)

    expect(await screen.findByText('Outbound email')).toBeInTheDocument()
    await user.type(screen.getByLabelText('Name'), 'billing')
    await user.type(screen.getByLabelText('Description'), 'Billing events')
    await user.click(screen.getByRole('button', { name: 'Create queue' }))

    await waitFor(() =>
      expect(mockedApi.createQueue).toHaveBeenCalledWith({
        name: 'billing',
        description: 'Billing events',
        default_max_attempts: 3,
      }),
    )
    expect(await screen.findByRole('status')).toHaveTextContent('Queue "billing" created.')
    expect(screen.getByLabelText('Name')).toHaveValue('')
  })

  it('validates the queue name before sending a request', async () => {
    const user = userEvent.setup()
    renderWithRouter(<QueuesPage />)
    await user.type(screen.getByLabelText('Name'), 'Bad Name!')
    await user.click(screen.getByRole('button', { name: 'Create queue' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Queue name must be lowercase')
    expect(mockedApi.createQueue).not.toHaveBeenCalled()
  })

  it('shows API errors such as a duplicate queue', async () => {
    const user = userEvent.setup()
    mockedApi.createQueue.mockRejectedValue(new ApiError(409, 'queue_exists', 'queue "emails" already exists'))
    renderWithRouter(<QueuesPage />)
    await user.type(screen.getByLabelText('Name'), 'emails')
    await user.click(screen.getByRole('button', { name: 'Create queue' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('queue "emails" already exists')
  })
})

describe('JobsPage', () => {
  it('applies filters from the URL and reloads when they change', async () => {
    const user = userEvent.setup()
    const job = makeJob({ id: JOB_ID, queue: 'emails', kind: 'send_email', state: 'dead' })
    mockedApi.getJobs.mockResolvedValue({ jobs: [job], total: 1, limit: 25, offset: 0 })
    renderWithRouter(<JobsPage />, { route: '/jobs?queue=emails&state=dead&q=foo' })

    expect(await screen.findByText('send_email')).toBeInTheDocument()
    expect(mockedApi.getJobs).toHaveBeenCalledWith({
      queue: 'emails',
      state: 'dead',
      q: 'foo',
      limit: 25,
      offset: 0,
    })
    expect(screen.getByTestId('jobs-range')).toHaveTextContent('1–1 of 1')
    expect(screen.getByRole('link', { name: '11111111' })).toHaveAttribute('href', `/jobs/${JOB_ID}`)

    await user.selectOptions(screen.getByLabelText('State'), 'completed')
    await waitFor(() =>
      expect(mockedApi.getJobs).toHaveBeenLastCalledWith({
        queue: 'emails',
        state: 'completed',
        q: 'foo',
        limit: 25,
        offset: 0,
      }),
    )
  })

  it('shows an empty state when no jobs match', async () => {
    mockedApi.getJobs.mockResolvedValue({ jobs: [], total: 0, limit: 25, offset: 0 })
    renderWithRouter(<JobsPage />, { route: '/jobs?state=dead' })
    expect(await screen.findByText('No jobs match these filters')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Clear filters' })).toBeInTheDocument()
  })

  it('shows an error banner and keeps the page usable when the API fails', async () => {
    mockedApi.getJobs.mockRejectedValue(new ApiError(0, 'network_error', 'Cannot reach the relayq API.'))
    renderWithRouter(<JobsPage />)
    expect(await screen.findByRole('alert')).toHaveTextContent('Cannot reach the relayq API.')
  })
})

describe('EnqueuePage', () => {
  it('submits a job, parses the payload and shows a link to the job', async () => {
    const user = userEvent.setup()
    mockedApi.enqueueJob.mockResolvedValue({ job: makeJob({ state: 'queued' }), deduplicated: false })
    renderWithRouter(<EnqueuePage />)

    await waitFor(() => expect(screen.getByLabelText('Queue')).toHaveValue('default'))
    fireEvent.change(screen.getByLabelText('Payload (JSON)'), { target: { value: '{"to": "a@example.com"}' } })
    await user.clear(screen.getByLabelText('Priority'))
    await user.type(screen.getByLabelText('Priority'), '7')
    await user.clear(screen.getByLabelText('Delay (ms)'))
    await user.type(screen.getByLabelText('Delay (ms)'), '250')
    await user.type(screen.getByLabelText('Max attempts'), '2')
    await user.click(screen.getByRole('button', { name: 'Enqueue job' }))

    await waitFor(() =>
      expect(mockedApi.enqueueJob).toHaveBeenCalledWith({
        queue: 'default',
        kind: 'echo',
        payload: { to: 'a@example.com' },
        priority: 7,
        delay_ms: 250,
        max_attempts: 2,
      }),
    )
    const status = await screen.findByRole('status')
    expect(status).toHaveTextContent('Job enqueued.')
    expect(within(status).getByRole('link', { name: 'View job 11111111' })).toHaveAttribute('href', `/jobs/${JOB_ID}`)
  })

  it('rejects invalid JSON payloads locally', async () => {
    const user = userEvent.setup()
    renderWithRouter(<EnqueuePage />)
    await waitFor(() => expect(screen.getByLabelText('Queue')).toHaveValue('default'))
    fireEvent.change(screen.getByLabelText('Payload (JSON)'), { target: { value: '{bad json' } })
    await user.click(screen.getByRole('button', { name: 'Enqueue job' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Payload must be valid JSON')
    expect(mockedApi.enqueueJob).not.toHaveBeenCalled()
  })

  it('shows the existing job link for a unique key conflict', async () => {
    const user = userEvent.setup()
    mockedApi.enqueueJob.mockRejectedValue(
      new ApiError(409, 'unique_conflict', 'an active job with this unique_key already exists', {
        existing_job_id: JOB_ID,
      }),
    )
    renderWithRouter(<EnqueuePage />)
    await waitFor(() => expect(screen.getByLabelText('Queue')).toHaveValue('default'))
    await user.type(screen.getByLabelText('Unique key (optional)'), 'daily-report')
    await user.click(screen.getByRole('button', { name: 'Enqueue job' }))
    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('an active job with this unique_key already exists')
    expect(within(alert).getByRole('link', { name: /Open existing job 11111111/ })).toHaveAttribute('href', `/jobs/${JOB_ID}`)
  })
})

describe('JobDetailPage', () => {
  function renderDetail() {
    return render(
      <MemoryRouter initialEntries={[`/jobs/${JOB_ID}`]}>
        <Routes>
          <Route path="/jobs/:id" element={<JobDetailPage />} />
        </Routes>
      </MemoryRouter>,
    )
  }

  it('shows attempts, error and lets the operator requeue a dead job', async () => {
    const user = userEvent.setup()
    const detail = makeDetail(
      {
        state: 'dead',
        attempt: 1,
        max_attempts: 1,
        last_error: 'simulated failure on attempt 1',
        started_at: new Date().toISOString(),
        finished_at: new Date().toISOString(),
      },
      [makeAttempt()],
    )
    mockedApi.getJob.mockResolvedValue(detail)
    mockedApi.retryJob.mockResolvedValue(makeJob({ state: 'queued', attempt: 1, max_attempts: 2 }))
    renderDetail()

    expect(await screen.findByRole('heading', { name: /Job 11111111/ })).toBeInTheDocument()
    expect(screen.getByText('Dead-letter')).toHaveClass('badge-dead')
    expect(screen.getAllByText('simulated failure on attempt 1').length).toBeGreaterThanOrEqual(1)
    expect(screen.getByText('1 recorded')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Cancel job' })).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Requeue from dead-letter' }))
    await waitFor(() => expect(mockedApi.retryJob).toHaveBeenCalledWith(JOB_ID))
    expect(await screen.findByRole('status')).toHaveTextContent('Job requeued.')
    expect(mockedApi.getJob).toHaveBeenCalledTimes(2)
  })

  it('requests cancellation for a running job', async () => {
    const user = userEvent.setup()
    mockedApi.getJob.mockResolvedValue(
      makeDetail(
        { state: 'running', attempt: 1, max_attempts: 3, started_at: new Date().toISOString(), leased_by: 'worker-abc123' },
        [makeAttempt({ status: 'running', error: undefined, duration_ms: undefined, finished_at: undefined })],
      ),
    )
    mockedApi.cancelJob.mockResolvedValue(makeJob({ state: 'running', cancel_requested: true }))
    renderDetail()

    const button = await screen.findByRole('button', { name: 'Cancel running job' })
    await user.click(button)
    await waitFor(() => expect(mockedApi.cancelJob).toHaveBeenCalledWith(JOB_ID))
    expect(await screen.findByRole('status')).toHaveTextContent('Cancellation requested.')
    expect(screen.queryByRole('button', { name: 'Requeue from dead-letter' })).not.toBeInTheDocument()
  })

  it('shows an error state for a missing job', async () => {
    mockedApi.getJob.mockRejectedValue(new ApiError(404, 'not_found', 'job "nope" not found'))
    renderDetail()
    expect(await screen.findByRole('alert')).toHaveTextContent('job "nope" not found')
    expect(screen.getByRole('link', { name: /Back to jobs/ })).toHaveAttribute('href', '/jobs')
  })
})
