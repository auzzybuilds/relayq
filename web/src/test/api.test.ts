import { afterEach, describe, expect, it, vi } from 'vitest'
import { ApiError, api } from '../api'
import { makeJob, makeQueue, makeStats, makeWorker } from './fixtures'

function mockResponse(body: unknown, status = 200) {
  return {
    ok: status >= 200 && status < 300,
    status,
    text: async () => (body === undefined ? '' : JSON.stringify(body)),
  } as Response
}

describe('api client', () => {
  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('parses successful stats responses', async () => {
    const stats = makeStats()
    const fetchMock = vi.fn().mockResolvedValue(mockResponse(stats))
    vi.stubGlobal('fetch', fetchMock)

    const result = await api.getStats()
    expect(result).toEqual(stats)
    expect(fetchMock).toHaveBeenCalledWith('/api/v1/stats', expect.objectContaining({ headers: expect.any(Object) }))
  })

  it('builds job list query strings and skips empty filters', async () => {
    const fetchMock = vi.fn().mockResolvedValue(mockResponse({ jobs: [], total: 0, limit: 25, offset: 0 }))
    vi.stubGlobal('fetch', fetchMock)

    await api.getJobs({ queue: 'emails', state: 'dead', q: 'hello world', limit: 25, offset: 50, extra: '' } as never)
    const url = fetchMock.mock.calls[0][0] as string
    expect(url).toContain('/api/v1/jobs?')
    expect(url).toContain('queue=emails')
    expect(url).toContain('state=dead')
    expect(url).toContain('q=hello+world')
    expect(url).toContain('limit=25')
    expect(url).toContain('offset=50')
    expect(url).not.toContain('undefined')
  })

  it('sends POST bodies for enqueue, cancel and retry', async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(mockResponse({ job: makeJob(), deduplicated: false }, 201))
      .mockResolvedValueOnce(mockResponse({ job: makeJob({ state: 'cancelled' }) }))
      .mockResolvedValueOnce(mockResponse({ job: makeJob({ state: 'queued' }) }))
    vi.stubGlobal('fetch', fetchMock)

    const enq = await api.enqueueJob({ queue: 'default', kind: 'echo', payload: { a: 1 }, priority: 5 })
    expect(enq.job.id).toBeTruthy()
    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe('/api/v1/jobs')
    expect(init.method).toBe('POST')
    expect(JSON.parse(init.body)).toEqual({ queue: 'default', kind: 'echo', payload: { a: 1 }, priority: 5 })
    expect(init.headers['Content-Type']).toBe('application/json')

    await api.cancelJob('job-1')
    expect(fetchMock.mock.calls[1][0]).toBe('/api/v1/jobs/job-1/cancel')
    expect(fetchMock.mock.calls[1][1].method).toBe('POST')

    await api.retryJob('job-1')
    expect(fetchMock.mock.calls[2][0]).toBe('/api/v1/jobs/job-1/retry')
    expect(fetchMock.mock.calls[2][1].method).toBe('POST')
  })

  it('unwraps queues, job detail and workers', async () => {
    const queue = makeQueue()
    const worker = makeWorker()
    const detail = { ...makeJob(), attempts: [] }
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(mockResponse({ queues: [queue] }))
      .mockResolvedValueOnce(mockResponse({ job: detail }))
      .mockResolvedValueOnce(mockResponse({ workers: [worker] }))
      .mockResolvedValueOnce(mockResponse({ queue }, 201))
    vi.stubGlobal('fetch', fetchMock)

    expect(await api.getQueues()).toEqual([queue])
    expect(await api.getJob('abc')).toEqual(detail)
    expect(await api.getWorkers()).toEqual([worker])
    const created = await api.createQueue({ name: 'emails', description: 'd', default_max_attempts: 4 })
    expect(created.name).toBe('default')
    const [, init] = fetchMock.mock.calls[3]
    expect(JSON.parse(init.body)).toEqual({ name: 'emails', description: 'd', default_max_attempts: 4 })
  })

  it('throws a structured ApiError for error responses', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue(
        mockResponse({ error: { code: 'unique_conflict', message: 'already exists', details: { existing_job_id: 'abc' } } }, 409),
      ),
    )
    const err = await api.enqueueJob({ unique_key: 'x' }).catch((e) => e)
    expect(err).toBeInstanceOf(ApiError)
    expect(err.status).toBe(409)
    expect(err.code).toBe('unique_conflict')
    expect(err.message).toBe('already exists')
    expect(err.details).toEqual({ existing_job_id: 'abc' })
  })

  it('throws a network ApiError when fetch rejects', async () => {
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new TypeError('Failed to fetch')))
    const err = await api.getStats().catch((e) => e)
    expect(err).toBeInstanceOf(ApiError)
    expect(err.code).toBe('network_error')
    expect(err.message).toMatch(/Cannot reach the relayq API/)
  })

  it('falls back to a generic message for non-JSON errors', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: false, status: 502, text: async () => 'Bad Gateway' } as Response))
    const err = await api.getStats().catch((e) => e)
    expect(err).toBeInstanceOf(ApiError)
    expect(err.status).toBe(502)
    expect(err.code).toBe('http_error')
    expect(err.message).toContain('502')
  })
})
