import type {
  EnqueueRequest,
  EnqueueResponse,
  Job,
  JobDetail,
  JobsResponse,
  Queue,
  Stats,
  Worker,
} from './types'

/** API base URL. Empty string means same origin (the nginx or Vite proxy). */
export const API_BASE = (import.meta.env.VITE_API_BASE_URL ?? '').replace(/\/+$/, '')

export class ApiError extends Error {
  status: number
  code: string
  details?: Record<string, unknown>

  constructor(status: number, code: string, message: string, details?: Record<string, unknown>) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.code = code
    this.details = details
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  let response: Response
  try {
    response = await fetch(`${API_BASE}${path}`, {
      ...init,
      headers: {
        Accept: 'application/json',
        ...(init?.body ? { 'Content-Type': 'application/json' } : {}),
        ...(init?.headers ?? {}),
      },
    })
  } catch {
    throw new ApiError(0, 'network_error', 'Cannot reach the relayq API. Check that the API is running.')
  }

  let body: unknown = null
  const text = await response.text()
  if (text) {
    try {
      body = JSON.parse(text)
    } catch {
      body = null
    }
  }
  if (!response.ok) {
    const err = (body as { error?: { code?: string; message?: string; details?: Record<string, unknown> } } | null)
      ?.error
    throw new ApiError(
      response.status,
      err?.code ?? 'http_error',
      err?.message ?? `Request failed with status ${response.status}`,
      err?.details,
    )
  }
  return body as T
}

function qs(params: Record<string, string | number | undefined>): string {
  const search = new URLSearchParams()
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== '') search.set(k, String(v))
  }
  const s = search.toString()
  return s ? `?${s}` : ''
}

export interface JobsQuery {
  queue?: string
  state?: string
  q?: string
  limit?: number
  offset?: number
}

export const api = {
  getStats: () => request<Stats>('/api/v1/stats'),
  getQueues: () => request<{ queues: Queue[] }>('/api/v1/queues').then((r) => r.queues),
  createQueue: (input: { name: string; description?: string; default_max_attempts?: number }) =>
    request<{ queue: Queue }>('/api/v1/queues', {
      method: 'POST',
      body: JSON.stringify(input),
    }).then((r) => r.queue),
  getJobs: (query: JobsQuery) => request<JobsResponse>(`/api/v1/jobs${qs({ ...query })}`),
  getJob: (id: string) => request<{ job: JobDetail }>(`/api/v1/jobs/${encodeURIComponent(id)}`).then((r) => r.job),
  enqueueJob: (input: EnqueueRequest) =>
    request<EnqueueResponse>('/api/v1/jobs', {
      method: 'POST',
      body: JSON.stringify(input),
    }),
  cancelJob: (id: string) =>
    request<{ job: Job }>(`/api/v1/jobs/${encodeURIComponent(id)}/cancel`, { method: 'POST' }).then((r) => r.job),
  retryJob: (id: string) =>
    request<{ job: Job }>(`/api/v1/jobs/${encodeURIComponent(id)}/retry`, { method: 'POST' }).then((r) => r.job),
  getWorkers: () => request<{ workers: Worker[] }>('/api/v1/workers').then((r) => r.workers),
}
