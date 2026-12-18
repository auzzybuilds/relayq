export type JobState =
  | 'blocked'
  | 'scheduled'
  | 'queued'
  | 'running'
  | 'completed'
  | 'failed'
  | 'dead'
  | 'cancelled'

export const JOB_STATES: JobState[] = [
  'queued',
  'scheduled',
  'running',
  'completed',
  'failed',
  'dead',
  'cancelled',
  'blocked',
]

export interface Job {
  id: string
  queue: string
  kind: string
  payload: unknown
  state: JobState
  priority: number
  run_at: string
  attempt: number
  max_attempts: number
  timeout_ms: number
  idempotency_key?: string
  unique_key?: string
  last_error?: string
  result?: unknown
  created_at: string
  updated_at: string
  started_at?: string
  finished_at?: string
  leased_by?: string
  lease_expires_at?: string
  cancel_requested: boolean
  workflow_id?: string
  workflow_step?: string
}

export interface Attempt {
  id: number
  job_id: string
  attempt: number
  worker_id: string
  status: 'running' | 'succeeded' | 'failed' | 'cancelled' | 'lost'
  error?: string
  started_at: string
  finished_at?: string
  duration_ms?: number
}

export interface JobDetail extends Job {
  attempts: Attempt[]
}

export interface Queue {
  name: string
  description: string
  default_max_attempts: number
  created_at: string
  counts: Record<string, number>
}

export interface Worker {
  id: string
  hostname: string
  started_at: string
  last_heartbeat_at: string
  stopped_at?: string
  concurrency: number
  active: boolean
}

export interface ThroughputPoint {
  time: string
  completed: number
  dead: number
  failed: number
}

export interface Stats {
  totals: Record<string, number>
  queues: { name: string; counts: Record<string, number> }[]
  throughput: {
    enqueued_last_minute: number
    completed_last_minute: number
    dead_last_minute: number
    failed_last_minute: number
    completed_last_5_minutes: number
    avg_run_ms?: number
  }
  timeline: ThroughputPoint[]
  workers_active: number
  generated_at: string
}

export interface JobsResponse {
  jobs: Job[]
  total: number
  limit: number
  offset: number
}

export interface EnqueueRequest {
  queue?: string
  kind?: string
  payload?: unknown
  priority?: number
  delay_ms?: number
  max_attempts?: number
  timeout_ms?: number
  idempotency_key?: string
  unique_key?: string
}

export interface EnqueueResponse {
  job: Job
  deduplicated: boolean
}
