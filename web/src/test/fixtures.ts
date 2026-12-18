import type { Attempt, Job, JobDetail, Queue, Stats, Worker } from '../types'

export const JOB_ID = '11111111-2222-3333-4444-555555555555'

export function makeJob(overrides: Partial<Job> = {}): Job {
  const now = new Date().toISOString()
  return {
    id: JOB_ID,
    queue: 'default',
    kind: 'echo',
    payload: { hello: 'world' },
    state: 'queued',
    priority: 0,
    run_at: now,
    attempt: 0,
    max_attempts: 3,
    timeout_ms: 30000,
    created_at: now,
    updated_at: now,
    cancel_requested: false,
    ...overrides,
  }
}

export function makeAttempt(overrides: Partial<Attempt> = {}): Attempt {
  const now = new Date().toISOString()
  return {
    id: 1,
    job_id: JOB_ID,
    attempt: 1,
    worker_id: 'worker-1',
    status: 'failed',
    error: 'simulated failure on attempt 1',
    started_at: now,
    finished_at: now,
    duration_ms: 18,
    ...overrides,
  }
}

export function makeDetail(jobOverrides: Partial<Job> = {}, attempts: Attempt[] = []): JobDetail {
  return { ...makeJob(jobOverrides), attempts }
}

export function makeQueue(overrides: Partial<Queue> = {}): Queue {
  return {
    name: 'default',
    description: 'Default queue',
    default_max_attempts: 3,
    created_at: new Date().toISOString(),
    counts: { queued: 10, completed: 100, dead: 2 },
    ...overrides,
  }
}

export function makeWorker(overrides: Partial<Worker> = {}): Worker {
  const now = new Date().toISOString()
  return {
    id: 'worker-abc123',
    hostname: 'relayq-worker-1',
    started_at: now,
    last_heartbeat_at: now,
    concurrency: 4,
    active: true,
    ...overrides,
  }
}

export function makeStats(overrides: Partial<Stats> = {}): Stats {
  return {
    totals: { queued: 12, scheduled: 3, blocked: 1, running: 2, completed: 140, failed: 1, dead: 4 },
    queues: [
      { name: 'default', counts: { queued: 10, completed: 100, dead: 2 } },
      { name: 'emails', counts: { queued: 2, completed: 40, dead: 2 } },
    ],
    throughput: {
      enqueued_last_minute: 30,
      completed_last_minute: 25,
      dead_last_minute: 2,
      failed_last_minute: 0,
      completed_last_5_minutes: 110,
      avg_run_ms: 42.5,
    },
    timeline: [
      { time: '2026-12-18T19:00:00Z', completed: 10, failed: 0, dead: 1 },
      { time: '2026-12-18T19:00:05Z', completed: 15, failed: 1, dead: 0 },
    ],
    workers_active: 2,
    generated_at: '2026-12-18T19:00:10Z',
    ...overrides,
  }
}
