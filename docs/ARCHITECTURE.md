# relayq architecture

relayq is three deployable pieces that share one PostgreSQL database:

1. **`relayq-api`** (`cmd/relayq`) — stateless HTTP API, migrations on start, Prometheus metrics.
2. **`relayq-worker`** (`cmd/worker`) — stateless worker process with N execution slots per process.
3. **`web`** (`web/`) — React/Vite single-page dashboard served by nginx, which also proxies `/api`, `/healthz`, `/readyz` and `/metrics` to the API container.

A fourth binary, **`relayq-loadgen`** (`cmd/loadgen`), is the benchmark client.

## Component diagram

```
                          ┌────────────────────────────────────────────┐
   operator browser ─────▶│ nginx (non-root, :8080 → host :3000)       │
                          │  static bundle · SPA fallback · /api proxy  │
                          └───────────────────────┬────────────────────┘
                                                  │ HTTP (same origin)
                                                  ▼
                          ┌────────────────────────────────────────────┐
                          │ relayq-api (:8080)                         │
                          │  api.Server: routes, validation, error map  │
                          │  middleware: recover, request log, CORS     │
                          │  metrics: registry + DBCollector            │
                          └───────────────┬────────────────────────────┘
                                          │ pgxpool (max 4 conns by default)
                                          ▼
   ┌─────────────────────────────────────────────────────────────────────────┐
   │ PostgreSQL 16                                                           │
   │  queues ──< jobs ──< job_attempts                                       │
   │              │  └──< job_dependencies >── jobs                          │
   │  workers                                                                │
   └──────────────▲──────────────────────────────────────────────────────────┘
                  │ one transaction per claim / complete / fail
   ┌──────────────┴──────────────────────────────────────────────────────────┐
   │ relayq-worker × N (each: RELAYQ_WORKER_CONCURRENCY slots)               │
   │  slot loop: Claim → processJob (handler + heartbeat) → Complete/Fail    │
   │  workers row: register, heartbeat, stopped                              │
   └─────────────────────────────────────────────────────────────────────────┘
```

## Database schema

Defined in `internal/migrate/migrations/0001_init.sql`, applied by `internal/migrate.Up` under a Postgres advisory lock (`pg_advisory_lock`) so several API replicas can start at once.

| Table | Purpose | Important columns / indexes |
| --- | --- | --- |
| `queues` | Named job streams | `name` PK, `description`, `default_max_attempts`; seeded with `default` |
| `jobs` | One row per unit of work | `state`, `priority`, `run_at`, `attempt`, `max_attempts`, `timeout_ms`, `payload jsonb`, `result jsonb`, `last_error`, `leased_by`, `lease_expires_at`, `cancel_requested`, `workflow_id`, `workflow_step` |
| `job_attempts` | History of every execution try | `job_id`, `attempt`, `worker_id`, `status` (`running/succeeded/failed/cancelled/lost`), `error`, `started_at`, `finished_at`, `duration_ms` |
| `job_dependencies` | DAG edges | `(job_id, depends_on_job_id)` PK |
| `workers` | Worker liveness | `id` PK, `hostname`, `concurrency`, `started_at`, `last_heartbeat_at`, `stopped_at` |

Indexes that matter:

- `jobs_claim_idx (priority DESC, run_at ASC, id ASC) WHERE state IN ('queued','scheduled')` — supports the claim subquery and its ordering.
- `jobs_lease_idx (lease_expires_at) WHERE state = 'running'` — finds expired leases quickly.
- `jobs_idempotency_key_uidx UNIQUE (idempotency_key) WHERE idempotency_key IS NOT NULL` — idempotency is enforced by the database, not by a read-then-write race.
- `jobs_active_unique_key_uidx UNIQUE (unique_key) WHERE state IN ('blocked','scheduled','queued','running')` — only active jobs hold a unique key; terminal jobs free it.
- `jobs_queue_state_idx (queue, state)` and `jobs_created_idx (created_at DESC)` — list/filter/stats paths.
- `jobs_finished_idx (finished_at DESC) WHERE finished_at IS NOT NULL` — throughput and timeline queries.

## Job lifecycle

```
                 enqueue (deps?)                deps all completed
   API ──▶ blocked ─────────────────────────────────────────────▶ queued / scheduled
   API ──▶ scheduled (delay_ms / run_at / retry backoff) ──run_at <= now()──▶ claimable
   API ──▶ queued ───────────────────────────────────────────────▶ claimable

   claim ──▶ running (attempt = attempt + 1, lease set, attempt row inserted)
             │
             ├─ handler OK ──────▶ completed (result stored, dependents unlocked)
             ├─ handler error ───▶ attempt < max: scheduled (run_at = now + backoff)
             │                    attempt >= max: dead (dependents cancelled)
             ├─ cancel_requested ─▶ cancelled (dependents cancelled)
             ├─ lease expired ────▶ scheduled with backoff, or dead if attempt >= max
             └─ worker shutdown ──▶ queued, attempt decremented (no attempt consumed)
```

## Claim transaction (`internal/store/claim.go`)

`Store.Claim` runs one transaction:

1. **Reclaim expired leases.** `SELECT id, attempt, max_attempts FROM jobs WHERE state='running' AND lease_expires_at < now() ORDER BY lease_expires_at LIMIT 100 FOR UPDATE SKIP LOCKED`. For each row the stale attempt is marked `lost`; if attempts remain, the job becomes `scheduled` at `now() + Backoff(attempt, 1s, 5m)`; otherwise it becomes `dead` and its downstream dependents are cancelled. Reclaim is batched so one large crash does not hold the claim transaction open indefinitely.
2. **Claim one job.**
   ```sql
   WITH next AS (
     SELECT id FROM jobs
     WHERE state IN ('queued','scheduled') AND run_at <= now() AND NOT cancel_requested
     ORDER BY priority DESC, run_at ASC, id ASC
     LIMIT 1
     FOR UPDATE SKIP LOCKED
   )
   UPDATE jobs j
   SET state='running', attempt = j.attempt + 1, leased_by = $1,
       lease_expires_at = now() + ($2 * interval '1 microsecond'),
       heartbeat_at = now(), started_at = now(), finished_at = NULL, updated_at = now()
   FROM next WHERE j.id = next.id
   RETURNING j.*;
   ```
   Because the inner `SELECT ... FOR UPDATE SKIP LOCKED` and the `UPDATE` are the same statement, concurrent workers skip each other's locked rows and never receive the same job. If no row is ready, the transaction commits and `Claim` returns `(nil, nil)`.
3. **Insert the attempt row** `(job_id, attempt, worker_id, status='running')` in the same transaction.

If the process crashes between commit and handler start, the lease expires and step 1 recovers the job.

## Leases, heartbeats and fencing

- The worker holds a lease for `RELAYQ_LEASE_DURATION` (default 30s). While a job runs, a heartbeat goroutine calls `Store.Heartbeat` every `min(HeartbeatInterval, 1s)`:
  ```sql
  UPDATE jobs SET lease_expires_at = now() + $lease, heartbeat_at = now(), updated_at = now()
  WHERE id = $1 AND leased_by = $2 AND state = 'running' AND lease_expires_at > now()
  RETURNING cancel_requested
  ```
  The `lease_expires_at > now()` guard means an expired lease cannot be resurrected. Zero rows → `ErrLeaseLost`.
- When `cancel_requested` is true, the heartbeat cancels the handler's context (`reason = "cancelled"`).
- **Fencing:** every state-changing write from a worker (`Complete`, `Fail`, `CancelRunning`, `Release`) includes `WHERE id = $1 AND leased_by = $2 AND state = 'running' AND attempt = $attempt`. If another worker reclaimed the job (attempt incremented), the stale write affects 0 rows and returns `ErrLeaseLost`; the stale result is discarded. This is what prevents a slow or partitioned worker from overwriting newer state.
- Worker-level liveness (`workers` table) is separate: the worker registers at start, sends `HeartbeatWorker` every `HeartbeatInterval`, and marks itself stopped on clean exit. `GET /api/v1/workers` reports `active = stopped_at IS NULL AND last_heartbeat_at > now() - 30s`.

## Retries, timeouts and dead-letter

- Backoff: `internal/retry.Backoff(attempt, base, max)` returns `base * 2^(attempt-1)` capped at `max`; the worker adds jitter up to 20% via `retry.Jitter`. Defaults: base 1s, max 5m. The attempt number used is the one that just failed (1 after the first failure).
- `Fail` sets `last_error`, clears the lease, marks the attempt row `failed` with `duration_ms`, and either moves the job to `scheduled` at `retryAt` or to `dead` when `attempt >= max_attempts` (in which case dependents are cancelled).
- **Manual retry** (`POST /api/v1/jobs/{id}/retry`) accepts `failed`, `dead` and `cancelled` jobs. It keeps `attempt`, grows `max_attempts` to at least `attempt + 1`, clears `finished_at` and leases, and queues the job immediately. This is the dead-letter requeue path in the dashboard.
- **Timeouts:** each attempt gets a context with `timeout_ms` deadline. If the handler returns after the deadline, the attempt fails with `attempt timed out after <ms>ms` and follows normal retry rules. A handler that ignores its context still gets fenced by the DB-side lease.
- **Panics** in a handler are recovered and recorded as a normal failure (`handler panic: ...`).

## Cancellation

- Queued, scheduled or blocked job: `CancelJob` sets `cancelled`, `finished_at = now()`, and cancels downstream blocked jobs recursively (`cancelDependents` CTE).
- Running job: `CancelJob` only sets `cancel_requested = true`. The heartbeat returns it, the worker cancels the handler context, and `CancelRunning` records `cancelled` and marks the attempt `cancelled`.
- Terminal jobs return `409 invalid_state`.
- Cancelling a step cancels its blocked downstream jobs with `last_error = 'dependency cancelled'`.

## Workflows and dependencies

- A job may list `depends_on` job ids. A `blocked` job becomes claimable when every dependency has `state = 'completed'`. This check runs in the same transaction as `Complete`:
  ```sql
  UPDATE jobs j SET state = CASE WHEN j.run_at > now() THEN 'scheduled' ELSE 'queued' END, updated_at = now()
  WHERE j.state = 'blocked'
    AND EXISTS (SELECT 1 FROM job_dependencies d WHERE d.job_id = j.id AND d.depends_on_job_id = $1)
    AND NOT EXISTS (
      SELECT 1 FROM job_dependencies d JOIN jobs dep ON dep.id = d.depends_on_job_id
      WHERE d.job_id = j.id AND dep.state <> 'completed')
  ```
- `POST /api/v1/workflows` validates unique step names, known dependencies, self-dependency and cycles (DFS in `detectCycle`), then inserts all jobs and edges in one transaction with a shared `workflow_id`.
- If a dependency ends `dead` or is `cancelled`, a recursive CTE cancels all reachable blocked jobs.
- Workflow steps are ordinary jobs: they have their own retries, priorities and timeouts, and can be inspected and retried individually.

## API layer (`internal/api`)

- Go 1.24 `net/http.ServeMux` method+path patterns (`GET /api/v1/jobs/{id}`, ...). No web framework.
- Middleware chain: panic recovery → request logging/metrics → CORS → mux. Panic recovery returns the standard JSON error shape. Request logging emits one JSON line per request with request id, method, path, route pattern, status, duration_ms and remote. `X-Request-ID` is echoed or generated.
- Validation is explicit for queue names (`^[a-z0-9][a-z0-9_-]{0,63}$`), job kinds, payload size (64 KiB), priority range, delay/run_at exclusivity, `max_attempts` 1–100, `timeout_ms` 100–3,600,000, key lengths, dependency ids and limit/offset bounds. JSON decoding is strict: unknown fields and trailing data are rejected.
- Errors map to HTTP codes in one place (`Server.fail`): not found → 404, validation → 400, unique conflict → 409 with `existing_job_id`, invalid state → 409, everything else is logged and returns a generic 500.
- CORS uses an env allow-list (`RELAYQ_CORS_ORIGINS`), echoes the allowed origin, sets `Vary: Origin`, allows `GET, POST, OPTIONS` and `Content-Type, Authorization, X-Request-ID`, and answers preflight with 204. In compose the dashboard is same-origin through nginx, so CORS is only used when `VITE_API_BASE_URL` points to another origin.

## Observability

- **Metrics** (`internal/metrics`): custom registry with Go runtime and process collectors plus:
  - `relayq_jobs_enqueued_total{queue}` (counter, API side)
  - `relayq_jobs_processed_total{queue,outcome}` and `relayq_job_processing_seconds{queue,outcome}` (worker side: completed, retried, dead, cancelled, released, lost, error)
  - `relayq_leases_reclaimed_total{result}` and `relayq_lease_lost_total`
  - `relayq_http_requests_total{method,route,status}` and `relayq_http_request_duration_seconds{method,route}`
  - `relayq_jobs{queue,state}` and `relayq_workers_active` gauges from `DBCollector`, which queries Postgres at scrape time with a 3s timeout.
- **Logs** (`internal/logging`): `log/slog` JSON handler on stdout with a `service` attribute (`relayq-api`, `relayq-worker`). Level configured by `RELAYQ_LOG_LEVEL`.
- **Health:** `/healthz` always returns 200 (process alive); `/readyz` pings Postgres with a 2s timeout and returns 503 when unreachable.
- Docker Compose uses `/readyz` for the API healthcheck and `depends_on: condition: service_healthy` so the worker only starts after migrations ran.

## Worker runtime (`internal/worker`)

- A `Runner` has `Concurrency` slot goroutines. Each slot loops: `Claim` → if a job, `processJob`; if none, sleep `PollInterval` (cancellable).
- `processJob` creates a handler context with the job timeout, registers a cancel hook for forced shutdown, and starts the job heartbeat goroutine. Handler errors are classified as cancellation, shutdown interruption, timeout or failure.
- **Graceful shutdown:** on SIGINT/SIGTERM the runner stops claiming, waits for slots up to `RELAYQ_SHUTDOWN_TIMEOUT`, then cancels remaining handler contexts. Jobs interrupted by shutdown are released with `Release` (attempt counter restored, attempt row marked `lost`, job queued again immediately) so an operator deploy does not burn retries. The worker then marks itself stopped.
- Panics are recovered per attempt; unknown kinds fail normally and retry/dead-letter like any other error.
- Built-in handlers live in `internal/worker/handlers.go`; `worker.Registry` maps kind → handler.

## Frontend (`web/`)

- React 19 + TypeScript + Vite 6, `react-router-dom` for five views (`/`, `/queues`, `/jobs`, `/jobs/:id`, `/enqueue`).
- `src/api.ts` is the single API client: typed wrappers, query building, `ApiError` with status/code/details, network-error mapping. Base URL comes from `VITE_API_BASE_URL` (default empty, same origin).
- `src/hooks/usePolling.ts` handles initial load, interval refresh, stale-response cancellation, error state and a `key` to restart when filters change. Overview refreshes every 3s, jobs every 3s, job detail every 2s, workers every 5s.
- Styling is plain CSS with semantic variables and a `data-theme` attribute on `<html>`; `useTheme` reads `localStorage`/`prefers-color-scheme` and toggles. No component library, no CSS framework.
- `ThroughputChart` is a hand-written stacked SVG bar chart fed by the `/api/v1/stats` timeline (5-second buckets, last 5 minutes).
- Accessibility: skip link, semantic header/nav/main/footer, labelled form controls with hints and `aria-invalid`, `role="alert"` errors, `role="status"` loading/notices, `aria-label` on the chart, focus-visible outlines, screen-reader-only captions on tables.
- Tests: Vitest + jsdom + React Testing Library. `src/api.ts` and hooks are unit-tested; pages are tested with a mocked API module (loading, empty, error, success, conflict and action flows). Playwright covers the full operator flow against the real stack.

## Testing strategy

- **Real Postgres, no mocks for storage.** `internal/testdb` connects to `RELAYQ_TEST_DATABASE_URL` (default `relayq_test` on localhost), resets the schema, applies migrations, and holds a session advisory lock so concurrently running Go test packages serialize on one test database. Missing Postgres fails the test instead of skipping.
- **Integration tests:** store (claims, leases, fencing, workflows, constraints, concurrent enqueue/claims), worker (retries, timeouts, cancellation, crash reclaim, graceful shutdown, concurrent runners, panic), API (routes, validation, errors, CORS, metrics).
- **Unit tests:** config validation, backoff/jitter, handlers, formatting helpers, API client, polling hook, theme, components.
- **Race detector:** `go test -race` in CI and locally.
- **E2E:** one Playwright test drives the browser UI against API + worker + Postgres: enqueue via the form → wait for completion → API-created failing job → dead-letter → requeue from the UI → completion → cancel a running job from the UI. CI runs it against the Docker Compose stack.
- **Benchmark smoke:** CI starts API + worker against a Postgres service container and runs `loadgen` for 500 jobs, uploading the output artifact.
