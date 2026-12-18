# relayq

[![CI](https://github.com/auzzybuilds/relayq/actions/workflows/ci.yml/badge.svg)](https://github.com/auzzybuilds/relayq/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)
![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-blue.svg)

**relayq is a distributed job queue, workflow engine and operator dashboard in one repository.** A Go API and worker fleet use PostgreSQL as the single source of truth: jobs are claimed with `SELECT ... FOR UPDATE SKIP LOCKED`, leased with heartbeats, retried with exponential backoff, and fenced so a crashed worker cannot overwrite a reclaimed job. The backend covers priorities, delayed jobs, dead-letter handling, idempotency keys, unique jobs, timeouts, cancellation, dependency DAGs, Prometheus metrics, structured logs and graceful shutdown. The frontend is a React + TypeScript dashboard for the queue in production use: live totals, throughput chart, queues, searchable jobs, attempt history and retry/cancel/requeue actions. Everything runs with `docker compose up`, and every number in this README comes from a run recorded in this repository.

![relayq overview dashboard](docs/screenshots/overview-light.png)

## Quick start

```bash
# Postgres + API (:8080) + worker + dashboard (:3000)
docker compose up -d --build

open http://localhost:3000        # operator dashboard
curl -s localhost:8080/readyz     # {"status":"ready"}
curl -s localhost:8080/metrics    # Prometheus text format
```

The API applies embedded SQL migrations on startup (`RELAYQ_AUTO_MIGRATE=true`). To work locally without Docker:

```bash
# 1. Postgres on localhost:5432 with user/password/db "relayq"
docker compose up -d postgres

# 2. API (migrates on start) and worker
go run ./cmd/relayq &
RELAYQ_WORKER_CONCURRENCY=4 go run ./cmd/worker &

# 3. Dashboard on http://127.0.0.1:5173 (Vite proxies /api to :8080)
cd web && npm install && npm run dev
```

`make help` lists every target (`build`, `lint`, `test`, `up`, `down`, `e2e`, `bench`).

## Architecture

```
                         ┌──────────────────────────────────────────────┐
  Browser ──HTTP──────▶  │ web container: nginx + React/Vite bundle     │
                         │  /api/* proxied to api:8080 (same origin)    │
                         └───────────────────────┬──────────────────────┘
                                                 │ REST /api/v1, /metrics, /healthz, /readyz
                                                 ▼
                         ┌──────────────────────────────────────────────┐
                         │ relayq-api (Go, net/http)                    │
                         │  validation · JSON errors · CORS · req logs  │
                         │  Prometheus registry + DBGauge collector     │
                         └───────────────────────┬──────────────────────┘
                                                 │ pgxpool
                                                 ▼
   ┌─────────────────────────────────────────────────────────────────────────┐
   │ PostgreSQL 16                                                           │
   │  queues · jobs · job_attempts · job_dependencies · workers              │
   │  partial unique indexes: idempotency_key, active unique_key             │
   │  SKIP LOCKED claim · lease expiry reclaim · dependency unlock in tx     │
   └───────────────────────▲─────────────────────────────────────────────────┘
                           │ claim / heartbeat / complete / fail / release
        ┌──────────────────┴───────────────────┐
        │ relayq-worker #1      relayq-worker #N│   (stateless, N processes)
        │ slots · leases · heartbeats          │
        │ retry backoff · cancel checks        │
        │ graceful shutdown · fencing          │
        └───────────────────────────────────────┘
```

More detail: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

**Core state machine**

```
blocked ──deps complete──▶ queued/scheduled ──claim──▶ running ──success──▶ completed
   │                          │                           │
   │                          ├────────cancel─────────────┼──▶ cancelled
   │                          ▼                           ├──fail + attempts left──▶ scheduled ──(run_at)──▶ queued
   └──dependency failed──▶ cancelled                       └──fail, attempts exhausted──▶ dead
                                                                    │
                                                                    └──manual retry──▶ queued
```

## Delivery guarantees

- **At-least-once delivery.** A job is executed at least once. A worker can fail after running a handler but before recording the result; the lease then expires, another worker reclaims the job, and the handler runs again. Handlers with external side effects should be idempotent (for example by using the job id or an idempotency key).
- **No double *active* processing.** Claims use `FOR UPDATE SKIP LOCKED` inside one transaction, so two workers never hold the same lease at the same time. A worker that lost its lease cannot write a result: `Complete`, `Fail`, `CancelRunning` and `Release` are fenced on `leased_by = worker_id AND attempt = attempt`, and the stale worker gets `ErrLeaseLost`.
- **Crash recovery.** Each running job has a lease (`RELAYQ_LEASE_DURATION`, default 30s). Workers renew it every heartbeat (default 10s, capped at 1s while a job runs). When a lease expires, the next claim transaction reclaims the job: it re-queues with backoff (or dead-letters it when no attempts remain) and marks the stale attempt `lost`.
- **Idempotency keys are exactly-once *accepted*.** Enqueuing with an existing `idempotency_key` returns the original job (`200`, `"deduplicated": true`) even after that job finished. It never creates a second job.
- **Unique jobs.** At most one job in an active state (`blocked`, `scheduled`, `queued`, `running`) may hold a `unique_key`; a conflict returns `409 unique_conflict` with `existing_job_id`. Terminal jobs release the key.
- **Retries.** Failed attempts are retried with exponential backoff `base * 2^(attempt-1)` (base `RELAYQ_RETRY_BASE`, default 1s) plus up to 20% jitter, capped at `RELAYQ_RETRY_MAX` (default 5m), until `max_attempts` is reached. Exhausted jobs move to `dead`. A manual retry keeps the attempt counter and grants at least one more attempt (`max_attempts = max(max_attempts, attempt+1)`).
- **Timeouts and cancellation.** Each attempt runs with its own context and `timeout_ms` deadline. Cancelling a queued, scheduled or blocked job is immediate. Cancelling a running job sets `cancel_requested`; the worker sees it on its next heartbeat (≤1s) and cancels the attempt. A cancelled job ends in `cancelled`, not `dead`.
- **Durable queue semantics, not exactly-once execution.** Result JSON is stored on completion; handler completion and dependent unlocking happen in the same transaction.

## Features

**Backend (Go 1.24, pgx/v5, Prometheus client)**

- Queues with per-queue default max attempts; jobs with payload, priority (-1000..1000), delay/`run_at`, timeout, `idempotency_key`, `unique_key`, dependencies.
- Workflows: `POST /api/v1/workflows` creates a validated acyclic DAG of steps atomically; dependent steps start `blocked` and unlock in the same transaction that completes their last dependency. A permanently failed or cancelled step cancels its downstream blocked steps.
- Worker runner: N concurrent slots per process, lease heartbeat, reclaim of expired leases, exponential backoff with jitter, context timeouts, cancellation, panic recovery, graceful shutdown (`RELAYQ_SHUTDOWN_TIMEOUT`): stop claiming, let handlers finish, then interrupt and requeue without consuming an attempt.
- Built-in handlers for demos and tests: `echo`, `sleep`, `flaky`, `fail`. Real deployments plug in handlers on the same `worker.Handler` interface.
- REST API with consistent JSON errors, request IDs, structured JSON logs (`log/slog`), CORS allow-list, `/healthz` (liveness), `/readyz` (DB ping), `/metrics` (Prometheus).
- `cmd/loadgen`: repeatable HTTP load generator that creates a temporary queue, enqueues jobs, waits for drain and reads pickup-latency percentiles from Postgres.

**Frontend (React 19, TypeScript, Vite, plain CSS variables)**

- Overview: live totals (queued, scheduled, blocked, running, completed, failed, dead-letter, active workers), enqueue/complete/dead rates, average run time, 5-minute stacked throughput chart (custom SVG, no chart library), workers table and queue summary.
- Queues: list with per-state counts and an inline validated create form.
- Jobs: URL-driven filters (queue, state), search over id/kind/payload/keys, pagination, auto-refresh.
- Job detail: full metadata, payload/result JSON, last error, attempt history with worker, duration and error, actions *Cancel*, *Retry* and *Requeue from dead-letter*.
- Enqueue form: queue, kind, JSON payload, priority, delay, max attempts, timeout, idempotency and unique keys, local validation, dedup/conflict handling with a link to the existing job.
- Loading, empty and error states on every view; labels for all inputs; keyboard focus styles; skip link; light/dark themes with persisted preference; responsive layout.

| Queues | Dead-letter job |
| --- | --- |
| ![Queues](docs/screenshots/queues.png) | ![Dead-letter job detail](docs/screenshots/job-dead.png) |

| Jobs | Dark theme |
| --- | --- |
| ![Jobs](docs/screenshots/jobs.png) | ![Overview dark](docs/screenshots/overview-dark.png) |

## API

Base path: `/api/v1`. Errors have the shape `{"error":{"code":"...","message":"...","details":{...}}}`.

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/healthz` | Liveness, no DB access |
| GET | `/readyz` | Readiness, pings Postgres |
| GET | `/metrics` | Prometheus text format |
| GET, POST | `/api/v1/queues` | List / create queues |
| GET | `/api/v1/queues/{name}` | Queue with state counts |
| POST | `/api/v1/jobs` | Enqueue a job |
| GET | `/api/v1/jobs` | List jobs (`queue`, `state`, `q`, `limit`, `offset`) |
| GET | `/api/v1/jobs/{id}` | Job detail with attempts |
| POST | `/api/v1/jobs/{id}/cancel` | Cancel (queued/scheduled/blocked immediately, running on next heartbeat) |
| POST | `/api/v1/jobs/{id}/retry` | Retry failed/dead/cancelled job |
| POST | `/api/v1/workflows` | Create a workflow DAG |
| GET | `/api/v1/workers` | Registered workers with active flag |
| GET | `/api/v1/stats` | Totals, throughput, 5s timeline, active workers |

```bash
# Create a queue
curl -s -X POST localhost:8080/api/v1/queues \
  -H 'Content-Type: application/json' \
  -d '{"name":"emails","description":"Outbound email","default_max_attempts":5}'

# Enqueue a job (idempotent: repeating the request returns the same job with 200)
curl -s -X POST localhost:8080/api/v1/jobs -H 'Content-Type: application/json' -d '{
  "queue":"emails","kind":"echo","payload":{"to":"a@example.com"},
  "priority":5,"delay_ms":0,"max_attempts":5,"timeout_ms":30000,
  "idempotency_key":"welcome-1001"
}'
# => 201 {"deduplicated":false,"job":{"id":"...","state":"queued",...}}
#    repeating with the same idempotency_key returns 200 {"deduplicated":true,"job":{"id":"<same>",...}}

# Delayed job and unique key
curl -s -X POST localhost:8080/api/v1/jobs -H 'Content-Type: application/json' -d '{
  "queue":"emails","kind":"echo","payload":{"report":"daily"},
  "delay_ms":60000,"unique_key":"daily-report:2026-12-18"
}'
# => 201 {"job":{"state":"scheduled",...}}
#    a second active job with the same unique_key returns 409:
#    {"error":{"code":"unique_conflict","message":"...","details":{"existing_job_id":"..."}}}

# List and filter jobs
curl -s 'localhost:8080/api/v1/jobs?queue=emails&state=dead&q=welcome&limit=25&offset=0'
# => {"jobs":[...],"total":1,"limit":25,"offset":0}

# Job detail: attempts, errors and timings
curl -s localhost:8080/api/v1/jobs/<id>
# => {"job":{"id":"...","state":"dead","attempt":1,"max_attempts":1,
#      "last_error":"simulated failure on attempt 1","attempts":[{"attempt":1,"status":"failed",
#      "worker_id":"compose-worker-1","duration_ms":2,"error":"..."}]}}

# Cancel a running job, then retry / requeue from dead-letter
curl -s -X POST localhost:8080/api/v1/jobs/<id>/cancel
curl -s -X POST localhost:8080/api/v1/jobs/<id>/retry
# => 200 {"job":{"id":"...","state":"queued","max_attempts":2,...}}

# Workflow DAG (atomic creation; step names are local references)
curl -s -X POST localhost:8080/api/v1/workflows -H 'Content-Type: application/json' -d '{
  "name":"nightly-etl","queue":"default","steps":[
    {"name":"extract"},
    {"name":"transform","depends_on":["extract"]},
    {"name":"load","depends_on":["transform"]}
  ]
}'
# => 201 {"workflow":{"id":"...","name":"nightly-etl","queue":"default","jobs":[...]}}

# Workers and stats
curl -s localhost:8080/api/v1/workers
curl -s localhost:8080/api/v1/stats
```

## Configuration

All settings are environment variables with defaults; invalid values stop the process at startup with an error that names the variable.

| Variable | Default | Notes |
| --- | --- | --- |
| `RELAYQ_DATABASE_URL` | `postgres://relayq:relayq@localhost:5432/relayq?sslmode=disable` | Must be `postgres://` or `postgresql://` (`postgres://relayq:relayq@postgres:5432/relayq?sslmode=disable` in compose) |
| `RELAYQ_HTTP_ADDR` | `:8080` | API listen address |
| `RELAYQ_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `RELAYQ_CORS_ORIGINS` | `http://localhost:5173,http://localhost:3000` | Comma list or `*`; each entry must start with `http://` or `https://` |
| `RELAYQ_AUTO_MIGRATE` | `true` | API applies embedded migrations on start (advisory lock) |
| `RELAYQ_DEFAULT_QUEUE` | `default` | Queue used when an enqueue request omits `queue` |
| `RELAYQ_LEASE_DURATION` | `30s` | Worker lease length; must be ≥1s |
| `RELAYQ_HEARTBEAT_INTERVAL` | `10s` | Worker/job heartbeat period; must be shorter than the lease (job heartbeat is capped at 1s) |
| `RELAYQ_SHUTDOWN_TIMEOUT` | `15s` | Grace period for in-flight jobs and HTTP shutdown |
| `RELAYQ_WORKER_ID` | `<hostname>-<random>` | Stable worker identity; set explicitly in compose |
| `RELAYQ_WORKER_CONCURRENCY` | `4` | Worker slots per process (1–1024) |
| `RELAYQ_POLL_INTERVAL` | `200ms` | Idle poll delay when no job is ready (≥10ms) |
| `RELAYQ_RETRY_BASE` | `1s` | First retry delay; doubles per attempt |
| `RELAYQ_RETRY_MAX` | `5m` | Backoff cap |

Frontend: `VITE_API_BASE_URL` (build-time, default empty = same origin; set it to an absolute API URL to use CORS instead of the nginx proxy).

## Tests

```bash
# Go: real Postgres required; Docker not needed if Postgres runs on 5432
RELAYQ_TEST_DATABASE_URL='postgres://relayq:relayq@127.0.0.1:5432/relayq_test?sslmode=disable' \
  go test -race -count=1 -coverprofile=coverage.out ./...
go tool cover -func=coverage.out | tail -1

# Frontend: Vitest + React Testing Library, then production build
cd web && npm ci && npm run typecheck && npm test && npm run build

# Playwright e2e against a running stack
RELAYQ_WEB_URL=http://127.0.0.1:3000 npx playwright test
```

Measured on the final code (2026-12-18, local Postgres 16.2):

| Package | Tests | Coverage (statements) |
| --- | --- | --- |
| `internal/store` | 20 | 79.6% |
| `internal/worker` | 9 | 79.6% |
| `internal/api` | 6 | 84.1% |
| `internal/config` | 4 | 90.9% |
| `internal/retry` | 2 | 95.5% |
| **Go total** | **41** | **62.8%** across all packages (cmd binaries, logging, metrics, migrate and testdb wiring have 0%) |

Go test summary output:

```
ok  github.com/auzzybuilds/relayq/internal/api      1.215s  coverage: 84.1% of statements
ok  github.com/auzzybuilds/relayq/internal/config   1.011s  coverage: 90.9% of statements
ok  github.com/auzzybuilds/relayq/internal/retry    1.014s  coverage: 95.5% of statements
ok  github.com/auzzybuilds/relayq/internal/store    4.070s  coverage: 79.6% of statements
ok  github.com/auzzybuilds/relayq/internal/worker   6.381s  coverage: 79.6% of statements
```

Frontend: **32 tests in 4 files** (api client, polling/theme/format hooks, components, pages), `tsc --noEmit` clean, Vite production build succeeds. End-to-end: **1 Playwright test passed in 6.2s** locally (`operator flow: enqueue in UI, retry a dead-letter job, cancel a running job`); CI repeats it against the Docker Compose stack.

What the tests cover: priority/FIFO ordering, delayed jobs, retries and dead-lettering, idempotency and unique keys under concurrent enqueue (16 goroutines → 1 created, 15 conflicts), lease expiry reclaim and fencing, heartbeat extension, attempt history, dependency DAG unlock and failure cascade, concurrent claims (200 jobs / 8 workers, each claimed exactly once), 16 concurrent runner slots executing 200 jobs with each job executed once, worker crash recovery via expired lease, timeout, cancellation, graceful shutdown with forced-interrupt requeue, panic recovery, CORS, JSON error shapes and Prometheus output.

## Benchmark

**Methodology.** `cmd/loadgen` sends jobs through the real HTTP API (32 concurrent clients) into a fresh queue and measures two phases per run, orchestrated by [`scripts/bench.sh`](scripts/bench.sh):

1. **Enqueue:** with no benchmark workers running, enqueue 3,000 `echo` jobs and measure wall time. Reported as jobs enqueued per second.
2. **Drain:** as soon as enqueue finishes, start N worker processes (each with concurrency 1, `RELAYQ_POLL_INTERVAL=20ms`, `RELAYQ_HEARTBEAT_INTERVAL=5s`, `RELAYQ_RETRY_BASE=1s`). The loadgen waits for all 3,000 jobs to reach `completed` and then reads timings from Postgres.
   - **Process/sec** = completed jobs / (last `finished_at` − first `started_at` of attempt 1).
   - **Pickup latency** = first attempt `started_at` − job `created_at` (so it includes queue wait while the backlog is being built and while worker processes start).
   - **Worker RSS** = peak sum of `/proc/<pid>/status VmRSS` sampled every 100ms across the benchmark workers; **loadgen RSS** = its own `VmHWM` peak.

**Environment (measured 2026-12-18).** Cloud VM: 2 vCPU, 3.9 GiB RAM, Linux 7.0.0-38-generic x86_64, Go 1.24.6. PostgreSQL 16.2, `relayq-api`, `relayq-loadgen` and all workers ran on this same host. Postgres was a disposable local cluster started with `fsync=off`, `synchronous_commit=off`, `full_page_writes=off`; **these numbers are not comparable to a durable production Postgres configuration**. Single run per worker count, no warm-up runs.

**Results** (3000 jobs each, 0 enqueue errors, 3000 completed, raw JSON in [`bench-results/`](bench-results)):

| Workers (processes × 1 slot) | Enqueue/sec | Process/sec | Pickup p50 (ms) | Pickup p95 (ms) | Pickup p99 (ms) | Worker RSS peak (total) | Loadgen RSS peak |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 3066.3 | 795.0 | 2081.10 | 3545.90 | 3747.57 | 17.9 MB | 17.1 MB |
| 4 | 2762.9 | 1449.6 | 1545.65 | 2026.29 | 2106.87 | 70.9 MB | 17.0 MB |
| 16 | 3025.4 | 1382.2 | 1601.67 | 2176.74 | 2210.87 | 232.8 MB | 17.1 MB |

**How to read these numbers.** Throughput rises 1.82× from 1 to 4 workers and then *drops slightly* at 16 on this 2-vCPU host: Postgres, the API, the loadgen and 16 worker processes compete for two cores. Median job execution time (`processing_p50_ms` in the JSON, computed with `percentile_cont(0.5)`) went from 0.46ms at 1 worker to 1.13ms at 4 and 4.85ms at 16, which is the signature of CPU saturation and context-switch overhead, not lock contention in the claim query (the concurrent-claims tests show no duplicate claims). Total worker RSS is ~17.9 MB for 1 process, ~17.7 MB per process at 4 and ~14.6 MB per process at 16, so the 4-worker setup buys 1.82× throughput for about +53 MB of RSS. Enqueue throughput is 2.8k–3.1k jobs/sec through the REST API on the same 2 cores. Enqueue/sec and process/sec are measured in separate phases, so the enqueue rate is not a cap on process/sec in this table. Numbers vary by roughly ±15% between runs on this shared VM; these are from a single recorded run.

Reproduce:

```bash
docker compose up -d postgres
RELAYQ_LOG_LEVEL=warn go run ./cmd/relayq &   # API on :8080, migrates the DB
make bench JOBS=3000                          # writes bench-results/workers-{1,4,16}.json
```

CI also runs a shorter smoke benchmark (`benchmark-smoke` job: 500 jobs, 4 worker slots in one process, concurrent with enqueue) and uploads the output as an artifact.

## Design decisions and tradeoffs

Short ADRs are in [docs/DECISIONS.md](docs/DECISIONS.md). Highlights:

- **Postgres as queue, not Kafka/Redis.** `SKIP LOCKED`, partial unique indexes and transactions give atomic claim, idempotency, uniqueness and dependency unlocking without extra infrastructure. Tradeoff: throughput is bounded by one Postgres primary and polling creates small idle query load.
- **Polling claim loop** (default 200ms) instead of `LISTEN/NOTIFY`: simple, predictable, works with `SKIP LOCKED` transactions, and easy to load-test; tradeoff is up to one poll interval of idle pickup latency (benchmark uses 20ms).
- **Fencing by `leased_by AND attempt`** on every result write: stale workers cannot corrupt state after reclaim. Tradeoff: a job may execute more than once (at-least-once), so handlers must tolerate repeats.
- **Attempts are a first-class table**, not just a counter: the API and dashboard show each try's worker, duration and error, and manual retry keeps the attempt history.
- **React + Vite + plain CSS with a hand-written SVG chart**: fast build, small bundle (~303 kB JS / 94 kB gzip), no UI framework lock-in, full control over accessibility and dark mode; tradeoff is a small amount of bespoke chart code to maintain.
- **Same-origin dashboard via nginx proxy** in compose, with `VITE_API_BASE_URL` for split deployments and a CORS allow-list on the API.

## Known limits

- **At-least-once execution**: side-effecting handlers must be idempotent; relayq does not deduplicate execution.
- **Built-in handlers are demos** (`echo`, `sleep`, `flaky`, `fail`). There is no plugin loader; new job kinds are registered in Go via `worker.Registry`.
- **No authentication, authorization or multi-tenancy.** Put relayq behind an authenticated gateway before exposing the API or dashboard publicly.
- **No retention/archival job.** Terminal jobs stay in `jobs` (with indexes for filtering); at high volume add a retention job or partitioning. Worker rows are never deleted.
- **Single Postgres primary**; no horizontal sharding. Workflow steps are jobs with independent retry policies; there is no per-workflow timeout or cancellation endpoint (cancel individual steps).
- **Polling, not push.** Empty queues cost one claim query per slot per `RELAYQ_POLL_INTERVAL`.
- **Cancellation latency** for running jobs is bounded by the 1s job heartbeat, not instant.
- **Benchmark scope**: 2 vCPU single host with relaxed Postgres durability settings (see above). It demonstrates the claim/execute path and contention behaviour, not a production capacity plan. Multi-host, durable `fsync=on` results are not claimed here.
- **UI**: no workflow builder, no live log streaming, no saved filter presets. The dashboard polls the REST API every 2–5s.
- **Migrations** are forward-only embedded SQL; rollback scripts are not provided.

## Repository layout

```
cmd/relayq/            API server entrypoint
cmd/worker/            worker entrypoint
cmd/loadgen/           repeatable HTTP load generator / benchmark client
internal/store/        Postgres schema access: queues, jobs, claims, leases, workflows, stats
internal/worker/       runner, slots, heartbeat, retry/cancel, built-in handlers
internal/api/          HTTP routes, validation, JSON errors, CORS, logging middleware
internal/migrate/      embedded SQL migrations + advisory-lock runner
internal/metrics/      Prometheus registry, custom DB collector
internal/config/       env config + validation
internal/retry/        exponential backoff + jitter
internal/logging/      slog JSON logger
web/                   React + TypeScript + Vite dashboard, Vitest tests, Playwright e2e
docs/                  ARCHITECTURE.md, DECISIONS.md, PROOF.md, screenshots/
scripts/bench.sh       local 1/4/16-worker benchmark driver
bench-results/         measured JSON results referenced above
Dockerfile             multi-stage Go build, non-root Alpine runtime
web/Dockerfile         multi-stage Vite build, non-root nginx runtime
docker-compose.yml     Postgres + API + worker + web
.github/workflows/     CI: Go (vet, race, coverage, build), Web, Compose Playwright e2e, benchmark smoke
```

## Docs

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — components, schema, claim transaction, leases, workflows, frontend, testing.
- [docs/DECISIONS.md](docs/DECISIONS.md) — short architecture decision records.
- [docs/PROOF.md](docs/PROOF.md) — which engineering skills this repository proves, with files, tests and real command output.

## License

MIT © 2026 Auzzy. See [LICENSE](LICENSE).
