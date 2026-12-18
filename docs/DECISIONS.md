# Architecture decision records

Short ADRs for relayq. Each records the context, the decision and the consequences accepted.

## ADR-001: PostgreSQL as both system of record and queue

**Context.** The queue needs atomic claim, visibility/timeout, uniqueness, idempotency and multi-job transactions (dependency unlock). The deployment target is a single `docker compose up` with no extra broker.

**Decision.** Use PostgreSQL tables (`jobs`, `queues`, `job_attempts`, `job_dependencies`, `workers`) with `SELECT ... FOR UPDATE SKIP LOCKED` for claims and partial unique indexes for idempotency and unique keys. No Redis, Kafka or SQS.

**Consequences.**
- Positive: one dependency; jobs and attempts are transactional with queues and dependencies; unique constraints are race-free; simple backups and inspection; SQL makes stats and search easy.
- Negative: throughput is bounded by one Postgres primary; polling adds idle queries; very high fan-out workloads may outgrow a single database. Partitioning `jobs` and moving to `LISTEN/NOTIFY` would be the next steps.

## ADR-002: At-least-once delivery with idempotent enqueue

**Context.** A worker can die after a handler performed its side effect but before recording completion. Exactly-once execution across plain HTTP handlers and arbitrary external systems is not achievable without distributed transactions.

**Decision.** Guarantee *at-least-once execution* and *exactly-once acceptance*. Document that handlers must be idempotent, expose `idempotency_key` on enqueue (returns the original job forever) and `unique_key` for active-job deduplication.

**Consequences.**
- Positive: no lost jobs on crashes; simple lease model; clients can safely retry enqueue requests.
- Negative: duplicate execution and duplicate side effects are possible; users must key side effects on the job id or their own key.

## ADR-003: Explicit job state machine enforced in the database

**Context.** Workers, API and reclaim logic all change job state. Ad-hoc updates lead to impossible states (for example, completing a job that was already reclaimed).

**Decision.** One `CHECK` constraint on `jobs.state` (`blocked`, `scheduled`, `queued`, `running`, `completed`, `failed`, `dead`, `cancelled`) and one store method per transition, each in a transaction. `failed` is reserved for states exposed to operators/tests; automatic retries go straight to `scheduled`, and terminal exhaustion goes to `dead`.

**Consequences.**
- Positive: transitions are auditable in one package; invalid states are rejected by Postgres; every transition can update related rows (attempt, dependents) atomically.
- Negative: adding states requires a migration; the read model (`GET /jobs`) returns raw states, so clients must understand the state list.

## ADR-004: Leases with heartbeats and attempt-number fencing

**Context.** Workers can crash, hang, pause or lose connectivity. Reclaiming expired leases lets other workers continue, but the original worker may wake up later and try to record a result.

**Decision.** Every running job carries `leased_by`, `lease_expires_at` and `attempt`. Workers renew leases via heartbeat (capped at 1s while running so cancellation is noticed quickly). Every worker write is conditioned on `leased_by = worker_id AND attempt = attempt AND state = 'running'`. Heartbeat also requires `lease_expires_at > now()`. Expired leases are reclaimed inside the next claim transaction.

**Consequences.**
- Positive: crashed workers are recovered automatically; stale results are rejected with `ErrLeaseLost`; no distributed lock service needed.
- Negative: a live-but-partitioned worker can duplicate execution after its lease expires (at-least-once); the reclaim path uses a fixed 1s–5m backoff independent of worker retry config.

## ADR-005: Exponential backoff with jitter; manual retry keeps attempt history

**Context.** Immediate retries amplify outages. Operators need to rescue dead jobs without losing history.

**Decision.** Retry delay is `min(base * 2^(attempt-1), max)` with up to 20% additive jitter (`RELAYQ_RETRY_BASE=1s`, `RELAYQ_RETRY_MAX=5m`). When attempts are exhausted the job goes to `dead`. `POST /jobs/{id}/retry` accepts `failed`/`dead`/`cancelled`, keeps `attempt`, and raises `max_attempts` to at least `attempt + 1`.

**Consequences.**
- Positive: retries spread out; attempt rows stay append-only and explain what happened; dead-letter requeue is observable in the dashboard.
- Negative: a manual retry of a permanently broken job will fail again unless the handler behaviour changes (the built-in `flaky` handler exists to demonstrate a job that succeeds after requeue).

## ADR-006: Polling claim loop instead of LISTEN/NOTIFY

**Context.** Postgres can push notifications, but transactional claim with `SKIP LOCKED` still needs a query, and notifications add connection-level state to a stateless worker.

**Decision.** Each slot polls with `RELAYQ_POLL_INTERVAL` (default 200ms; 20–25ms in benchmarks/compose worker). Claim immediately loops again when a job was found.

**Consequences.**
- Positive: simple, robust, no lost notifications, easy to reason about and test; idle latency is configurable.
- Negative: idle CPU/DB query load proportional to slots / interval; worst-case pickup latency for a single idle job is one poll interval. `LISTEN/NOTIFY` could later wake idle workers without removing polling as a safety net.

## ADR-007: Workflows are jobs plus dependency rows

**Context.** The project needs workflow orchestration, but a separate workflow engine would duplicate retries, leases and visibility.

**Decision.** A workflow is a validated acyclic graph of ordinary jobs sharing `workflow_id`, with edges in `job_dependencies`. Dependent jobs start `blocked`; completing the last dependency unlocks them in the same transaction as `Complete`. A dead/cancelled dependency recursively cancels reachable blocked jobs.

**Consequences.**
- Positive: workflow steps get the same retry, timeout, cancellation, audit and dashboard support as plain jobs; no extra worker code path.
- Negative: no per-workflow timeout, no fan-in/join conditions beyond "all dependencies completed", no visual workflow builder, and workflow-level cancellation must cancel selected steps.

## ADR-008: Graceful shutdown releases interrupted work without consuming attempts

**Context.** Deploys send SIGTERM to workers. Killing handlers mid-flight should not exhaust retry budgets or wait forever.

**Decision.** On shutdown the worker stops claiming, waits up to `RELAYQ_SHUTDOWN_TIMEOUT` for running slots, then cancels handler contexts. Interrupted jobs go through `Store.Release`: state back to `queued`, `attempt = attempt - 1`, lease cleared, attempt row marked `lost` with `worker shut down during execution`. Normal failures and timeouts still consume attempts.

**Consequences.**
- Positive: deploys do not dead-letter healthy jobs; interruption is visible in attempt history; operators can tell crash (`worker lease expired`) from shutdown (`worker shut down`).
- Negative: a handler that ignores context cancellation can delay process exit up to the DB write timeout; `attempt` is briefly non-monotonic for the released row.

## ADR-009: Standard-library HTTP server and minimal dependencies

**Context.** The API is JSON CRUD plus stats; a large framework adds upgrade surface without much value.

**Decision.** Use Go 1.24 `net/http.ServeMux` method+path patterns, `log/slog`, `pgx/v5`, `google/uuid` and `prometheus/client_golang` only. Hand-written middleware for recovery, logging, metrics and CORS; hand-written validation.

**Consequences.**
- Positive: small dependency tree, explicit behaviour, easy to read and extend, no magic routing.
- Negative: validation and middleware conventions must be maintained by hand; no built-in OpenAPI generation.

## ADR-010: Prometheus metrics with scrape-time DB gauges

**Context.** Operators need queue depth, worker liveness and throughput alongside Go runtime metrics, without a separate stats pipeline.

**Decision.** A custom registry exposes counters/histograms updated in-process plus a `DBCollector` that runs two small aggregate queries at scrape time (`relayq_jobs{queue,state}`, `relayq_workers_active`) with a 3s timeout. `/metrics` is also proxied by nginx.

**Consequences.**
- Positive: `GET /metrics` always reflects committed DB state; works from one process without background aggregators; standard Prometheus format.
- Negative: scrape cost grows with distinct queue/state pairs; heavy scraping hits Postgres; no per-job latency histograms persisted across worker restarts (process-local counters reset on restart).

## ADR-011: Dashboard is React + Vite + plain CSS with a same-origin proxy

**Context.** The operator UI must be fast to build, accessible, themeable, and deployable as a static bundle next to the API.

**Decision.** React 19 + TypeScript + Vite, plain CSS variables for light/dark themes, custom SVG chart, polling hook instead of websockets. In Docker Compose, nginx serves the bundle and proxies `/api`, `/healthz`, `/readyz` and `/metrics` to `api:8080`. `VITE_API_BASE_URL` allows a split-origin deployment with the API's CORS allow-list.

**Consequences.**
- Positive: small bundle, no CORS configuration needed in the default stack, one image for static files, easy to test with Vitest and Playwright.
- Negative: polling can lag up to the poll interval (2–5s); a dedicated workflow/editor UI does not exist; nginx routing is the only place same-origin paths are coupled.

## ADR-012: Tests run against a real Postgres database and serialize packages

**Context.** Concurrency bugs in `SKIP LOCKED` claims, leases and partial unique indexes cannot be validated with mocks.

**Decision.** Integration tests use `RELAYQ_TEST_DATABASE_URL`, reset the schema per test and apply embedded migrations. `internal/testdb` takes a session advisory lock so concurrently running package test binaries do not drop each other's schema. A missing database fails tests instead of skipping. CI provides the database as a GitHub Actions service container. E2E uses Playwright against the Compose stack.

**Consequences.**
- Positive: race-detector runs exercise real locking and constraints; CI cannot silently pass without Postgres.
- Negative: tests require a running Postgres; each test drops and recreates tables, so they cannot run in parallel within one database; tests are slower (~15s total with race detector).
