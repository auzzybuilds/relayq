# Proof of engineering skills

This page maps the skills a $100k+ full-stack backend role asks for to the concrete code, tests and recorded command output in this repository. Every command below was run on the final code on 2026-12-18 (local stack: Go 1.24.6, Node 24, PostgreSQL 16.2).

## Skill-to-evidence map

| Skill | Where it lives | How it is proven |
| --- | --- | --- |
| Go service design and REST API design | `cmd/relayq/main.go`, `internal/api/server.go`, `internal/api/handlers.go` | Typed request/response handling, strict JSON decoding, consistent error envelope with codes, validation bounds, pagination, request IDs, CORS allow-list, panic recovery, test coverage 84.1% |
| PostgreSQL concurrency and transaction design | `internal/migrate/migrations/0001_init.sql`, `internal/store/claim.go`, `internal/store/jobs.go` | `FOR UPDATE SKIP LOCKED` claim + reclaim transaction, conditional UPDATE fencing, partial unique indexes, dependency unlock in completion transaction, recursive CTE cascade |
| Distributed systems correctness | `internal/worker/runner.go`, `internal/store/claim.go`, `internal/retry/backoff.go` | Lease + heartbeat + reclaim, attempt fencing, at-least-once semantics, exponential backoff with jitter, graceful shutdown release, panic recovery, 16-slot stress test |
| Real integration and concurrency testing | `internal/store/store_test.go`, `internal/worker/runner_test.go`, `internal/testdb/testdb.go`, `.github/workflows/ci.yml` | 41 Go tests run with `-race` against real Postgres; concurrent enqueue/claims; crash recovery; CI Postgres service container |
| React + TypeScript product engineering | `web/src/App.tsx`, `web/src/pages/*.tsx`, `web/src/components/*.tsx`, `web/src/hooks/usePolling.ts`, `web/src/api.ts` | Five routed views, typed API client, polling hook, URL-driven filters, optimistic-free action flows, accessible labels/roles, light/dark themes, responsive CSS, 32 Vitest/RTL tests, strict `tsc --noEmit` |
| End-to-end delivery across the stack | `web/e2e/relayq.spec.ts`, `docker-compose.yml`, `web/nginx.conf` | Playwright drives the real UI → nginx proxy → Go API → worker → Postgres, including UI enqueue, API-created dead-letter job, UI requeue, UI cancel |
| Operability | `internal/metrics/metrics.go`, `internal/logging/logging.go`, `internal/config/config.go`, `cmd/relayq/main.go`, `cmd/worker/main.go` | `/healthz`, `/readyz`, Prometheus `/metrics` (counter, histogram, DB gauge collector), JSON logs, env config with validation, graceful HTTP + worker shutdown |
| Docker and local developer experience | `Dockerfile`, `web/Dockerfile`, `docker-compose.yml`, `Makefile`, `scripts/bench.sh` | Multi-stage non-root images, healthchecked compose stack (Postgres → API → worker + web), Make targets, reproducible benchmark driver |
| Load testing and performance analysis | `cmd/loadgen/main.go`, `scripts/bench.sh`, `bench-results/workers-{1,4,16}.json` | Real HTTP enqueue benchmark, 1/4/16 worker drain benchmark, pickup latency percentiles from Postgres, RSS sampling, honest analysis of the 16-worker regression |
| CI/CD | `.github/workflows/ci.yml` | Four jobs: Go (gofmt, vet, race tests, coverage, build), Web (typecheck, tests, build), Compose Playwright e2e, benchmark smoke; badges in README |

## 1. Backend correctness and concurrency

Key tests (all in `internal/store/store_test.go` and `internal/worker/runner_test.go`):

- `TestConcurrentClaimsNoDoubleProcessing` — 200 jobs, 8 goroutines claiming and completing concurrently; asserts 200 distinct jobs and exactly one claim per job.
- `TestConcurrentRunnersNoDoubleProcessing` — 4 runners × 4 slots (16 slot goroutines), 200 jobs, 1ms handler; asserts every job executes exactly once and has one succeeded attempt.
- `TestLeaseExpiryReclaimAndFencing` — worker A claims with a 120ms lease and stops heartbeating; worker B reclaims after expiry; stale `Complete` and `Fail` from A return `ErrLeaseLost`; attempt 1 is `lost`, attempt 2 is `running`.
- `TestLeaseExpiryOnFinalAttemptDeadLetters`, `TestHeartbeatExtendsLease`, `TestReleasePutsJobBackWithoutConsumingAttempt`.
- `TestRunnerRetriesFlakyJobWithBackoff` — flaky handler fails attempts 1 and 2, succeeds on 3; checks attempt statuses/errors and that backoff elapsed before completion.
- `TestRunnerDeadLetterThenManualRetrySucceeds` — max_attempts=1 → `dead`; API-style retry grants attempt 2 and completes.
- `TestRunnerReclaimsJobFromCrashedWorker` — simulated crashed worker lease expires; a real runner reclaims and completes on attempt 2 while attempt 1 is marked `lost`.
- `TestRunnerTimeoutAndCancellation` — 100ms timeout dead-letters a 400ms handler; cancelling a running job ends `cancelled` with a `cancelled` attempt.
- `TestRunnerGracefulShutdown` — short job finishes during shutdown; job longer than `ShutdownTimeout` is released with `attempt` restored to 0 and attempt row `lost`.
- `TestRunnerUnknownKindAndPanicBecomeDead`, `TestWorkflowDependencies`, `TestWorkflowFailureCancelsDependents`, `TestWorkflowValidation`, `TestUniqueKeyConcurrentEnqueue` (16 goroutines → 1 created, 15 conflicts).

Real command output (`go test -race -count=1 -coverprofile=coverage.out ./...`):

```
ok  github.com/verkstaddev/relayq/internal/api      1.215s  coverage: 84.1% of statements
ok  github.com/verkstaddev/relayq/internal/config   1.011s  coverage: 90.9% of statements
ok  github.com/verkstaddev/relayq/internal/retry    1.014s  coverage: 95.5% of statements
ok  github.com/verkstaddev/relayq/internal/store    4.070s  coverage: 79.6% of statements
ok  github.com/verkstaddev/relayq/internal/worker   6.381s  coverage: 79.6% of statements
total: (statements) 62.8%
```

`go vet ./...` exits 0; `gofmt -l .` prints nothing. 41 Go test functions: store 20, worker 9, api 6, config 4, retry 2. The 62.8% total includes `cmd/*` binaries, `internal/metrics`, `internal/logging`, `internal/migrate` and `internal/testdb`, which have no direct unit tests; core packages are 79.6%–95.5%.

## 2. API and validation

`internal/api/api_test.go` (6 tests) exercises the HTTP surface with a real store and Prometheus registry: health/ready/metrics scraping, queue creation/conflicts/validation, enqueue with defaults, idempotent replay (200 + `deduplicated:true`, same id), unique conflict (409 + `existing_job_id`), malformed JSON/unknown fields, get/list/filter/search/pagination, cancel/retry state conflicts, delayed job creation, dependency blocking, workflow creation and cycle rejection, workers listing, CORS preflight/deny and panic recovery.

Example real response from `POST /api/v1/jobs` against the running stack:

```json
{"deduplicated":false,"job":{"id":"cc4126ea-5f42-40b8-b36b-714499d54a0a","queue":"default","kind":"echo","payload":{"hello":"world"},"state":"queued","priority":0,"run_at":"2026-12-18T20:00:03.390142Z","attempt":0,"max_attempts":3,"timeout_ms":30000,"idempotency_key":"demo-1","created_at":"2026-12-18T20:00:03.389765Z","updated_at":"2026-12-18T20:00:03.389765Z","cancel_requested":false}}
```

## 3. Frontend

- `npm run typecheck` (`tsc --noEmit`): passes with `strict`, `noUnusedLocals`, `noUnusedParameters`.
- `npm test` (Vitest + React Testing Library):

```
 ✓ src/test/components.test.tsx (6 tests)
 ✓ src/test/api.test.ts (7 tests)
 ✓ src/test/hooks.test.tsx (5 tests)
 ✓ src/test/pages.test.tsx (14 tests)

 Test Files  4 passed (4)
      Tests  32 passed (32)
```

- `npm run build`: `✓ 56 modules transformed`, `dist/assets/index-*.js 302.78 kB │ gzip: 93.76 kB`, `dist/assets/index-*.css 11.66 kB │ gzip: 3.23 kB`.
- Screenshots in `docs/screenshots/` were captured from the running app by `web/scripts/screenshots.mjs` (overview light/dark, jobs, dead-letter job detail, queues, enqueue). They show real API data, not mockups.

## 4. End-to-end

`web/e2e/relayq.spec.ts` — one Playwright test against the real stack:

1. Loads Overview and checks live stats render.
2. Fills the Enqueue form (`sleep`, 400ms, max_attempts=1), follows the returned job link, waits for `Completed`.
3. Creates a failing `flaky` job (`fail_until_attempt=1`, `max_attempts=1`) through the API, searches for it in the Jobs page, opens it, sees `Dead-letter` and the attempt error, clicks **Requeue from dead-letter**, and waits for `Completed` with 2 attempts recorded.
4. Creates a long `sleep` job through the API, opens it, clicks **Cancel running job**, waits for `Cancelled`.

Local run against API + worker + Vite (`RELAYQ_WEB_URL=http://127.0.0.1:5173 npx playwright test`):

```
Running 1 test using 1 worker

  ✓  1 [chromium] › e2e/relayq.spec.ts:6:1 › operator flow: enqueue in UI, retry a dead-letter job, cancel a running job (6.2s)

  1 passed (6.7s)
```

CI runs the same test against the Docker Compose stack (`e2e` job in `.github/workflows/ci.yml`).

## 5. Operability

Real scrape output from `GET /metrics` on the running local API after the seeded demo workload:

```
relayq_jobs{queue="default",state="completed"} 7
relayq_jobs{queue="emails",state="completed"} 14
relayq_jobs{queue="emails",state="scheduled"} 1
relayq_jobs{queue="reports",state="cancelled"} 2
relayq_jobs{queue="reports",state="dead"} 1
relayq_jobs_enqueued_total{queue="default"} 7
relayq_jobs_enqueued_total{queue="emails"} 15
relayq_jobs_enqueued_total{queue="reports"} 3
relayq_workers_active 1
```

Config validation is covered by `internal/config/config_test.go` (4 tests: defaults, overrides, 12 invalid-value cases, role-specific worker concurrency check). Docker images run as non-root (`USER relayq` in `Dockerfile`, `nginx-unprivileged` in `web/Dockerfile`); compose healthchecks use `/readyz` and `pg_isready`.

## 6. Benchmarks (measured, not estimated)

From `scripts/bench.sh 3000` on 2026-12-18 (2 vCPU VM, Postgres 16.2 on the same host with `fsync=off`, `synchronous_commit=off`, `full_page_writes=off`; API + loadgen + workers on the same host; 3000 echo jobs per worker count; JSON in `bench-results/`):

| Workers | Enqueue/sec | Process/sec | Pickup p50 / p95 / p99 (ms) | Worker RSS peak | Loadgen RSS peak |
| --- | --- | --- | --- | --- | --- |
| 1 | 3066.3 | 795.0 | 2081.10 / 3545.90 / 3747.57 | 17.9 MB | 17.1 MB |
| 4 | 2762.9 | 1449.6 | 1545.65 / 2026.29 / 2106.87 | 70.9 MB | 17.0 MB |
| 16 | 3025.4 | 1382.2 | 1601.67 / 2176.74 / 2210.87 | 232.8 MB | 17.1 MB |

Interpretation recorded in the README: 4 workers give 1.82× the throughput of 1 worker for +53 MB RSS; 16 workers do not improve on 4 because the 2-vCPU host saturates (median execution time grows from 0.46ms to 4.85ms). These are capacity observations from a small shared VM, not a claim about production hardware or durable Postgres settings.

## 7. What this repository does not prove

- Production operation at real scale (multi-node Postgres, durable fsync, long soak tests, failure injection at the network level).
- Security hardening: there is no authentication, authorization, secret management or rate limiting.
- Advanced workflow features (timers, signals, compensation, visual builder).
- Mobile-native or design-system work; the frontend is a focused operator console.
