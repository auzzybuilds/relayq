SHELL := /bin/bash
.DEFAULT_GOAL := help

TEST_DB_URL ?= postgres://relayq:relayq@127.0.0.1:5432/relayq_test?sslmode=disable
DB_URL ?= postgres://relayq:relayq@127.0.0.1:5432/relayq?sslmode=disable
WEB_URL ?= http://127.0.0.1:5173
JOBS ?= 3000

.PHONY: help
help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

.PHONY: build
build: build-go build-web ## Build Go binaries and the web bundle

.PHONY: build-go
build-go: ## Compile all Go binaries into bin/
	mkdir -p bin
	go build -o bin/relayq-api ./cmd/relayq
	go build -o bin/relayq-worker ./cmd/worker
	go build -o bin/relayq-loadgen ./cmd/loadgen

.PHONY: build-web
build-web: ## Build the React dashboard
	cd web && npm run build

.PHONY: lint
lint: ## gofmt check, go vet and TypeScript typecheck
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)
	go vet ./...
	cd web && npm run typecheck

.PHONY: test
test: test-go test-web ## Run Go tests (race) and frontend tests

.PHONY: test-go
test-go: ## Run Go tests with the race detector against Postgres
	RELAYQ_TEST_DATABASE_URL="$(TEST_DB_URL)" go test -race -count=1 -cover ./...

.PHONY: test-web
test-web: ## Run frontend unit tests
	cd web && npm test

.PHONY: up
up: ## Start Postgres, API, worker and web with Docker Compose
	docker compose up -d --build

.PHONY: down
down: ## Stop the compose stack and remove volumes
	docker compose down -v

.PHONY: logs
logs: ## Follow compose logs
	docker compose logs -f --tail=100

.PHONY: e2e
e2e: ## Run the Playwright test against RELAYQ_WEB_URL (default http://localhost:3000)
	cd web && RELAYQ_WEB_URL="$${RELAYQ_WEB_URL:-http://localhost:3000}" npx playwright test

.PHONY: bench
bench: ## Run the local 1/4/16-worker benchmark (needs Postgres and an API on :8080)
	RELAYQ_API_URL="$${RELAYQ_API_URL:-http://127.0.0.1:8080}" RELAYQ_DATABASE_URL="$(DB_URL)" ./scripts/bench.sh $(JOBS)

.PHONY: migrate
migrate: build-go ## Apply migrations by starting the API once and stopping it
	RELAYQ_DATABASE_URL="$(DB_URL)" RELAYQ_HTTP_ADDR=127.0.0.1:18080 timeout 5 ./bin/relayq-api || true

.PHONY: clean
clean: ## Remove build output
	rm -rf bin web/dist web/test-results web/playwright-report
