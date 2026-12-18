#!/usr/bin/env bash
# Repeatable local benchmark for relayq.
#
# For each worker count (1, 4, 16) it runs two phases so that enqueue speed and
# processing speed are measured separately:
#   1. Enqueue: the loadgen pushes JOBS jobs through the HTTP API into a fresh
#      queue while no benchmark worker is running. This measures enqueue/sec.
#   2. Drain: as soon as enqueue finishes (ready-file), the worker processes are
#      started and the loadgen waits for the backlog to drain. This measures
#      process/sec, pickup latency (created_at -> first attempt started_at) and
#      worker RSS while draining a full backlog.
#
# Requirements: Postgres running (see docker compose up -d postgres), the API
# running on RELAYQ_API_URL, Go installed, and the queue database migrated
# (the API does that automatically).
set -euo pipefail

JOBS="${1:-3000}"
API="${RELAYQ_API_URL:-http://127.0.0.1:8080}"
DB="${RELAYQ_DATABASE_URL:-postgres://relayq:relayq@127.0.0.1:5432/relayq?sslmode=disable}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/bin"
OUT="$ROOT/bench-results"
mkdir -p "$BIN" "$OUT"

echo "building api, worker and loadgen"
(cd "$ROOT" && go build -o "$BIN/relayq-api" ./cmd/relayq && go build -o "$BIN/relayq-worker" ./cmd/worker && go build -o "$BIN/relayq-loadgen" ./cmd/loadgen)

if ! curl -fsS "$API/readyz" >/dev/null 2>&1; then
  echo "relayq API is not ready at $API" >&2
  echo "start it first, for example: RELAYQ_DATABASE_URL='$DB' RELAYQ_LOG_LEVEL=warn ./bin/relayq-api &" >&2
  exit 1
fi

for workers in 1 4 16; do
  ready="$OUT/.ready-${workers}"
  pidsfile="$OUT/.pids-${workers}"
  rm -f "$ready" "$pidsfile"
  : > "$pidsfile"

  "$BIN/relayq-loadgen" \
    -api "$API" \
    -database-url "$DB" \
    -jobs "$JOBS" \
    -enqueue-concurrency 32 \
    -label "workers=${workers}" \
    -worker-slots "$workers" \
    -rss-pid-file "$pidsfile" \
    -ready-file "$ready" \
    -json > "$OUT/workers-${workers}.json" &
  lg_pid=$!

  # Wait for the enqueue phase to finish (or the loadgen to fail early).
  for _ in $(seq 1 1200); do
    [ -f "$ready" ] && break
    if ! kill -0 "$lg_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done

  pids=()
  if [ -f "$ready" ]; then
    for i in $(seq 1 "$workers"); do
      RELAYQ_DATABASE_URL="$DB" \
      RELAYQ_WORKER_ID="bench-w${workers}-${i}" \
      RELAYQ_WORKER_CONCURRENCY=1 \
      RELAYQ_POLL_INTERVAL=20ms \
      RELAYQ_HEARTBEAT_INTERVAL=5s \
      RELAYQ_RETRY_BASE=1s \
      RELAYQ_LOG_LEVEL=error \
        "$BIN/relayq-worker" >>"$OUT/worker.log" 2>&1 &
      pids+=($!)
      echo "$!" >> "$pidsfile"
    done
  fi

  wait "$lg_pid"
  cat "$OUT/workers-${workers}.json"

  for p in "${pids[@]:-}"; do
    kill -TERM "$p" 2>/dev/null || true
  done
  for p in "${pids[@]:-}"; do
    wait "$p" 2>/dev/null || true
  done
  rm -f "$ready" "$pidsfile"
  sleep 1
done
echo "benchmark results saved in $OUT"
