package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auzzybuilds/relayq/internal/metrics"
	"github.com/auzzybuilds/relayq/internal/store"
	"github.com/auzzybuilds/relayq/internal/testdb"
	"github.com/google/uuid"
)

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func startRunner(t *testing.T, st *store.Store, opts ...func(*Runner)) (*Runner, func()) {
	t.Helper()
	r := &Runner{
		Store:             st,
		Log:               discardLog(),
		Metrics:           metrics.New(),
		WorkerID:          "test-" + uuid.NewString()[:8],
		Hostname:          "test-host",
		Concurrency:       2,
		Lease:             2 * time.Second,
		HeartbeatInterval: 40 * time.Millisecond,
		PollInterval:      15 * time.Millisecond,
		ShutdownTimeout:   2 * time.Second,
		RetryBase:         20 * time.Millisecond,
		RetryMax:          80 * time.Millisecond,
		Handlers:          DefaultHandlers(),
	}
	for _, o := range opts {
		o(r)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := r.Run(ctx); err != nil {
			t.Errorf("runner exited with error: %v", err)
		}
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Errorf("runner %s did not stop in time", r.WorkerID)
			}
		})
	}
	t.Cleanup(stop)
	return r, stop
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func getJob(t *testing.T, st *store.Store, id uuid.UUID) *store.JobDetail {
	t.Helper()
	d, err := st.GetJob(context.Background(), id.String())
	if err != nil {
		t.Fatalf("get job %s: %v", id, err)
	}
	return d
}

func waitState(t *testing.T, st *store.Store, id uuid.UUID, state string, timeout time.Duration) *store.JobDetail {
	t.Helper()
	var d *store.JobDetail
	waitFor(t, timeout, fmt.Sprintf("job %s to reach %s", id, state), func() bool {
		d = getJob(t, st, id)
		return d.State == state
	})
	return d
}

func TestRunnerProcessesJobsAndRecordsAttempts(t *testing.T) {
	st := store.New(testdb.Open(t), nil)
	ctx := context.Background()
	const n = 20
	ids := make([]uuid.UUID, 0, n)
	for i := 0; i < n; i++ {
		job, _, err := st.Enqueue(ctx, store.EnqueueParams{Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i))})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, job.ID)
	}
	r, stop := startRunner(t, st, func(r *Runner) { r.Concurrency = 4 })
	waitFor(t, 10*time.Second, "all jobs to complete", func() bool {
		return getJob(t, st, ids[n-1]).State == store.StateCompleted
	})
	for _, id := range ids {
		d := getJob(t, st, id)
		if d.State != store.StateCompleted || d.Result == nil || d.FinishedAt == nil {
			t.Fatalf("job %s not completed correctly: %+v", id, d.Job)
		}
		if len(d.Attempts) != 1 || d.Attempts[0].Status != "succeeded" || d.Attempts[0].WorkerID != r.WorkerID {
			t.Fatalf("job %s attempts: %+v", id, d.Attempts)
		}
		if d.Attempts[0].DurationMS == nil || d.Attempts[0].FinishedAt == nil {
			t.Fatalf("attempt timings missing: %+v", d.Attempts[0])
		}
	}
	workers, err := st.ListWorkers(ctx, time.Minute)
	if err != nil || len(workers) != 1 || !workers[0].Active {
		t.Fatalf("worker should be listed active: %+v %v", workers, err)
	}
	stop()
	workers, _ = st.ListWorkers(ctx, time.Minute)
	if len(workers) != 1 || workers[0].Active || workers[0].StoppedAt == nil {
		t.Fatalf("worker should be stopped after shutdown: %+v", workers)
	}
}

func TestRunnerRetriesFlakyJobWithBackoff(t *testing.T) {
	st := store.New(testdb.Open(t), nil)
	ctx := context.Background()
	job, _, err := st.Enqueue(ctx, store.EnqueueParams{
		Kind:        "flaky",
		Payload:     json.RawMessage(`{"fail_until_attempt":2}`),
		MaxAttempts: intPtr(3),
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	startRunner(t, st, func(r *Runner) { r.RetryBase = 40 * time.Millisecond; r.RetryMax = 100 * time.Millisecond })
	d := waitState(t, st, job.ID, store.StateCompleted, 10*time.Second)
	elapsed := time.Since(start)
	if elapsed < 80*time.Millisecond {
		t.Fatalf("expected backoff between attempts, completed in %s", elapsed)
	}
	if d.Attempt != 3 || d.LastError != nil {
		t.Fatalf("expected success on attempt 3 with no error: %+v", d.Job)
	}
	if len(d.Attempts) != 3 {
		t.Fatalf("expected 3 attempts, got %d", len(d.Attempts))
	}
	for i, want := range []string{"failed", "failed", "succeeded"} {
		if d.Attempts[i].Status != want || d.Attempts[i].Attempt != i+1 {
			t.Fatalf("attempt %d: got %+v, want status %s", i+1, d.Attempts[i], want)
		}
	}
	if d.Attempts[0].Error == nil || !strings.Contains(*d.Attempts[0].Error, "simulated failure on attempt 1") {
		t.Fatalf("attempt 1 error: %+v", d.Attempts[0].Error)
	}
	if string(d.Result) != `{"ok": true, "attempt": 3}` && string(d.Result) != `{"ok":true,"attempt":3}` {
		t.Fatalf("unexpected result: %s", d.Result)
	}
}

func TestRunnerDeadLetterThenManualRetrySucceeds(t *testing.T) {
	st := store.New(testdb.Open(t), nil)
	ctx := context.Background()
	job, _, err := st.Enqueue(ctx, store.EnqueueParams{
		Kind:        "flaky",
		Payload:     json.RawMessage(`{"fail_until_attempt":1}`),
		MaxAttempts: intPtr(1),
	})
	if err != nil {
		t.Fatal(err)
	}
	startRunner(t, st)
	d := waitState(t, st, job.ID, store.StateDead, 10*time.Second)
	if d.Attempt != 1 || d.LastError == nil || len(d.Attempts) != 1 || d.Attempts[0].Status != "failed" {
		t.Fatalf("expected dead job after 1 failed attempt: %+v attempts=%+v", d.Job, d.Attempts)
	}
	// Manual retry from the operator/API: keeps attempt 1, grants attempt 2.
	if _, err := st.RetryJob(ctx, job.ID.String()); err != nil {
		t.Fatalf("retry dead job: %v", err)
	}
	d = waitState(t, st, job.ID, store.StateCompleted, 10*time.Second)
	if d.Attempt != 2 || d.MaxAttempts != 2 || len(d.Attempts) != 2 {
		t.Fatalf("expected completion on manual attempt 2: %+v attempts=%+v", d.Job, d.Attempts)
	}
	if d.Attempts[1].Status != "succeeded" {
		t.Fatalf("second attempt should succeed: %+v", d.Attempts[1])
	}
}

func TestRunnerTimeoutAndCancellation(t *testing.T) {
	st := store.New(testdb.Open(t), nil)
	ctx := context.Background()

	// Timeout: handler sleeps longer than timeout_ms, job consumes its only attempt.
	slow, _, err := st.Enqueue(ctx, store.EnqueueParams{
		Kind: "sleep", Payload: json.RawMessage(`{"ms":400}`), TimeoutMS: intPtr(100), MaxAttempts: intPtr(1),
	})
	if err != nil {
		t.Fatal(err)
	}
	startRunner(t, st, func(r *Runner) { r.Concurrency = 4 })
	d := waitState(t, st, slow.ID, store.StateDead, 10*time.Second)
	if d.LastError == nil || !strings.Contains(*d.LastError, "timed out after 100ms") {
		t.Fatalf("expected timeout error, got %v", d.LastError)
	}
	if len(d.Attempts) != 1 || d.Attempts[0].Status != "failed" || d.Attempts[0].DurationMS == nil || *d.Attempts[0].DurationMS < 90 {
		t.Fatalf("timeout attempt record: %+v", d.Attempts)
	}

	// Cancellation: a long-running job is cancelled by the operator.
	long, _, err := st.Enqueue(ctx, store.EnqueueParams{
		Kind: "sleep", Payload: json.RawMessage(`{"ms":5000}`), TimeoutMS: intPtr(10000),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, st, long.ID, store.StateRunning, 5*time.Second)
	start := time.Now()
	if _, err := st.CancelJob(ctx, long.ID.String()); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	d = waitState(t, st, long.ID, store.StateCancelled, 5*time.Second)
	if time.Since(start) > 2*time.Second {
		t.Fatalf("cancellation took too long: %s", time.Since(start))
	}
	if len(d.Attempts) != 1 || d.Attempts[0].Status != "cancelled" || d.LastError == nil || !strings.Contains(*d.LastError, "cancelled") {
		t.Fatalf("cancelled job record: %+v attempts=%+v", d.Job, d.Attempts)
	}
}

func TestRunnerReclaimsJobFromCrashedWorker(t *testing.T) {
	st := store.New(testdb.Open(t), nil)
	ctx := context.Background()
	job, _, err := st.Enqueue(ctx, store.EnqueueParams{Payload: json.RawMessage(`{"from":"crash-test"}`)})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a worker that claimed the job and then crashed: lease expires with no heartbeat.
	crashed, _, err := st.Claim(ctx, "crashed-worker", 120*time.Millisecond)
	if err != nil || crashed == nil || crashed.ID != job.ID {
		t.Fatalf("simulated claim: %+v %v", crashed, err)
	}
	// A healthy worker starts after the lease has expired.
	time.Sleep(170 * time.Millisecond)
	startRunner(t, st, func(r *Runner) {
		r.Concurrency = 2
		r.Lease = 500 * time.Millisecond
		r.HeartbeatInterval = 100 * time.Millisecond
		r.RetryBase = 30 * time.Millisecond
		r.RetryMax = 60 * time.Millisecond
	})
	d := waitState(t, st, job.ID, store.StateCompleted, 10*time.Second)
	if d.Attempt != 2 {
		t.Fatalf("expected attempt 2 after reclaim, got %d", d.Attempt)
	}
	if len(d.Attempts) != 2 {
		t.Fatalf("expected 2 attempts, got %+v", d.Attempts)
	}
	if d.Attempts[0].Status != "lost" || d.Attempts[0].Error == nil || !strings.Contains(*d.Attempts[0].Error, "expired") {
		t.Fatalf("first attempt should be marked lost: %+v", d.Attempts[0])
	}
	if d.Attempts[1].Status != "succeeded" {
		t.Fatalf("second attempt should succeed: %+v", d.Attempts[1])
	}
	if d.LeasedBy != nil || d.LeaseExpiresAt != nil {
		t.Fatalf("lease should be clear after completion: %+v", d.Job)
	}
}

func TestRunnerGracefulShutdown(t *testing.T) {
	st := store.New(testdb.Open(t), nil)
	ctx := context.Background()

	// Part 1: shutdown waits for a short running job and lets it complete.
	short, _, err := st.Enqueue(ctx, store.EnqueueParams{Kind: "sleep", Payload: json.RawMessage(`{"ms":300}`), TimeoutMS: intPtr(5000)})
	if err != nil {
		t.Fatal(err)
	}
	_, stop := startRunner(t, st, func(r *Runner) { r.ShutdownTimeout = 2 * time.Second })
	waitState(t, st, short.ID, store.StateRunning, 5*time.Second)
	stop()
	d := getJob(t, st, short.ID)
	if d.State != store.StateCompleted {
		t.Fatalf("graceful shutdown should let the running job complete, got %s", d.State)
	}

	// Part 2: when the job outlives ShutdownTimeout it is interrupted and
	// requeued without consuming an attempt.
	long, _, err := st.Enqueue(ctx, store.EnqueueParams{Kind: "sleep", Payload: json.RawMessage(`{"ms":5000}`), TimeoutMS: intPtr(10000), MaxAttempts: intPtr(1)})
	if err != nil {
		t.Fatal(err)
	}
	_, stop2 := startRunner(t, st, func(r *Runner) { r.ShutdownTimeout = 80 * time.Millisecond })
	waitState(t, st, long.ID, store.StateRunning, 5*time.Second)
	stop2()
	d = getJob(t, st, long.ID)
	if d.State != store.StateQueued || d.Attempt != 0 || d.LeasedBy != nil {
		t.Fatalf("interrupted job should be queued again without attempt consumed: %+v", d.Job)
	}
	if d.LastError == nil || !strings.Contains(*d.LastError, "shut down") {
		t.Fatalf("expected shutdown marker in last_error, got %v", d.LastError)
	}
	if len(d.Attempts) != 1 || d.Attempts[0].Status != "lost" {
		t.Fatalf("interrupted attempt should be lost: %+v", d.Attempts)
	}
}

func TestConcurrentRunnersNoDoubleProcessing(t *testing.T) {
	st := store.New(testdb.Open(t), nil)
	ctx := context.Background()
	const jobCount = 200
	const runners = 4
	const concurrency = 4

	var mu sync.Mutex
	executions := map[uuid.UUID]int{}
	handlers := Registry{
		"echo": func(_ context.Context, job *store.Job) (json.RawMessage, error) {
			mu.Lock()
			executions[job.ID]++
			mu.Unlock()
			time.Sleep(time.Millisecond)
			return json.RawMessage(`{"ok":true}`), nil
		},
	}
	ids := make([]uuid.UUID, 0, jobCount)
	for i := 0; i < jobCount; i++ {
		job, _, err := st.Enqueue(ctx, store.EnqueueParams{Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i))})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, job.ID)
	}
	var stops []func()
	for i := 0; i < runners; i++ {
		_, stop := startRunner(t, st, func(r *Runner) {
			r.Concurrency = concurrency
			r.Handlers = handlers
			r.PollInterval = 5 * time.Millisecond
			r.Lease = 5 * time.Second
		})
		stops = append(stops, stop)
	}
	waitFor(t, 20*time.Second, "all 200 jobs to complete", func() bool {
		sts, err := st.Stats(ctx)
		if err != nil {
			return false
		}
		return sts.Totals[store.StateCompleted] == jobCount
	})
	for _, stop := range stops {
		stop()
	}
	mu.Lock()
	defer mu.Unlock()
	if len(executions) != jobCount {
		t.Fatalf("expected %d distinct jobs executed, got %d", jobCount, len(executions))
	}
	for id, n := range executions {
		if n != 1 {
			t.Fatalf("job %s executed %d times (double processing)", id, n)
		}
	}
	// Every job must have exactly one succeeded attempt and zero retries.
	for _, id := range ids {
		d := getJob(t, st, id)
		if d.Attempt != 1 || len(d.Attempts) != 1 || d.Attempts[0].Status != "succeeded" {
			t.Fatalf("job %s attempt history: %+v", id, d.Attempts)
		}
	}
}

func TestRunnerUnknownKindAndPanicBecomeDead(t *testing.T) {
	st := store.New(testdb.Open(t), nil)
	ctx := context.Background()
	unknown, _, _ := st.Enqueue(ctx, store.EnqueueParams{Kind: "does_not_exist", MaxAttempts: intPtr(1)})
	panicky, _, _ := st.Enqueue(ctx, store.EnqueueParams{Kind: "panic", MaxAttempts: intPtr(1)})
	handlers := DefaultHandlers()
	handlers["panic"] = func(context.Context, *store.Job) (json.RawMessage, error) {
		panic("boom")
	}
	startRunner(t, st, func(r *Runner) { r.Handlers = handlers })
	d := waitState(t, st, unknown.ID, store.StateDead, 10*time.Second)
	if d.LastError == nil || !strings.Contains(*d.LastError, "unknown job kind") {
		t.Fatalf("unknown kind error: %v", d.LastError)
	}
	d = waitState(t, st, panicky.ID, store.StateDead, 10*time.Second)
	if d.LastError == nil || !strings.Contains(*d.LastError, "handler panic: boom") {
		t.Fatalf("panic error: %v", d.LastError)
	}
}

func intPtr(i int) *int { return &i }
