package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/verkstaddev/relayq/internal/migrate"
	"github.com/verkstaddev/relayq/internal/testdb"
	"github.com/google/uuid"
)

// testStore opens the real Postgres test database through testdb, which
// resets the schema and applies all migrations. It fails (not skips) when the
// database is missing so CI cannot silently pass without Postgres.
func testStore(t *testing.T) *Store {
	t.Helper()
	return New(testdb.Open(t), nil)
}

func mustQueue(t *testing.T, s *Store, name string) {
	t.Helper()
	if _, err := s.EnsureQueue(context.Background(), name, 3); err != nil {
		t.Fatalf("ensure queue %s: %v", name, err)
	}
}

func strp(s string) *string { return &s }
func intp(i int) *int       { return &i }

func TestMigrationsAreIdempotent(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if err := migrate.Up(ctx, s.Pool(), nil); err != nil {
		t.Fatalf("second migrate run: %v", err)
	}
	var n int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("expected 1 migration row, got %d", n)
	}
	// The default queue must exist after migrations.
	if _, err := s.GetQueue(ctx, "default"); err != nil {
		t.Fatalf("default queue missing: %v", err)
	}
}

func TestQueueOperations(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	q, err := s.CreateQueue(ctx, "emails", "outbound email", 5)
	if err != nil {
		t.Fatalf("create queue: %v", err)
	}
	if q.Name != "emails" || q.DefaultMaxAttempts != 5 {
		t.Fatalf("unexpected queue: %+v", q)
	}
	if _, err := s.CreateQueue(ctx, "emails", "", 3); err == nil {
		t.Fatal("duplicate queue should fail")
	}
	got, err := s.GetQueue(ctx, "emails")
	if err != nil || got.Description != "outbound email" {
		t.Fatalf("get queue: %+v, %v", got, err)
	}
	if _, err := s.GetQueue(ctx, "missing"); err == nil {
		t.Fatal("missing queue should fail")
	} else if !isNotFound(err) {
		t.Fatalf("expected not found, got %v", err)
	}
	queues, err := s.ListQueues(ctx)
	if err != nil || len(queues) != 2 {
		t.Fatalf("list queues: %d, %v", len(queues), err)
	}
}

func isNotFound(err error) bool {
	return errors.Is(err, ErrNotFound)
}

func TestEnqueueDefaultsAndIdempotency(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	job, dedup, err := s.Enqueue(ctx, EnqueueParams{Payload: json.RawMessage(`{"x":1}`)})
	if err != nil || dedup {
		t.Fatalf("enqueue: %v dedup=%v", err, dedup)
	}
	if job.Queue != "default" || job.Kind != "echo" || job.State != StateQueued || job.MaxAttempts != 3 || job.TimeoutMS != 30000 {
		t.Fatalf("unexpected defaults: %+v", job)
	}
	if job.Attempt != 0 || job.ID == uuid.Nil {
		t.Fatalf("unexpected job fields: %+v", job)
	}

	first, dedup, err := s.Enqueue(ctx, EnqueueParams{Kind: "echo", IdempotencyKey: strp("order-1"), Payload: json.RawMessage(`{"v":1}`)})
	if err != nil || dedup {
		t.Fatalf("enqueue idempotent: %v %v", err, dedup)
	}
	second, dedup, err := s.Enqueue(ctx, EnqueueParams{Kind: "echo", IdempotencyKey: strp("order-1"), Payload: json.RawMessage(`{"v":2}`)})
	if err != nil || !dedup {
		t.Fatalf("second enqueue should deduplicate: %v dedup=%v", err, dedup)
	}
	if second.ID != first.ID {
		t.Fatalf("dedup returned different id: %s vs %s", second.ID, first.ID)
	}
	var firstPayload, secondPayload map[string]int
	_ = json.Unmarshal(first.Payload, &firstPayload)
	_ = json.Unmarshal(second.Payload, &secondPayload)
	if firstPayload["v"] != 1 || secondPayload["v"] != 1 {
		t.Fatalf("dedup must return the original job payload, got %s", second.Payload)
	}

	// Idempotency holds even after the job reaches a terminal state.
	claimed, _, err := s.Claim(ctx, "w1", time.Second)
	if err != nil || claimed == nil {
		t.Fatalf("claim: %v %v", claimed, err)
	}
	if err := s.Complete(ctx, claimed.ID, claimed.Attempt, "w1", json.RawMessage(`{"done":true}`)); err != nil {
		t.Fatalf("complete: %v", err)
	}
	third, dedup, err := s.Enqueue(ctx, EnqueueParams{IdempotencyKey: strp("order-1")})
	if err != nil || !dedup || third.ID != first.ID {
		t.Fatalf("idempotency after completion: %v dedup=%v id=%s", err, dedup, third.ID)
	}
}

func TestEnqueueValidationAndErrors(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if _, _, err := s.Enqueue(ctx, EnqueueParams{Queue: "nope"}); err == nil || !isNotFound(err) {
		t.Fatalf("expected queue not found, got %v", err)
	}
	cases := []EnqueueParams{
		{Payload: json.RawMessage(`not-json`)},
		{Priority: 5000},
		{DelayMS: -1},
		{DelayMS: 10, RunAt: ptrTime(time.Now())},
		{MaxAttempts: intp(0)},
		{TimeoutMS: intp(10)},
	}
	for i, c := range cases {
		if _, _, err := s.Enqueue(ctx, c); err == nil {
			t.Fatalf("case %d: expected validation error", i)
		}
	}
	if _, _, err := s.Enqueue(ctx, EnqueueParams{DependsOn: []uuid.UUID{uuid.New()}}); err == nil {
		t.Fatal("dependency on missing job should fail")
	}
}

func ptrTime(t time.Time) *time.Time { return &t }

func TestUniqueKeyBlocksOnlyActiveJobs(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	j1, dedup, err := s.Enqueue(ctx, EnqueueParams{UniqueKey: strp("report:2026-12-18")})
	if err != nil || dedup {
		t.Fatalf("enqueue unique: %v", err)
	}
	_, _, err = s.Enqueue(ctx, EnqueueParams{UniqueKey: strp("report:2026-12-18")})
	ue, ok := err.(*UniqueConflictError)
	if !ok {
		t.Fatalf("expected UniqueConflictError, got %v", err)
	}
	if ue.ExistingID != j1.ID {
		t.Fatalf("conflict should point at %s, got %s", j1.ID, ue.ExistingID)
	}
	// Cancelling the active job releases the unique key.
	if _, err := s.CancelJob(ctx, j1.ID.String()); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	j2, _, err := s.Enqueue(ctx, EnqueueParams{UniqueKey: strp("report:2026-12-18")})
	if err != nil {
		t.Fatalf("enqueue after cancel: %v", err)
	}
	if j2.ID == j1.ID {
		t.Fatal("expected a new job after the old one became terminal")
	}
}

func TestUniqueKeyConcurrentEnqueue(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	var mu sync.Mutex
	created, conflicts := 0, 0
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := s.Enqueue(ctx, EnqueueParams{UniqueKey: strp("singleton")})
			mu.Lock()
			defer mu.Unlock()
			switch e := err.(type) {
			case nil:
				created++
			case *UniqueConflictError:
				conflicts++
			default:
				t.Errorf("unexpected error: %v", e)
			}
		}()
	}
	wg.Wait()
	if created != 1 || conflicts != 15 {
		t.Fatalf("expected 1 created and 15 conflicts, got %d and %d", created, conflicts)
	}
}

func TestPriorityAndFIFOClaimOrder(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	mustQueue(t, s, "orders")
	for _, p := range []struct {
		prio int
		name string
	}{{-1, "low"}, {10, "highest"}, {5, "mid"}, {0, "normal"}} {
		if _, _, err := s.Enqueue(ctx, EnqueueParams{Queue: "orders", Priority: p.prio, Kind: p.name}); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"highest", "mid", "normal", "low"}
	for i, w := range want {
		job, _, err := s.Claim(ctx, "w", time.Second)
		if err != nil || job == nil {
			t.Fatalf("claim %d: %v %v", i, job, err)
		}
		if job.Kind != w {
			t.Fatalf("claim %d: want %s, got %s", i, w, job.Kind)
		}
		if job.Attempt != 1 || job.State != StateRunning || job.LeasedBy == nil || *job.LeasedBy != "w" {
			t.Fatalf("unexpected claimed job: %+v", job)
		}
	}
	job, _, err := s.Claim(ctx, "w", time.Second)
	if err != nil || job != nil {
		t.Fatalf("expected empty queue, got %v %v", job, err)
	}
}

func TestDelayedJob(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	job, _, err := s.Enqueue(ctx, EnqueueParams{DelayMS: 250})
	if err != nil {
		t.Fatal(err)
	}
	if job.State != StateScheduled {
		t.Fatalf("delayed job state = %s, want scheduled", job.State)
	}
	if time.Until(job.RunAt) < 100*time.Millisecond {
		t.Fatalf("run_at too soon: %v", job.RunAt)
	}
	claimed, _, err := s.Claim(ctx, "w", time.Second)
	if err != nil || claimed != nil {
		t.Fatalf("delayed job must not be claimable yet: %v %v", claimed, err)
	}
	time.Sleep(300 * time.Millisecond)
	claimed, _, err = s.Claim(ctx, "w", time.Second)
	if err != nil || claimed == nil || claimed.ID != job.ID {
		t.Fatalf("delayed job not claimable after run_at: %v %v", claimed, err)
	}
}

func TestRetryBackoffAndDeadLetter(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	job, _, err := s.Enqueue(ctx, EnqueueParams{MaxAttempts: intp(2)})
	if err != nil {
		t.Fatal(err)
	}
	claimed, _, err := s.Claim(ctx, "w", time.Second)
	if err != nil || claimed == nil {
		t.Fatal(err)
	}
	retryAt := time.Now().Add(150 * time.Millisecond)
	if err := s.Fail(ctx, job.ID, claimed.Attempt, "w", "boom 1", retryAt, false); err != nil {
		t.Fatalf("fail attempt 1: %v", err)
	}
	got, err := s.GetJob(ctx, job.ID.String())
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StateScheduled || got.LastError == nil || *got.LastError != "boom 1" {
		t.Fatalf("after retry schedule: %+v", got.Job)
	}
	if got.FinishedAt != nil || got.LeasedBy != nil {
		t.Fatalf("retried job should have no finish time or lease: %+v", got.Job)
	}
	if c, _, _ := s.Claim(ctx, "w", time.Second); c != nil {
		t.Fatalf("retry should respect backoff, claimed %s", c.ID)
	}
	time.Sleep(200 * time.Millisecond)
	claimed2, _, err := s.Claim(ctx, "w", time.Second)
	if err != nil || claimed2 == nil || claimed2.Attempt != 2 {
		t.Fatalf("second claim: %+v %v", claimed2, err)
	}
	if err := s.Fail(ctx, job.ID, claimed2.Attempt, "w", "boom 2", time.Now(), true); err != nil {
		t.Fatalf("fail attempt 2: %v", err)
	}
	got, err = s.GetJob(ctx, job.ID.String())
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StateDead || got.Attempt != 2 || got.FinishedAt == nil {
		t.Fatalf("expected dead job after max attempts: %+v", got.Job)
	}
	if len(got.Attempts) != 2 || got.Attempts[0].Status != "failed" || got.Attempts[1].Status != "failed" {
		t.Fatalf("attempt history: %+v", got.Attempts)
	}
	if got.Attempts[0].DurationMS == nil || got.Attempts[1].DurationMS == nil {
		t.Fatalf("attempt durations missing: %+v", got.Attempts)
	}

	// Retrying a dead job gives it one fresh attempt and keeps the counter.
	if _, err := s.RetryJob(ctx, job.ID.String()); err != nil {
		t.Fatalf("retry dead job: %v", err)
	}
	got, _ = s.GetJob(ctx, job.ID.String())
	if got.State != StateQueued || got.Attempt != 2 || got.MaxAttempts != 3 || got.FinishedAt != nil || got.LastError == nil {
		t.Fatalf("after retry: %+v", got.Job)
	}
	claimed3, _, err := s.Claim(ctx, "w", time.Second)
	if err != nil || claimed3 == nil || claimed3.Attempt != 3 {
		t.Fatalf("third claim: %+v %v", claimed3, err)
	}
	if err := s.Complete(ctx, job.ID, claimed3.Attempt, "w", json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatalf("complete: %v", err)
	}
	got, _ = s.GetJob(ctx, job.ID.String())
	if got.State != StateCompleted || string(got.Result) != `{"ok": true}` && string(got.Result) != `{"ok":true}` {
		t.Fatalf("completed job: %+v result=%s", got.Job, got.Result)
	}
	if got.LastError != nil {
		t.Fatalf("completed job should clear last_error, got %v", *got.LastError)
	}
	if got.Attempts[len(got.Attempts)-1].Status != "succeeded" {
		t.Fatalf("last attempt should be succeeded: %+v", got.Attempts)
	}
}

func TestCancelAndRetryStates(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	job, _, _ := s.Enqueue(ctx, EnqueueParams{})
	cancelled, err := s.CancelJob(ctx, job.ID.String())
	if err != nil || cancelled.State != StateCancelled || cancelled.FinishedAt == nil {
		t.Fatalf("cancel queued: %+v %v", cancelled, err)
	}
	if _, err := s.CancelJob(ctx, job.ID.String()); err != ErrInvalidState {
		t.Fatalf("cancel terminal job: want ErrInvalidState, got %v", err)
	}
	retried, err := s.RetryJob(ctx, job.ID.String())
	if err != nil || retried.State != StateQueued {
		t.Fatalf("retry cancelled: %+v %v", retried, err)
	}
	if _, err := s.RetryJob(ctx, job.ID.String()); err != ErrInvalidState {
		t.Fatalf("retry queued job: want ErrInvalidState, got %v", err)
	}
	if _, err := s.CancelJob(ctx, "not-a-uuid"); !isNotFound(err) {
		t.Fatalf("bad id should be not found: %v", err)
	}
	if _, err := s.GetJob(ctx, uuid.NewString()); !isNotFound(err) {
		t.Fatalf("missing job should be not found: %v", err)
	}

	// Finish the retried job so the next claim picks job2.
	retriedClaim, _, err := s.Claim(ctx, "w", time.Second)
	if err != nil || retriedClaim == nil || retriedClaim.ID != job.ID {
		t.Fatalf("expected to claim retried job: %+v %v", retriedClaim, err)
	}
	if err := s.Complete(ctx, job.ID, retriedClaim.Attempt, "w", json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}

	// Running job: cancel sets the flag, heartbeat sees it, worker finishes cancelled.
	job2, _, _ := s.Enqueue(ctx, EnqueueParams{})
	claimed, _, _ := s.Claim(ctx, "w", time.Second)
	if claimed == nil || claimed.ID != job2.ID {
		t.Fatal("expected to claim job2")
	}
	pending, err := s.CancelJob(ctx, job2.ID.String())
	if err != nil || pending.State != StateRunning || !pending.CancelRequested {
		t.Fatalf("cancel running should request cancellation: %+v %v", pending, err)
	}
	req, err := s.Heartbeat(ctx, job2.ID, "w", time.Second)
	if err != nil || !req {
		t.Fatalf("heartbeat should report cancel: req=%v err=%v", req, err)
	}
	if err := s.CancelRunning(ctx, job2.ID, claimed.Attempt, "w"); err != nil {
		t.Fatalf("cancel running: %v", err)
	}
	got, _ := s.GetJob(ctx, job2.ID.String())
	if got.State != StateCancelled || got.Attempts[0].Status != "cancelled" {
		t.Fatalf("cancelled running job: %+v attempts=%+v", got.Job, got.Attempts)
	}
}

func TestLeaseExpiryReclaimAndFencing(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	job, _, _ := s.Enqueue(ctx, EnqueueParams{MaxAttempts: intp(2)})

	// Worker A claims with a short lease and then "crashes" (no heartbeat).
	first, _, err := s.Claim(ctx, "worker-a", 120*time.Millisecond)
	if err != nil || first == nil {
		t.Fatalf("claim A: %v", err)
	}
	time.Sleep(200 * time.Millisecond)

	// A heartbeat after lease expiry fails and cannot resurrect the lease.
	if _, err := s.Heartbeat(ctx, job.ID, "worker-a", 120*time.Millisecond); err != ErrLeaseLost {
		t.Fatalf("heartbeat after expiry: want ErrLeaseLost, got %v", err)
	}

	// Worker B claims. The claim transaction reclaims the expired job and puts
	// it on a short backoff, so the first call may return no job.
	second, reclaimed, err := s.Claim(ctx, "worker-b", 5*time.Second)
	if err != nil {
		t.Fatalf("claim B: %v", err)
	}
	if reclaimed.Requeued != 1 {
		t.Fatalf("expected 1 reclaimed job, got %+v", reclaimed)
	}
	if second == nil {
		// Backoff is 1s for attempt 1; wait for it and claim again.
		deadline := time.Now().Add(2 * time.Second)
		for second == nil && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
			second, _, err = s.Claim(ctx, "worker-b", 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if second == nil || second.ID != job.ID || second.Attempt != 2 || *second.LeasedBy != "worker-b" {
		t.Fatalf("expected worker-b to claim attempt 2: %+v", second)
	}

	// Worker A wakes up and tries to complete; fencing rejects it.
	if err := s.Complete(ctx, job.ID, 1, "worker-a", json.RawMessage(`{}`)); err != ErrLeaseLost {
		t.Fatalf("stale complete: want ErrLeaseLost, got %v", err)
	}
	if err := s.Fail(ctx, job.ID, 1, "worker-a", "late", time.Now(), false); err != ErrLeaseLost {
		t.Fatalf("stale fail: want ErrLeaseLost, got %v", err)
	}

	got, _ := s.GetJob(ctx, job.ID.String())
	if got.State != StateRunning || got.Attempt != 2 {
		t.Fatalf("job should still be leased to worker-b: %+v", got.Job)
	}
	if len(got.Attempts) != 2 || got.Attempts[0].Status != "lost" || got.Attempts[1].Status != "running" {
		t.Fatalf("attempt history after reclaim: %+v", got.Attempts)
	}
}

func TestLeaseExpiryOnFinalAttemptDeadLetters(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	job, _, _ := s.Enqueue(ctx, EnqueueParams{MaxAttempts: intp(1)})
	if c, _, _ := s.Claim(ctx, "worker-a", 100*time.Millisecond); c == nil {
		t.Fatal("claim failed")
	}
	time.Sleep(180 * time.Millisecond)
	claimed, reclaimed, err := s.Claim(ctx, "worker-b", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if claimed != nil {
		t.Fatalf("expected no claimable job, got %s", claimed.ID)
	}
	if reclaimed.Dead != 1 {
		t.Fatalf("expected 1 dead job, got %+v", reclaimed)
	}
	got, _ := s.GetJob(ctx, job.ID.String())
	if got.State != StateDead || got.FinishedAt == nil {
		t.Fatalf("expected dead job, got %+v", got.Job)
	}
	if len(got.Attempts) != 1 || got.Attempts[0].Status != "lost" {
		t.Fatalf("expected lost attempt, got %+v", got.Attempts)
	}
}

func TestHeartbeatExtendsLease(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	job, _, _ := s.Enqueue(ctx, EnqueueParams{})
	claimed, _, err := s.Claim(ctx, "worker-a", 150*time.Millisecond)
	if err != nil || claimed == nil {
		t.Fatal(err)
	}
	time.Sleep(90 * time.Millisecond)
	if _, err := s.Heartbeat(ctx, job.ID, "worker-a", 150*time.Millisecond); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	time.Sleep(90 * time.Millisecond) // past the original expiry
	other, reclaimed, err := s.Claim(ctx, "worker-b", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if other != nil || reclaimed.Requeued+reclaimed.Dead != 0 {
		t.Fatalf("lease should still be held by worker-a: other=%v reclaimed=%+v", other, reclaimed)
	}
	if err := s.Complete(ctx, job.ID, 1, "worker-a", json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatalf("complete: %v", err)
	}
}

func TestReleasePutsJobBackWithoutConsumingAttempt(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	job, _, _ := s.Enqueue(ctx, EnqueueParams{MaxAttempts: intp(1)})
	claimed, _, _ := s.Claim(ctx, "worker-a", time.Second)
	if err := s.Release(ctx, job.ID, claimed.Attempt, "worker-a", "worker shut down during execution"); err != nil {
		t.Fatalf("release: %v", err)
	}
	got, _ := s.GetJob(ctx, job.ID.String())
	if got.State != StateQueued || got.Attempt != 0 || got.LeasedBy != nil {
		t.Fatalf("released job: %+v", got.Job)
	}
	if len(got.Attempts) != 1 || got.Attempts[0].Status != "lost" {
		t.Fatalf("released attempt: %+v", got.Attempts)
	}
	// Another worker can claim it with attempt 1 again.
	again, _, err := s.Claim(ctx, "worker-b", time.Second)
	if err != nil || again == nil || again.Attempt != 1 {
		t.Fatalf("reclaim released job: %+v %v", again, err)
	}
}

func TestWorkflowDependencies(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	res, err := s.EnqueueWorkflow(ctx, WorkflowParams{
		Name: "nightly-etl",
		Steps: []WorkflowStep{
			{Name: "extract", Kind: "echo", Payload: json.RawMessage(`{"step":"extract"}`)},
			{Name: "transform", Kind: "echo", DependsOn: []string{"extract"}},
			{Name: "load", Kind: "echo", DependsOn: []string{"transform", "report"}},
			{Name: "report", Kind: "echo", DependsOn: []string{"extract"}},
		},
	})
	if err != nil {
		t.Fatalf("workflow: %v", err)
	}
	if len(res.Jobs) != 4 || res.ID == uuid.Nil {
		t.Fatalf("unexpected workflow result: %+v", res)
	}
	byStep := map[string]*Job{}
	for _, j := range res.Jobs {
		byStep[*j.WorkflowStep] = j
		if j.WorkflowID == nil || *j.WorkflowID != res.ID {
			t.Fatalf("step %s missing workflow id", *j.WorkflowStep)
		}
	}
	if byStep["extract"].State != StateQueued {
		t.Fatalf("extract should be queued, got %s", byStep["extract"].State)
	}
	for _, name := range []string{"transform", "load", "report"} {
		if byStep[name].State != StateBlocked {
			t.Fatalf("%s should be blocked, got %s", name, byStep[name].State)
		}
	}

	// Only extract is claimable.
	claimAndComplete := func() *Job {
		t.Helper()
		j, _, err := s.Claim(ctx, "w", time.Second)
		if err != nil || j == nil {
			t.Fatalf("claim: %v %v", j, err)
		}
		if err := s.Complete(ctx, j.ID, j.Attempt, "w", json.RawMessage(`{}`)); err != nil {
			t.Fatalf("complete: %v", err)
		}
		return j
	}
	firstClaim := claimAndComplete()
	if *firstClaim.WorkflowStep != "extract" {
		t.Fatalf("first claim should be extract, got %s", *firstClaim.WorkflowStep)
	}
	// transform and report become ready; load stays blocked.
	ready := map[string]bool{}
	for i := 0; i < 2; i++ {
		j, _, err := s.Claim(ctx, "w", time.Second)
		if err != nil || j == nil {
			t.Fatalf("claim after extract: %v %v", j, err)
		}
		ready[*j.WorkflowStep] = true
		if err := s.Complete(ctx, j.ID, j.Attempt, "w", json.RawMessage(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	if !ready["transform"] || !ready["report"] {
		t.Fatalf("expected transform and report ready, got %v", ready)
	}
	last, _, err := s.Claim(ctx, "w", time.Second)
	if err != nil || last == nil || *last.WorkflowStep != "load" {
		t.Fatalf("expected load last, got %+v %v", last, err)
	}
	_ = s.Complete(ctx, last.ID, last.Attempt, "w", json.RawMessage(`{}`))
	if again, _, _ := s.Claim(ctx, "w", time.Second); again != nil {
		t.Fatalf("workflow should be drained, got %s", *again.WorkflowStep)
	}
}

func TestWorkflowFailureCancelsDependents(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	res, err := s.EnqueueWorkflow(ctx, WorkflowParams{
		Name: "failing-flow",
		Steps: []WorkflowStep{
			{Name: "a"},
			{Name: "b", DependsOn: []string{"a"}},
			{Name: "c", DependsOn: []string{"b"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	j, _, _ := s.Claim(ctx, "w", time.Second)
	if *j.WorkflowStep != "a" {
		t.Fatalf("expected step a, got %s", *j.WorkflowStep)
	}
	if err := s.Fail(ctx, j.ID, j.Attempt, "w", "nope", time.Now(), true); err != nil {
		t.Fatal(err)
	}
	for _, step := range []string{"b", "c"} {
		id := ""
		for _, wj := range res.Jobs {
			if *wj.WorkflowStep == step {
				id = wj.ID.String()
			}
		}
		got, _ := s.GetJob(ctx, id)
		if got.State != StateCancelled {
			t.Fatalf("step %s should be cancelled, got %s", step, got.State)
		}
	}
}

func TestWorkflowValidation(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	bad := []WorkflowParams{
		{Name: "empty"},
		{Name: "dup", Steps: []WorkflowStep{{Name: "a"}, {Name: "a"}}},
		{Name: "self", Steps: []WorkflowStep{{Name: "a", DependsOn: []string{"a"}}}},
		{Name: "unknown-dep", Steps: []WorkflowStep{{Name: "a", DependsOn: []string{"zzz"}}}},
		{Name: "cycle", Steps: []WorkflowStep{{Name: "a", DependsOn: []string{"b"}}, {Name: "b", DependsOn: []string{"a"}}}},
		{Name: "badkind", Steps: []WorkflowStep{{Name: "a", Payload: json.RawMessage(`[`)}}},
	}
	for _, p := range bad {
		if _, err := s.EnqueueWorkflow(ctx, p); err == nil {
			t.Fatalf("workflow %q should be invalid", p.Name)
		}
	}
	if _, err := s.EnqueueWorkflow(ctx, WorkflowParams{Name: "q", Queue: "missing", Steps: []WorkflowStep{{Name: "a"}}}); !isNotFound(err) {
		t.Fatalf("missing queue should be not found, got %v", err)
	}
	// A step cannot depend on itself by id.
	j, _, _ := s.Enqueue(ctx, EnqueueParams{})
	if _, _, err := s.Enqueue(ctx, EnqueueParams{DependsOn: []uuid.UUID{j.ID, j.ID}}); err != nil {
		t.Fatalf("duplicate dependency ids should be deduplicated: %v", err)
	}
}

func TestConcurrentClaimsNoDoubleProcessing(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	const jobs = 200
	const workers = 8
	for i := 0; i < jobs; i++ {
		if _, _, err := s.Enqueue(ctx, EnqueueParams{Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i))}); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	seen := map[uuid.UUID][]string{}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			id := fmt.Sprintf("worker-%d", w)
			for {
				job, _, err := s.Claim(ctx, id, 10*time.Second)
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				if job == nil {
					return
				}
				mu.Lock()
				seen[job.ID] = append(seen[job.ID], id)
				mu.Unlock()
				if err := s.Complete(ctx, job.ID, job.Attempt, id, json.RawMessage(`{}`)); err != nil {
					t.Errorf("complete %s: %v", job.ID, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if len(seen) != jobs {
		t.Fatalf("claimed %d distinct jobs, want %d", len(seen), jobs)
	}
	for id, claims := range seen {
		if len(claims) != 1 {
			t.Fatalf("job %s claimed %d times: %v", id, len(claims), claims)
		}
	}
}

func TestListJobsFilters(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	mustQueue(t, s, "alpha")
	mustQueue(t, s, "beta")
	a, _, _ := s.Enqueue(ctx, EnqueueParams{Queue: "alpha", Kind: "send_email", Payload: json.RawMessage(`{"to":"a@example.com"}`)})
	b, _, _ := s.Enqueue(ctx, EnqueueParams{Queue: "beta", Kind: "render_pdf"})
	c, _, _ := s.Enqueue(ctx, EnqueueParams{Queue: "alpha", Kind: "send_email", IdempotencyKey: strp("mail-42")})

	list, total, err := s.ListJobs(ctx, ListFilter{})
	if err != nil || total != 3 || len(list) != 3 {
		t.Fatalf("list all: total=%d len=%d err=%v", total, len(list), err)
	}
	list, total, _ = s.ListJobs(ctx, ListFilter{Queue: "alpha"})
	if total != 2 || len(list) != 2 {
		t.Fatalf("filter queue: %d %d", total, len(list))
	}
	list, total, _ = s.ListJobs(ctx, ListFilter{Queue: "alpha", State: StateQueued})
	if total != 2 || len(list) != 2 {
		t.Fatalf("filter queue+state: %d %d", total, len(list))
	}
	list, total, _ = s.ListJobs(ctx, ListFilter{Search: "render_pdf"})
	if total != 1 || list[0].ID != b.ID {
		t.Fatalf("search kind: %d %+v", total, list)
	}
	list, total, _ = s.ListJobs(ctx, ListFilter{Search: "a@example.com"})
	if total != 1 || list[0].ID != a.ID {
		t.Fatalf("search payload: %d %+v", total, list)
	}
	list, total, _ = s.ListJobs(ctx, ListFilter{Search: "mail-42"})
	if total != 1 || list[0].ID != c.ID {
		t.Fatalf("search idempotency key: %d %+v", total, list)
	}
	list, total, _ = s.ListJobs(ctx, ListFilter{Search: a.ID.String()[:8]})
	if total != 1 || list[0].ID != a.ID {
		t.Fatalf("search id prefix: %d %+v", total, list)
	}
	list, total, _ = s.ListJobs(ctx, ListFilter{Limit: 1, Offset: 1})
	if total != 3 || len(list) != 1 {
		t.Fatalf("pagination: total=%d len=%d", total, len(list))
	}
}

func TestWorkersAndStats(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if err := s.RegisterWorker(ctx, "w-1", "host-1", 4); err != nil {
		t.Fatal(err)
	}
	workers, err := s.ListWorkers(ctx, time.Minute)
	if err != nil || len(workers) != 1 || !workers[0].Active || workers[0].Concurrency != 4 {
		t.Fatalf("list workers: %+v %v", workers, err)
	}
	if err := s.HeartbeatWorker(ctx, "w-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.StopWorker(ctx, "w-1"); err != nil {
		t.Fatal(err)
	}
	workers, _ = s.ListWorkers(ctx, time.Minute)
	if workers[0].Active || workers[0].StoppedAt == nil {
		t.Fatalf("stopped worker should be inactive: %+v", workers[0])
	}
	if n, _ := s.ActiveWorkerCount(ctx, time.Minute); n != 0 {
		t.Fatalf("expected 0 active workers, got %d", n)
	}
	// Re-registering revives the worker.
	if err := s.RegisterWorker(ctx, "w-1", "host-1", 2); err != nil {
		t.Fatal(err)
	}
	if n, _ := s.ActiveWorkerCount(ctx, time.Minute); n != 1 {
		t.Fatalf("expected 1 active worker, got %d", n)
	}

	mustQueue(t, s, "emails")
	j1, _, _ := s.Enqueue(ctx, EnqueueParams{Queue: "emails"})
	_, _, _ = s.Enqueue(ctx, EnqueueParams{Queue: "emails"})
	if _, _, err := s.Enqueue(ctx, EnqueueParams{Queue: "emails", UniqueKey: strp("once")}); err != nil {
		t.Fatal(err)
	}
	claimed, _, _ := s.Claim(ctx, "w-1", time.Second)
	_ = s.Complete(ctx, claimed.ID, claimed.Attempt, "w-1", json.RawMessage(`{"ok":true}`))
	// Dead job for throughput.
	deadJob, _, _ := s.Enqueue(ctx, EnqueueParams{Queue: "emails", Priority: 100, MaxAttempts: intp(1)})
	dc, _, _ := s.Claim(ctx, "w-1", time.Second)
	_ = s.Fail(ctx, deadJob.ID, dc.Attempt, "w-1", "x", time.Now(), true)

	st, err := s.Stats(ctx)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if st.Totals[StateQueued] != 2 || st.Totals[StateCompleted] != 1 || st.Totals[StateDead] != 1 {
		t.Fatalf("totals: %+v", st.Totals)
	}
	if len(st.Queues) != 2 || st.Workers != 1 {
		t.Fatalf("stats queues/workers: %+v workers=%d", st.Queues, st.Workers)
	}
	if st.Throughput.EnqueuedLastMinute != 4 || st.Throughput.CompletedLastMinute != 1 || st.Throughput.DeadLastMinute != 1 {
		t.Fatalf("throughput: %+v", st.Throughput)
	}
	if st.Throughput.AvgRunMS == nil {
		t.Fatal("avg run ms should be set")
	}
	if len(st.Timeline) == 0 {
		t.Fatal("timeline should have completed/dead buckets")
	}
	// Queue counts endpoint path.
	q, _ := s.GetQueue(ctx, "emails")
	if q.Counts[StateQueued] != 2 {
		t.Fatalf("queue counts: %+v", q.Counts)
	}
	_ = j1
}
