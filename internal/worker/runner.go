package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/auzzybuilds/relayq/internal/metrics"
	"github.com/auzzybuilds/relayq/internal/retry"
	"github.com/auzzybuilds/relayq/internal/store"
	"github.com/google/uuid"
)

// Runner claims and executes jobs with a fixed number of concurrent slots.
type Runner struct {
	Store             *store.Store
	Log               *slog.Logger
	Metrics           *metrics.Metrics
	WorkerID          string
	Hostname          string
	Concurrency       int
	Lease             time.Duration
	HeartbeatInterval time.Duration
	PollInterval      time.Duration
	ShutdownTimeout   time.Duration
	RetryBase         time.Duration
	RetryMax          time.Duration
	Handlers          Registry

	activeMu sync.Mutex
	active   map[uuid.UUID]func()
}

func (r *Runner) defaults() {
	if r.Log == nil {
		r.Log = slog.Default()
	}
	if r.Concurrency < 1 {
		r.Concurrency = 1
	}
	if r.Lease <= 0 {
		r.Lease = 30 * time.Second
	}
	if r.HeartbeatInterval <= 0 || r.HeartbeatInterval >= r.Lease {
		r.HeartbeatInterval = r.Lease / 3
	}
	if r.PollInterval <= 0 {
		r.PollInterval = 200 * time.Millisecond
	}
	if r.ShutdownTimeout <= 0 {
		r.ShutdownTimeout = 15 * time.Second
	}
	if r.RetryBase <= 0 {
		r.RetryBase = time.Second
	}
	if r.RetryMax <= 0 {
		r.RetryMax = 5 * time.Minute
	}
	if r.Handlers == nil {
		r.Handlers = DefaultHandlers()
	}
	if r.WorkerID == "" {
		r.WorkerID = "worker-" + uuid.NewString()[:8]
	}
	if r.active == nil {
		r.active = map[uuid.UUID]func(){}
	}
}

// Run registers the worker, starts the slots and blocks until ctx is cancelled.
// On cancellation it stops claiming new jobs, lets running handlers finish up
// to ShutdownTimeout, then interrupts the rest and requeues their jobs without
// consuming an attempt.
func (r *Runner) Run(ctx context.Context) error {
	r.defaults()
	if err := r.Store.RegisterWorker(ctx, r.WorkerID, r.Hostname, r.Concurrency); err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	r.Log.Info("worker started", "worker_id", r.WorkerID, "hostname", r.Hostname,
		"concurrency", r.Concurrency, "lease", r.Lease.String(), "handlers", r.Handlers.Names())

	runCtx, cancelRun := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < r.Concurrency; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			r.slot(runCtx, slot)
		}(i)
	}
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		r.workerHeartbeat(runCtx)
	}()

	<-ctx.Done()
	r.Log.Info("worker shutting down; no new jobs will be claimed", "worker_id", r.WorkerID)
	cancelRun()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(r.ShutdownTimeout):
		r.Log.Warn("graceful shutdown timed out; interrupting running jobs", "worker_id", r.WorkerID)
		r.cancelActive()
		<-done
	}
	<-hbDone

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Store.StopWorker(stopCtx, r.WorkerID); err != nil {
		r.Log.Warn("mark worker stopped failed", "worker_id", r.WorkerID, "error", err)
	}
	r.Log.Info("worker stopped", "worker_id", r.WorkerID)
	return nil
}

func (r *Runner) workerHeartbeat(ctx context.Context) {
	t := time.NewTicker(r.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			hbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := r.Store.HeartbeatWorker(hbCtx, r.WorkerID); err != nil {
				r.Log.Warn("worker heartbeat failed", "worker_id", r.WorkerID, "error", err)
			}
			cancel()
		}
	}
}

func (r *Runner) cancelActive() {
	r.activeMu.Lock()
	defer r.activeMu.Unlock()
	for _, cancel := range r.active {
		cancel()
	}
}

func (r *Runner) slot(ctx context.Context, slot int) {
	for {
		if ctx.Err() != nil {
			return
		}
		claimCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		job, reclaimed, err := r.Store.Claim(claimCtx, r.WorkerID, r.Lease)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.Log.Error("claim failed", "worker_id", r.WorkerID, "slot", slot, "error", err)
			if !sleepCtx(ctx, r.PollInterval) {
				return
			}
			continue
		}
		if r.Metrics != nil && (reclaimed.Requeued > 0 || reclaimed.Dead > 0) {
			if reclaimed.Requeued > 0 {
				r.Metrics.Reclaimed.WithLabelValues("requeued").Add(float64(reclaimed.Requeued))
			}
			if reclaimed.Dead > 0 {
				r.Metrics.Reclaimed.WithLabelValues("dead").Add(float64(reclaimed.Dead))
			}
		}
		if reclaimed.Requeued > 0 || reclaimed.Dead > 0 {
			r.Log.Warn("reclaimed expired leases", "requeued", reclaimed.Requeued, "dead", reclaimed.Dead)
		}
		if job == nil {
			if !sleepCtx(ctx, r.PollInterval) {
				return
			}
			continue
		}
		r.processJob(job)
	}
}

// processJob runs one claimed job. The handler context is detached from the
// polling context so a graceful shutdown can let it finish.
func (r *Runner) processJob(job *store.Job) {
	start := time.Now()
	baseCtx, cancelTimeout := context.WithTimeout(context.Background(), time.Duration(job.TimeoutMS)*time.Millisecond)
	jobCtx, cancelJob := context.WithCancel(baseCtx)
	defer cancelTimeout()
	defer cancelJob()

	reasons := make(chan string, 1)
	setReason := func(reason string) {
		select {
		case reasons <- reason:
		default:
		}
		cancelJob()
	}
	r.activeMu.Lock()
	r.active[job.ID] = func() { setReason("shutdown") }
	r.activeMu.Unlock()
	defer func() {
		r.activeMu.Lock()
		delete(r.active, job.ID)
		r.activeMu.Unlock()
	}()

	hbStop := make(chan struct{})
	hbDone := make(chan struct{})
	// Cap the job heartbeat at one second even when the lease is long, so
	// cancellation requests and lease renewals are noticed quickly.
	hbInterval := r.HeartbeatInterval
	if hbInterval > time.Second {
		hbInterval = time.Second
	}
	go func() {
		defer close(hbDone)
		t := time.NewTicker(hbInterval)
		defer t.Stop()
		for {
			select {
			case <-hbStop:
				return
			case <-t.C:
				hbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				cancelRequested, err := r.Store.Heartbeat(hbCtx, job.ID, r.WorkerID, r.Lease)
				cancel()
				if errors.Is(err, store.ErrLeaseLost) {
					r.Log.Warn("handler lease lost", "job_id", job.ID, "worker_id", r.WorkerID)
					setReason("lease_lost")
					return
				}
				if err != nil {
					r.Log.Warn("job heartbeat failed", "job_id", job.ID, "worker_id", r.WorkerID, "error", err)
					continue
				}
				if cancelRequested {
					setReason("cancelled")
					return
				}
			}
		}
	}()

	handler := r.Handlers[job.Kind]
	var result json.RawMessage
	var runErr error
	func() {
		defer func() {
			if p := recover(); p != nil {
				runErr = fmt.Errorf("handler panic: %v", p)
			}
		}()
		if handler == nil {
			runErr = fmt.Errorf("unknown job kind %q", job.Kind)
			return
		}
		result, runErr = handler(jobCtx, job)
	}()

	close(hbStop)
	<-hbDone

	reason := ""
	select {
	case reason = <-reasons:
	default:
	}
	if reason == "" && jobCtx.Err() == context.DeadlineExceeded {
		reason = "timeout"
	}
	if reason == "" && runErr != nil && errors.Is(runErr, context.DeadlineExceeded) {
		reason = "timeout"
	}
	if reason == "timeout" {
		runErr = fmt.Errorf("attempt timed out after %dms", job.TimeoutMS)
	}

	opCtx, cancelOp := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelOp()

	outcome := "completed"
	switch {
	case reason == "lease_lost":
		outcome = "lost"
		r.record(job.Queue, outcome, start)
		if r.Metrics != nil {
			r.Metrics.LeaseLost.Inc()
		}
		r.Log.Warn("job result discarded because the lease was lost", "job_id", job.ID, "worker_id", r.WorkerID)
		return
	case reason == "shutdown":
		outcome = "released"
		if err := r.Store.Release(opCtx, job.ID, job.Attempt, r.WorkerID, "worker shut down during execution"); err != nil {
			r.Log.Warn("release job failed", "job_id", job.ID, "error", err)
		}
	case reason == "cancelled":
		outcome = "cancelled"
		if err := r.Store.CancelRunning(opCtx, job.ID, job.Attempt, r.WorkerID); err != nil && !errors.Is(err, store.ErrLeaseLost) {
			r.Log.Error("record cancelled job failed", "job_id", job.ID, "error", err)
		}
	case runErr == nil:
		if err := r.Store.Complete(opCtx, job.ID, job.Attempt, r.WorkerID, result); err != nil {
			if errors.Is(err, store.ErrLeaseLost) {
				outcome = "lost"
				if r.Metrics != nil {
					r.Metrics.LeaseLost.Inc()
				}
			} else {
				outcome = "error"
				r.Log.Error("complete job failed", "job_id", job.ID, "error", err)
			}
		}
	default:
		delay := retry.Jitter(retry.Backoff(job.Attempt, r.RetryBase, r.RetryMax), rand.Float64(), r.RetryMax)
		retryAt := time.Now().Add(delay)
		maxed := job.Attempt >= job.MaxAttempts
		outcome = "retried"
		if maxed {
			outcome = "dead"
		}
		if err := r.Store.Fail(opCtx, job.ID, job.Attempt, r.WorkerID, runErr.Error(), retryAt, maxed); err != nil {
			if errors.Is(err, store.ErrLeaseLost) {
				outcome = "lost"
				if r.Metrics != nil {
					r.Metrics.LeaseLost.Inc()
				}
			} else {
				outcome = "error"
				r.Log.Error("record failure failed", "job_id", job.ID, "error", err)
			}
		} else {
			r.Log.Info("job attempt failed", "job_id", job.ID, "queue", job.Queue, "attempt", job.Attempt,
				"max_attempts", job.MaxAttempts, "dead", maxed, "retry_in", delay.String(), "error", runErr.Error())
		}
	}
	r.record(job.Queue, outcome, start)
}

func (r *Runner) record(queue, outcome string, start time.Time) {
	if r.Metrics != nil {
		r.Metrics.Processed.WithLabelValues(queue, outcome).Inc()
		r.Metrics.ProcessDuration.WithLabelValues(queue, outcome).Observe(time.Since(start).Seconds())
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
