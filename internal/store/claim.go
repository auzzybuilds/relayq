package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/verkstaddev/relayq/internal/retry"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ReclaimResult describes jobs recovered from expired leases during Claim.
type ReclaimResult struct {
	Requeued int
	Dead     int
}

// Claim atomically leases the next ready job to workerID.
//
// In one transaction it:
//  1. Reclaims jobs whose lease expired (crashed workers) up to a batch of 100.
//  2. Picks the highest-priority ready job with FOR UPDATE SKIP LOCKED.
//  3. Marks it running, increments attempt, sets the lease and records an attempt row.
//
// It returns (nil, nil) when no job is ready.
func (s *Store) Claim(ctx context.Context, workerID string, lease time.Duration) (*Job, ReclaimResult, error) {
	var reclaimed ReclaimResult
	if lease <= 0 {
		lease = 30 * time.Second
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, reclaimed, fmt.Errorf("begin claim: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	type expiredRow struct {
		id          uuid.UUID
		attempt     int
		maxAttempts int
	}
	rows, err := tx.Query(ctx, `SELECT id, attempt, max_attempts FROM jobs
		WHERE state = 'running' AND lease_expires_at < now()
		ORDER BY lease_expires_at ASC LIMIT 100 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return nil, reclaimed, fmt.Errorf("select expired leases: %w", err)
	}
	var expired []expiredRow
	for rows.Next() {
		var e expiredRow
		if err := rows.Scan(&e.id, &e.attempt, &e.maxAttempts); err != nil {
			rows.Close()
			return nil, reclaimed, err
		}
		expired = append(expired, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, reclaimed, err
	}

	for _, e := range expired {
		if _, err := tx.Exec(ctx, `UPDATE job_attempts
			SET status = 'lost', finished_at = now(),
			    duration_ms = GREATEST(0, EXTRACT(EPOCH FROM (now() - started_at)) * 1000)::bigint,
			    error = 'worker lease expired'
			WHERE job_id = $1 AND attempt = $2 AND status = 'running'`, e.id, e.attempt); err != nil {
			return nil, reclaimed, fmt.Errorf("mark lost attempt: %w", err)
		}
		if e.attempt >= e.maxAttempts {
			if _, err := tx.Exec(ctx, `UPDATE jobs
				SET state = 'dead', finished_at = now(), leased_by = NULL, lease_expires_at = NULL,
				    last_error = 'worker lease expired; attempts exhausted', updated_at = now()
				WHERE id = $1`, e.id); err != nil {
				return nil, reclaimed, fmt.Errorf("dead-letter expired job: %w", err)
			}
			if err := cancelDependents(ctx, tx, e.id, "dependency failed"); err != nil {
				return nil, reclaimed, err
			}
			reclaimed.Dead++
			continue
		}
		delay := retry.Backoff(e.attempt, time.Second, 5*time.Minute)
		if _, err := tx.Exec(ctx, `UPDATE jobs
			SET state = 'scheduled', run_at = now() + ($2::bigint * interval '1 microsecond'),
			    leased_by = NULL, lease_expires_at = NULL,
			    last_error = 'worker lease expired; job returned to queue', updated_at = now()
			WHERE id = $1`, e.id, delay.Microseconds()); err != nil {
			return nil, reclaimed, fmt.Errorf("requeue expired job: %w", err)
		}
		reclaimed.Requeued++
	}

	row := tx.QueryRow(ctx, `WITH next AS (
			SELECT id FROM jobs
			WHERE state IN ('queued', 'scheduled') AND run_at <= now() AND NOT cancel_requested
			ORDER BY priority DESC, run_at ASC, id ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET state = 'running', attempt = j.attempt + 1, leased_by = $1,
		    lease_expires_at = now() + ($2::bigint * interval '1 microsecond'),
		    heartbeat_at = now(), started_at = now(), finished_at = NULL, updated_at = now()
		FROM next WHERE j.id = next.id
		RETURNING `+jobColumns, workerID, lease.Microseconds())
	job, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			return nil, reclaimed, err
		}
		return nil, reclaimed, nil
	}
	if err != nil {
		return nil, reclaimed, fmt.Errorf("claim job: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO job_attempts (job_id, attempt, worker_id, status)
		VALUES ($1, $2, $3, 'running')`, job.ID, job.Attempt, workerID); err != nil {
		return nil, reclaimed, fmt.Errorf("insert attempt: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, reclaimed, fmt.Errorf("commit claim: %w", err)
	}
	return job, reclaimed, nil
}

// Heartbeat extends a job lease and reports whether cancellation was requested.
// It returns ErrLeaseLost when the worker no longer owns the job.
func (s *Store) Heartbeat(ctx context.Context, jobID uuid.UUID, workerID string, lease time.Duration) (bool, error) {
	var cancelRequested bool
	err := s.pool.QueryRow(ctx, `UPDATE jobs
		SET lease_expires_at = now() + ($3::bigint * interval '1 microsecond'),
		    heartbeat_at = now(), updated_at = now()
		WHERE id = $1 AND leased_by = $2 AND state = 'running' AND lease_expires_at > now()
		RETURNING cancel_requested`, jobID, workerID, lease.Microseconds()).Scan(&cancelRequested)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrLeaseLost
	}
	if err != nil {
		return false, fmt.Errorf("heartbeat: %w", err)
	}
	return cancelRequested, nil
}

// Complete marks a running job as completed and records its result. It is
// fenced by workerID: if the lease was reassigned, Complete returns
// ErrLeaseLost and does not touch the row.
func (s *Store) Complete(ctx context.Context, jobID uuid.UUID, attempt int, workerID string, result json.RawMessage) error {
	if len(result) == 0 {
		result = json.RawMessage(`{}`)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `UPDATE jobs
		SET state = 'completed', result = $3::jsonb, last_error = NULL, finished_at = now(),
		    leased_by = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1 AND leased_by = $2 AND state = 'running' AND attempt = $4`,
		jobID, workerID, string(result), attempt)
	if err != nil {
		return fmt.Errorf("complete job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	if _, err := tx.Exec(ctx, `UPDATE job_attempts
		SET status = 'succeeded', finished_at = now(),
		    duration_ms = GREATEST(0, EXTRACT(EPOCH FROM (now() - started_at)) * 1000)::bigint
		WHERE job_id = $1 AND attempt = $2 AND status = 'running'`, jobID, attempt); err != nil {
		return fmt.Errorf("finish attempt: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE jobs j
		SET state = CASE WHEN j.run_at > now() THEN 'scheduled' ELSE 'queued' END, updated_at = now()
		WHERE j.state = 'blocked'
		  AND EXISTS (SELECT 1 FROM job_dependencies d WHERE d.job_id = j.id AND d.depends_on_job_id = $1)
		  AND NOT EXISTS (
			SELECT 1 FROM job_dependencies d JOIN jobs dep ON dep.id = d.depends_on_job_id
			WHERE d.job_id = j.id AND dep.state <> 'completed'
		  )`, jobID); err != nil {
		return fmt.Errorf("unlock dependents: %w", err)
	}
	return tx.Commit(ctx)
}

// Fail records a failed attempt. When maxed is true the job moves to the
// dead-letter state and downstream blocked jobs are cancelled. Otherwise it is
// scheduled again at retryAt.
func (s *Store) Fail(ctx context.Context, jobID uuid.UUID, attempt int, workerID, errMsg string, retryAt time.Time, maxed bool) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var tag interface{ RowsAffected() int64 }
	if maxed {
		tag, err = tx.Exec(ctx, `UPDATE jobs
			SET state = 'dead', last_error = $3, finished_at = now(), leased_by = NULL,
			    lease_expires_at = NULL, updated_at = now()
			WHERE id = $1 AND leased_by = $2 AND state = 'running' AND attempt = $4`,
			jobID, workerID, errMsg, attempt)
	} else {
		tag, err = tx.Exec(ctx, `UPDATE jobs
			SET state = 'scheduled', run_at = $5, last_error = $3, finished_at = NULL,
			    leased_by = NULL, lease_expires_at = NULL, updated_at = now()
			WHERE id = $1 AND leased_by = $2 AND state = 'running' AND attempt = $4`,
			jobID, workerID, errMsg, attempt, retryAt)
	}
	if err != nil {
		return fmt.Errorf("fail job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	if _, err := tx.Exec(ctx, `UPDATE job_attempts
		SET status = 'failed', error = $3, finished_at = now(),
		    duration_ms = GREATEST(0, EXTRACT(EPOCH FROM (now() - started_at)) * 1000)::bigint
		WHERE job_id = $1 AND attempt = $2 AND status = 'running'`, jobID, attempt, errMsg); err != nil {
		return fmt.Errorf("finish failed attempt: %w", err)
	}
	if maxed {
		if err := cancelDependents(ctx, tx, jobID, "dependency failed"); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// Release puts a running job back without consuming an attempt. It is used
// when a worker shuts down gracefully and cannot finish the running handler in
// time. The attempt row is marked lost and the job is queued again immediately.
func (s *Store) Release(ctx context.Context, jobID uuid.UUID, attempt int, workerID, reason string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `UPDATE jobs
		SET state = 'queued', run_at = now(), attempt = GREATEST(attempt - 1, 0), last_error = $4,
		    leased_by = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1 AND leased_by = $2 AND state = 'running' AND attempt = $3`,
		jobID, workerID, attempt, reason)
	if err != nil {
		return fmt.Errorf("release job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	if _, err := tx.Exec(ctx, `UPDATE job_attempts
		SET status = 'lost', error = $3, finished_at = now(),
		    duration_ms = GREATEST(0, EXTRACT(EPOCH FROM (now() - started_at)) * 1000)::bigint
		WHERE job_id = $1 AND attempt = $2 AND status = 'running'`, jobID, attempt, reason); err != nil {
		return fmt.Errorf("release attempt: %w", err)
	}
	return tx.Commit(ctx)
}

// CancelRunning finishes a running job as cancelled. It is called by the
// worker after it notices cancel_requested on a heartbeat.
func (s *Store) CancelRunning(ctx context.Context, jobID uuid.UUID, attempt int, workerID string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `UPDATE jobs
		SET state = 'cancelled', cancel_requested = true, last_error = 'cancelled by operator',
		    finished_at = now(), leased_by = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1 AND leased_by = $2 AND state = 'running' AND attempt = $3`,
		jobID, workerID, attempt)
	if err != nil {
		return fmt.Errorf("cancel running job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	if _, err := tx.Exec(ctx, `UPDATE job_attempts
		SET status = 'cancelled', error = 'cancelled by operator', finished_at = now(),
		    duration_ms = GREATEST(0, EXTRACT(EPOCH FROM (now() - started_at)) * 1000)::bigint
		WHERE job_id = $1 AND attempt = $2 AND status = 'running'`, jobID, attempt); err != nil {
		return fmt.Errorf("finish cancelled attempt: %w", err)
	}
	if err := cancelDependents(ctx, tx, jobID, "dependency cancelled"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
