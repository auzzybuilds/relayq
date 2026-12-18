package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// EnqueueParams describes a job to insert.
type EnqueueParams struct {
	Queue          string
	Kind           string
	Payload        json.RawMessage
	Priority       int
	DelayMS        int64
	RunAt          *time.Time
	MaxAttempts    *int
	TimeoutMS      *int
	IdempotencyKey *string
	UniqueKey      *string
	DependsOn      []uuid.UUID
	WorkflowID     *uuid.UUID
	WorkflowStep   *string
}

// activeStates is the set of states in which a job still occupies its unique key.
const activeStatesSQL = `('blocked','scheduled','queued','running')`

// Enqueue inserts a job. The second return value is true when an existing job
// was returned because the idempotency key matched. An active unique_key match
// returns a *UniqueConflictError.
func (s *Store) Enqueue(ctx context.Context, p EnqueueParams) (*Job, bool, error) {
	if p.Queue == "" {
		p.Queue = "default"
	}
	if p.Kind == "" {
		p.Kind = "echo"
	}
	if len(p.Payload) == 0 {
		p.Payload = json.RawMessage(`{}`)
	}
	if !json.Valid(p.Payload) {
		return nil, false, &ValidationError{Field: "payload", Message: "must be valid JSON"}
	}
	if p.Priority < -1000 || p.Priority > 1000 {
		return nil, false, &ValidationError{Field: "priority", Message: "must be between -1000 and 1000"}
	}
	if p.DelayMS < 0 || p.DelayMS > int64(365*24*time.Hour/time.Millisecond) {
		return nil, false, &ValidationError{Field: "delay_ms", Message: "must be between 0 and one year"}
	}
	if p.RunAt != nil && p.DelayMS > 0 {
		return nil, false, &ValidationError{Field: "delay_ms", Message: "use either delay_ms or run_at, not both"}
	}
	if p.MaxAttempts != nil && (*p.MaxAttempts < 1 || *p.MaxAttempts > 100) {
		return nil, false, &ValidationError{Field: "max_attempts", Message: "must be between 1 and 100"}
	}
	if p.TimeoutMS != nil && (*p.TimeoutMS < 100 || *p.TimeoutMS > 3600000) {
		return nil, false, &ValidationError{Field: "timeout_ms", Message: "must be between 100 and 3600000"}
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var queueDefaultMax int
	err = tx.QueryRow(ctx, `SELECT default_max_attempts FROM queues WHERE name = $1`, p.Queue).Scan(&queueDefaultMax)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, &NotFoundError{Resource: "queue", Key: p.Queue}
	}
	if err != nil {
		return nil, false, fmt.Errorf("load queue: %w", err)
	}
	maxAttempts := queueDefaultMax
	if p.MaxAttempts != nil {
		maxAttempts = *p.MaxAttempts
	}
	timeoutMS := 30000
	if p.TimeoutMS != nil {
		timeoutMS = *p.TimeoutMS
	}

	state := StateQueued
	if len(p.DependsOn) > 0 {
		state = StateBlocked
	} else if p.DelayMS > 0 || p.RunAt != nil {
		state = StateScheduled
	}
	var runAt interface{}
	switch {
	case p.RunAt != nil:
		runAt = *p.RunAt
	case p.DelayMS > 0:
		runAt = time.Now().Add(time.Duration(p.DelayMS) * time.Millisecond)
	default:
		runAt = time.Now()
	}

	row := tx.QueryRow(ctx, `INSERT INTO jobs AS j
		(queue, kind, payload, state, priority, run_at, max_attempts, timeout_ms,
		 idempotency_key, unique_key, workflow_id, workflow_step)
		VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT DO NOTHING
		RETURNING `+jobColumns,
		p.Queue, p.Kind, string(p.Payload), state, p.Priority, runAt, maxAttempts, timeoutMS,
		p.IdempotencyKey, p.UniqueKey, p.WorkflowID, p.WorkflowStep)
	job, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		// No row came back, so a unique index rejected the insert. Find out which.
		if p.IdempotencyKey != nil {
			existing, lerr := scanJob(tx.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs j WHERE j.idempotency_key = $1`, *p.IdempotencyKey))
			if lerr == nil {
				if cerr := tx.Commit(ctx); cerr != nil {
					return nil, false, cerr
				}
				return existing, true, nil
			}
			if !errors.Is(lerr, pgx.ErrNoRows) {
				return nil, false, fmt.Errorf("lookup idempotent job: %w", lerr)
			}
		}
		if p.UniqueKey != nil {
			existing, lerr := scanJob(tx.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs j
				WHERE j.unique_key = $1 AND j.state IN `+activeStatesSQL+` LIMIT 1`, *p.UniqueKey))
			if lerr == nil {
				return nil, false, &UniqueConflictError{ExistingID: existing.ID}
			}
			if !errors.Is(lerr, pgx.ErrNoRows) {
				return nil, false, fmt.Errorf("lookup unique job: %w", lerr)
			}
		}
		return nil, false, fmt.Errorf("insert job conflicted but no conflicting row was found")
	}
	if err != nil {
		return nil, false, fmt.Errorf("insert job: %w", err)
	}

	if len(p.DependsOn) > 0 {
		if err := insertDependencies(ctx, tx, job.ID, p.DependsOn); err != nil {
			return nil, false, err
		}
		if err := unlockIfReady(ctx, tx, job.ID); err != nil {
			return nil, false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit: %w", err)
	}
	return job, false, nil
}

func insertDependencies(ctx context.Context, tx pgx.Tx, jobID uuid.UUID, deps []uuid.UUID) error {
	seen := map[uuid.UUID]bool{}
	for _, dep := range deps {
		if dep == jobID {
			return &ValidationError{Field: "depends_on", Message: "a job cannot depend on itself"}
		}
		if seen[dep] {
			continue
		}
		seen[dep] = true
		if _, err := tx.Exec(ctx, `INSERT INTO job_dependencies (job_id, depends_on_job_id) VALUES ($1, $2)`, jobID, dep); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23503" {
				return &ValidationError{Field: "depends_on", Message: fmt.Sprintf("dependency %s does not exist", dep)}
			}
			return fmt.Errorf("insert dependency: %w", err)
		}
	}
	return nil
}

// unlockIfReady moves a blocked job to queued/scheduled when every dependency
// has completed.
func unlockIfReady(ctx context.Context, tx pgx.Tx, jobID uuid.UUID) error {
	_, err := tx.Exec(ctx, `UPDATE jobs j
		SET state = CASE WHEN j.run_at > now() THEN 'scheduled' ELSE 'queued' END, updated_at = now()
		WHERE j.id = $1 AND j.state = 'blocked'
		  AND EXISTS (SELECT 1 FROM job_dependencies d WHERE d.job_id = j.id)
		  AND NOT EXISTS (
			SELECT 1 FROM job_dependencies d JOIN jobs dep ON dep.id = d.depends_on_job_id
			WHERE d.job_id = j.id AND dep.state <> 'completed'
		  )`, jobID)
	if err != nil {
		return fmt.Errorf("unlock dependent job: %w", err)
	}
	return nil
}

// GetJob returns a job with its attempt history.
func (s *Store) GetJob(ctx context.Context, idStr string) (*JobDetail, error) {
	id, err := parseUUID("job", idStr)
	if err != nil {
		return nil, err
	}
	job, err := scanJobOrErr(s.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs j WHERE j.id = $1`, id), nil)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT id, job_id, attempt, worker_id, status, error, started_at, finished_at, duration_ms
		FROM job_attempts WHERE job_id = $1 ORDER BY attempt ASC, id ASC`, id)
	if err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	defer rows.Close()
	detail := &JobDetail{Job: *job, Attempts: []Attempt{}}
	for rows.Next() {
		var a Attempt
		if err := rows.Scan(&a.ID, &a.JobID, &a.Attempt, &a.WorkerID, &a.Status, &a.Error, &a.StartedAt, &a.FinishedAt, &a.DurationMS); err != nil {
			return nil, err
		}
		detail.Attempts = append(detail.Attempts, a)
	}
	return detail, rows.Err()
}

// ListFilter narrows ListJobs.
type ListFilter struct {
	Queue  string
	State  string
	Search string
	Limit  int
	Offset int
}

// ListJobs returns jobs newest first plus the total count matching the filter.
func (s *Store) ListJobs(ctx context.Context, f ListFilter) ([]Job, int, error) {
	if f.Limit <= 0 {
		f.Limit = 25
	}
	if f.Limit > 200 {
		f.Limit = 200
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	where := []string{"TRUE"}
	var args []any
	if f.Queue != "" {
		args = append(args, f.Queue)
		where = append(where, fmt.Sprintf("j.queue = $%d", len(args)))
	}
	if f.State != "" {
		args = append(args, f.State)
		where = append(where, fmt.Sprintf("j.state = $%d", len(args)))
	}
	if f.Search != "" {
		args = append(args, "%"+escapeLike(f.Search)+"%")
		n := len(args)
		where = append(where, fmt.Sprintf(
			`(j.id::text ILIKE $%d OR j.kind ILIKE $%d OR COALESCE(j.idempotency_key, '') ILIKE $%d OR COALESCE(j.unique_key, '') ILIKE $%d OR j.payload::text ILIKE $%d)`,
			n, n, n, n, n))
	}
	cond := strings.Join(where, " AND ")

	var total int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM jobs j WHERE `+cond, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count jobs: %w", err)
	}

	args = append(args, f.Limit, f.Offset)
	q := fmt.Sprintf(`SELECT %s FROM jobs j WHERE %s ORDER BY j.created_at DESC, j.id DESC LIMIT $%d OFFSET $%d`,
		jobColumns, cond, len(args)-1, len(args))
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()
	out := []Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, *j)
	}
	return out, total, rows.Err()
}

func escapeLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

// CancelJob cancels a job. Queued, scheduled and blocked jobs become cancelled
// immediately. Running jobs get a cancel flag and the worker stops them at the
// next heartbeat. Terminal jobs cannot be cancelled.
func (s *Store) CancelJob(ctx context.Context, idStr string) (*Job, error) {
	id, err := parseUUID("job", idStr)
	if err != nil {
		return nil, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	job, err := scanJobOrErr(tx.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs j WHERE j.id = $1 FOR UPDATE`, id), nil)
	if err != nil {
		return nil, err
	}
	switch job.State {
	case StateBlocked, StateScheduled, StateQueued:
		job, err = scanJobOrErr(tx.QueryRow(ctx, `UPDATE jobs j
			SET state = 'cancelled', cancel_requested = true, finished_at = now(), updated_at = now()
			WHERE j.id = $1 RETURNING `+jobColumns, id), nil)
		if err != nil {
			return nil, err
		}
		if err := cancelDependents(ctx, tx, id, "dependency cancelled"); err != nil {
			return nil, err
		}
	case StateRunning:
		job, err = scanJobOrErr(tx.QueryRow(ctx, `UPDATE jobs j
			SET cancel_requested = true, updated_at = now()
			WHERE j.id = $1 RETURNING `+jobColumns, id), nil)
		if err != nil {
			return nil, err
		}
	default:
		return nil, ErrInvalidState
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return job, nil
}

// RetryJob requeues a failed, dead or cancelled job. The attempt counter is
// kept, and max_attempts grows to at least attempt+1 so the job gets a fresh
// try. Running, queued, scheduled, blocked and completed jobs cannot be retried.
func (s *Store) RetryJob(ctx context.Context, idStr string) (*Job, error) {
	id, err := parseUUID("job", idStr)
	if err != nil {
		return nil, err
	}
	row := s.pool.QueryRow(ctx, `UPDATE jobs j
		SET state = 'queued', run_at = now(), finished_at = NULL, cancel_requested = false,
		    leased_by = NULL, lease_expires_at = NULL,
		    max_attempts = GREATEST(j.max_attempts, j.attempt + 1), updated_at = now()
		WHERE j.id = $1 AND j.state IN ('failed', 'dead', 'cancelled')
		RETURNING `+jobColumns, id)
	job, err := scanJobOrErr(row, nil)
	if errors.Is(err, ErrNotFound) {
		// Distinguish "missing" from "wrong state".
		var exists bool
		if e := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1)`, id).Scan(&exists); e == nil && exists {
			return nil, ErrInvalidState
		}
	}
	return job, err
}

// cancelDependents cancels every blocked job downstream of a job that ended in
// a non-completed terminal state.
func cancelDependents(ctx context.Context, tx pgx.Tx, jobID uuid.UUID, reason string) error {
	_, err := tx.Exec(ctx, `WITH RECURSIVE downstream AS (
			SELECT d.job_id FROM job_dependencies d WHERE d.depends_on_job_id = $1
			UNION
			SELECT d.job_id FROM job_dependencies d JOIN downstream ds ON d.depends_on_job_id = ds.job_id
		)
		UPDATE jobs SET state = 'cancelled', last_error = $2, finished_at = now(), cancel_requested = true, updated_at = now()
		WHERE id IN (SELECT job_id FROM downstream) AND state = 'blocked'`, jobID, reason)
	if err != nil {
		return fmt.Errorf("cancel dependents: %w", err)
	}
	return nil
}
