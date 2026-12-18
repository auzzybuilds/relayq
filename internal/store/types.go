// Package store implements all Postgres access for relayq.
package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Job states.
const (
	StateBlocked   = "blocked"
	StateScheduled = "scheduled"
	StateQueued    = "queued"
	StateRunning   = "running"
	StateCompleted = "completed"
	StateFailed    = "failed"
	StateDead      = "dead"
	StateCancelled = "cancelled"
)

// Job is one unit of work.
type Job struct {
	ID              uuid.UUID       `json:"id"`
	Queue           string          `json:"queue"`
	Kind            string          `json:"kind"`
	Payload         json.RawMessage `json:"payload"`
	State           string          `json:"state"`
	Priority        int             `json:"priority"`
	RunAt           time.Time       `json:"run_at"`
	Attempt         int             `json:"attempt"`
	MaxAttempts     int             `json:"max_attempts"`
	TimeoutMS       int             `json:"timeout_ms"`
	IdempotencyKey  *string         `json:"idempotency_key,omitempty"`
	UniqueKey       *string         `json:"unique_key,omitempty"`
	LastError       *string         `json:"last_error,omitempty"`
	Result          json.RawMessage `json:"result,omitempty"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
	StartedAt       *time.Time      `json:"started_at,omitempty"`
	FinishedAt      *time.Time      `json:"finished_at,omitempty"`
	LeasedBy        *string         `json:"leased_by,omitempty"`
	LeaseExpiresAt  *time.Time      `json:"lease_expires_at,omitempty"`
	CancelRequested bool            `json:"cancel_requested"`
	WorkflowID      *uuid.UUID      `json:"workflow_id,omitempty"`
	WorkflowStep    *string         `json:"workflow_step,omitempty"`
}

// Attempt is the record of one execution try for a job.
type Attempt struct {
	ID         int64      `json:"id"`
	JobID      uuid.UUID  `json:"job_id"`
	Attempt    int        `json:"attempt"`
	WorkerID   string     `json:"worker_id"`
	Status     string     `json:"status"`
	Error      *string    `json:"error,omitempty"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	DurationMS *int64     `json:"duration_ms,omitempty"`
}

// JobDetail is a job plus its attempt history.
type JobDetail struct {
	Job
	Attempts []Attempt `json:"attempts"`
}

// Queue is a named stream of jobs.
type Queue struct {
	Name               string           `json:"name"`
	Description        string           `json:"description"`
	DefaultMaxAttempts int              `json:"default_max_attempts"`
	CreatedAt          time.Time        `json:"created_at"`
	Counts             map[string]int64 `json:"counts"`
}

// Worker is a registered relayq worker process.
type Worker struct {
	ID              string     `json:"id"`
	Hostname        string     `json:"hostname"`
	StartedAt       time.Time  `json:"started_at"`
	LastHeartbeatAt time.Time  `json:"last_heartbeat_at"`
	StoppedAt       *time.Time `json:"stopped_at,omitempty"`
	Concurrency     int        `json:"concurrency"`
	Active          bool       `json:"active"`
}

// ThroughputPoint is one time bucket of finished jobs.
type ThroughputPoint struct {
	Time      time.Time `json:"time"`
	Completed int64     `json:"completed"`
	Dead      int64     `json:"dead"`
	Failed    int64     `json:"failed"`
}

// Throughput summarizes recent finishing activity.
type Throughput struct {
	EnqueuedLastMinute  int64    `json:"enqueued_last_minute"`
	CompletedLastMinute int64    `json:"completed_last_minute"`
	DeadLastMinute      int64    `json:"dead_last_minute"`
	FailedLastMinute    int64    `json:"failed_last_minute"`
	CompletedLast5Min   int64    `json:"completed_last_5_minutes"`
	AvgRunMS            *float64 `json:"avg_run_ms,omitempty"`
}

// QueueStats is a queue with its state counts.
type QueueStats struct {
	Name   string           `json:"name"`
	Counts map[string]int64 `json:"counts"`
}

// Stats is the payload of GET /api/v1/stats.
type Stats struct {
	Totals      map[string]int64  `json:"totals"`
	Queues      []QueueStats      `json:"queues"`
	Throughput  Throughput        `json:"throughput"`
	Timeline    []ThroughputPoint `json:"timeline"`
	Workers     int               `json:"workers_active"`
	GeneratedAt time.Time         `json:"generated_at"`
}

// Sentinel errors.
var (
	ErrNotFound     = errors.New("not found")
	ErrLeaseLost    = errors.New("lease lost")
	ErrInvalidState = errors.New("invalid state")
)

// NotFoundError reports a missing resource.
type NotFoundError struct {
	Resource string
	Key      string
}

func (e *NotFoundError) Error() string {
	return fmt.Sprintf("%s %q not found", e.Resource, e.Key)
}

// Is lets errors.Is(err, ErrNotFound) work.
func (e *NotFoundError) Is(target error) bool { return target == ErrNotFound }

// UniqueConflictError reports an active job with the same unique key.
type UniqueConflictError struct {
	ExistingID uuid.UUID
}

func (e *UniqueConflictError) Error() string {
	return fmt.Sprintf("an active job with this unique_key already exists: %s", e.ExistingID)
}

// ValidationError reports invalid input.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	if e.Field == "" {
		return e.Message
	}
	return fmt.Sprintf("%s: %s", e.Field, e.Message)
}

const jobColumns = `j.id, j.queue, j.kind, j.payload, j.state, j.priority, j.run_at,
	j.attempt, j.max_attempts, j.timeout_ms, j.idempotency_key, j.unique_key,
	j.last_error, j.result, j.created_at, j.updated_at, j.started_at, j.finished_at,
	j.leased_by, j.lease_expires_at, j.cancel_requested, j.workflow_id, j.workflow_step`

// rowScanner is satisfied by pgx.Row and pgx.Rows.
type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(row rowScanner) (*Job, error) {
	var j Job
	var result []byte
	err := row.Scan(
		&j.ID, &j.Queue, &j.Kind, &j.Payload, &j.State, &j.Priority, &j.RunAt,
		&j.Attempt, &j.MaxAttempts, &j.TimeoutMS, &j.IdempotencyKey, &j.UniqueKey,
		&j.LastError, &result, &j.CreatedAt, &j.UpdatedAt, &j.StartedAt, &j.FinishedAt,
		&j.LeasedBy, &j.LeaseExpiresAt, &j.CancelRequested, &j.WorkflowID, &j.WorkflowStep,
	)
	if err != nil {
		return nil, err
	}
	if result != nil {
		j.Result = json.RawMessage(result)
	}
	if len(j.Payload) == 0 {
		j.Payload = json.RawMessage(`{}`)
	}
	return &j, nil
}

func scanJobOrErr(row rowScanner, err error) (*Job, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return j, err
}
