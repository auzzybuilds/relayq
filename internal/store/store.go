package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store is the Postgres-backed data layer.
type Store struct {
	pool *pgxpool.Pool
	log  *slog.Logger
}

// New wraps a connection pool.
func New(pool *pgxpool.Pool, log *slog.Logger) *Store {
	if log == nil {
		log = slog.Default()
	}
	return &Store{pool: pool, log: log}
}

// Pool exposes the underlying pool for migrations and metric collectors.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Ping checks database connectivity.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// CreateQueue creates a queue. It returns a ValidationError when the queue exists.
func (s *Store) CreateQueue(ctx context.Context, name, description string, defaultMaxAttempts int) (*Queue, error) {
	if defaultMaxAttempts == 0 {
		defaultMaxAttempts = 3
	}
	var q Queue
	err := s.pool.QueryRow(ctx, `INSERT INTO queues (name, description, default_max_attempts)
		VALUES ($1, $2, $3)
		RETURNING name, description, default_max_attempts, created_at`,
		name, description, defaultMaxAttempts).Scan(&q.Name, &q.Description, &q.DefaultMaxAttempts, &q.CreatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, &ValidationError{Field: "name", Message: fmt.Sprintf("queue %q already exists", name)}
		}
		return nil, fmt.Errorf("create queue: %w", err)
	}
	q.Counts = map[string]int64{}
	return &q, nil
}

// EnsureQueue creates the queue if it does not exist and returns its row.
func (s *Store) EnsureQueue(ctx context.Context, name string, defaultMaxAttempts int) (*Queue, error) {
	if defaultMaxAttempts == 0 {
		defaultMaxAttempts = 3
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO queues (name, description, default_max_attempts)
		VALUES ($1, '', $2) ON CONFLICT (name) DO NOTHING`, name, defaultMaxAttempts)
	if err != nil {
		return nil, fmt.Errorf("ensure queue: %w", err)
	}
	return s.GetQueue(ctx, name)
}

// GetQueue returns a queue with its state counts.
func (s *Store) GetQueue(ctx context.Context, name string) (*Queue, error) {
	var q Queue
	err := s.pool.QueryRow(ctx, `SELECT name, description, default_max_attempts, created_at FROM queues WHERE name = $1`, name).
		Scan(&q.Name, &q.Description, &q.DefaultMaxAttempts, &q.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, &NotFoundError{Resource: "queue", Key: name}
	}
	if err != nil {
		return nil, fmt.Errorf("get queue: %w", err)
	}
	q.Counts = map[string]int64{}
	rows, err := s.pool.Query(ctx, `SELECT state, count(*) FROM jobs WHERE queue = $1 GROUP BY state`, name)
	if err != nil {
		return nil, fmt.Errorf("queue counts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var n int64
		if err := rows.Scan(&state, &n); err != nil {
			return nil, err
		}
		q.Counts[state] = n
	}
	return &q, rows.Err()
}

// ListQueues returns all queues with their state counts.
func (s *Store) ListQueues(ctx context.Context) ([]Queue, error) {
	rows, err := s.pool.Query(ctx, `SELECT name, description, default_max_attempts, created_at FROM queues ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("list queues: %w", err)
	}
	defer rows.Close()
	out := []Queue{}
	index := map[string]int{}
	for rows.Next() {
		var q Queue
		if err := rows.Scan(&q.Name, &q.Description, &q.DefaultMaxAttempts, &q.CreatedAt); err != nil {
			return nil, err
		}
		q.Counts = map[string]int64{}
		index[q.Name] = len(out)
		out = append(out, q)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	crows, err := s.pool.Query(ctx, `SELECT queue, state, count(*) FROM jobs GROUP BY queue, state`)
	if err != nil {
		return nil, fmt.Errorf("queue counts: %w", err)
	}
	defer crows.Close()
	for crows.Next() {
		var name, state string
		var n int64
		if err := crows.Scan(&name, &state, &n); err != nil {
			return nil, err
		}
		if i, ok := index[name]; ok {
			out[i].Counts[state] = n
		}
	}
	return out, crows.Err()
}

// RegisterWorker records a worker process starting up.
func (s *Store) RegisterWorker(ctx context.Context, id, hostname string, concurrency int) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO workers (id, hostname, concurrency, started_at, last_heartbeat_at, stopped_at)
		VALUES ($1, $2, $3, now(), now(), NULL)
		ON CONFLICT (id) DO UPDATE SET hostname = EXCLUDED.hostname, concurrency = EXCLUDED.concurrency,
			started_at = now(), last_heartbeat_at = now(), stopped_at = NULL`,
		id, hostname, concurrency)
	if err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	return nil
}

// HeartbeatWorker updates the worker liveness timestamp.
func (s *Store) HeartbeatWorker(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE workers SET last_heartbeat_at = now(), stopped_at = NULL WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("heartbeat worker: %w", err)
	}
	return nil
}

// StopWorker marks a worker as cleanly stopped.
func (s *Store) StopWorker(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE workers SET stopped_at = now() WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("stop worker: %w", err)
	}
	return nil
}

// ActiveWindow is how long a worker heartbeat stays valid.
const ActiveWindow = 30 * time.Second

// ListWorkers returns all registered workers. Active is true when the worker
// has not stopped and sent a heartbeat within activeWindow.
func (s *Store) ListWorkers(ctx context.Context, activeWindow time.Duration) ([]Worker, error) {
	if activeWindow <= 0 {
		activeWindow = ActiveWindow
	}
	rows, err := s.pool.Query(ctx, `SELECT id, hostname, started_at, last_heartbeat_at, stopped_at, concurrency,
		(stopped_at IS NULL AND last_heartbeat_at > now() - ($1::bigint * interval '1 microsecond')) AS active
		FROM workers ORDER BY active DESC, last_heartbeat_at DESC`, activeWindow.Microseconds())
	if err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}
	defer rows.Close()
	out := []Worker{}
	for rows.Next() {
		var w Worker
		if err := rows.Scan(&w.ID, &w.Hostname, &w.StartedAt, &w.LastHeartbeatAt, &w.StoppedAt, &w.Concurrency, &w.Active); err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// ActiveWorkerCount returns the number of workers that are currently alive.
func (s *Store) ActiveWorkerCount(ctx context.Context, activeWindow time.Duration) (int, error) {
	if activeWindow <= 0 {
		activeWindow = ActiveWindow
	}
	var n int
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM workers
		WHERE stopped_at IS NULL AND last_heartbeat_at > now() - ($1::bigint * interval '1 microsecond')`,
		activeWindow.Microseconds()).Scan(&n)
	return n, err
}

// validUUID converts a string to UUID or returns a not-found error.
func parseUUID(resource, key string) (uuid.UUID, error) {
	id, err := uuid.Parse(key)
	if err != nil {
		return uuid.Nil, &NotFoundError{Resource: resource, Key: key}
	}
	return id, nil
}
