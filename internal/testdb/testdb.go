// Package testdb opens the real Postgres test database used by integration
// tests. It is only imported from _test.go files.
package testdb

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/auzzybuilds/relayq/internal/migrate"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultURL is used when RELAYQ_TEST_DATABASE_URL is not set.
const DefaultURL = "postgres://relayq:relayq@127.0.0.1:5432/relayq_test?sslmode=disable"

// gateLockID serializes test packages that share one test database. Go runs
// test binaries in parallel; each package resets the schema, so they must not
// overlap. The lock is session-scoped and released when the process exits.
const gateLockID int64 = 0x72656c6179717465

var (
	gateOnce sync.Once
	gateConn *pgx.Conn
	gateErr  error
)

func acquireGate(dsn string) error {
	gateOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		gateConn, gateErr = pgx.Connect(ctx, dsn)
		if gateErr != nil {
			return
		}
		_, gateErr = gateConn.Exec(ctx, "SELECT pg_advisory_lock($1)", gateLockID)
	})
	return gateErr
}

// Open connects to Postgres, wait-locks the shared test database, resets the
// schema and applies migrations. It fails the test when the database is
// unreachable so CI cannot pass silently.
func Open(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("RELAYQ_TEST_DATABASE_URL")
	if dsn == "" {
		dsn = DefaultURL
	}
	if err := acquireGate(dsn); err != nil {
		t.Fatalf("connect test database %s: %v (start it with: docker compose up -d postgres)", dsn, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("test postgres is not reachable at %s: %v (start it with: docker compose up -d postgres)", dsn, err)
	}
	if err := migrate.Reset(ctx, pool); err != nil {
		t.Fatalf("reset schema: %v", err)
	}
	if err := migrate.Up(ctx, pool, nil); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return pool
}
