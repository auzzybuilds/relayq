// Command worker runs a relayq worker process.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/auzzybuilds/relayq/internal/config"
	"github.com/auzzybuilds/relayq/internal/logging"
	"github.com/auzzybuilds/relayq/internal/metrics"
	"github.com/auzzybuilds/relayq/internal/store"
	"github.com/auzzybuilds/relayq/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "relayq worker:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load("worker")
	if err != nil {
		return err
	}
	log := logging.New(cfg.LogLevel, "relayq-worker")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}

	hostname, _ := os.Hostname()
	r := &worker.Runner{
		Store:             store.New(pool, log),
		Log:               log,
		Metrics:           metrics.New(),
		WorkerID:          cfg.WorkerID,
		Hostname:          hostname,
		Concurrency:       cfg.WorkerConcurrency,
		Lease:             cfg.LeaseDuration,
		HeartbeatInterval: cfg.HeartbeatInterval,
		PollInterval:      cfg.PollInterval,
		ShutdownTimeout:   cfg.ShutdownTimeout,
		RetryBase:         cfg.RetryBase,
		RetryMax:          cfg.RetryMax,
		Handlers:          worker.DefaultHandlers(),
	}
	return r.Run(ctx)
}
