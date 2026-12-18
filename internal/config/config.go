// Package config loads relayq configuration from environment variables.
package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime settings for the API server and the worker.
type Config struct {
	HTTPAddr          string
	DatabaseURL       string
	LogLevel          string
	CORSOrigins       []string
	AutoMigrate       bool
	DefaultQueue      string
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	ShutdownTimeout   time.Duration
	WorkerID          string
	WorkerConcurrency int
	PollInterval      time.Duration
	RetryBase         time.Duration
	RetryMax          time.Duration
}

const (
	DefaultDatabaseURL = "postgres://relayq:relayq@localhost:5432/relayq?sslmode=disable"
	DefaultHTTPAddr    = ":8080"
)

// Load reads configuration from the process environment and validates it.
// role is "api" or "worker" and is used only to build a sensible default worker ID.
func Load(role string) (Config, error) {
	c := Config{
		HTTPAddr:          env("RELAYQ_HTTP_ADDR", DefaultHTTPAddr),
		DatabaseURL:       env("RELAYQ_DATABASE_URL", DefaultDatabaseURL),
		LogLevel:          strings.ToLower(env("RELAYQ_LOG_LEVEL", "info")),
		CORSOrigins:       splitList(env("RELAYQ_CORS_ORIGINS", "http://localhost:5173,http://localhost:3000")),
		AutoMigrate:       envBool("RELAYQ_AUTO_MIGRATE", true),
		DefaultQueue:      env("RELAYQ_DEFAULT_QUEUE", "default"),
		LeaseDuration:     envDuration("RELAYQ_LEASE_DURATION", 30*time.Second),
		HeartbeatInterval: envDuration("RELAYQ_HEARTBEAT_INTERVAL", 10*time.Second),
		ShutdownTimeout:   envDuration("RELAYQ_SHUTDOWN_TIMEOUT", 15*time.Second),
		WorkerID:          env("RELAYQ_WORKER_ID", ""),
		WorkerConcurrency: envInt("RELAYQ_WORKER_CONCURRENCY", 4),
		PollInterval:      envDuration("RELAYQ_POLL_INTERVAL", 200*time.Millisecond),
		RetryBase:         envDuration("RELAYQ_RETRY_BASE", time.Second),
		RetryMax:          envDuration("RELAYQ_RETRY_MAX", 5*time.Minute),
	}

	if err := c.Validate(role); err != nil {
		return Config{}, err
	}
	if c.WorkerID == "" {
		c.WorkerID = defaultWorkerID()
	}
	return c, nil
}

// Validate checks that every setting is usable. It returns an error that names the bad variable.
func (c Config) Validate(role string) error {
	var errs []string
	if strings.TrimSpace(c.HTTPAddr) == "" {
		errs = append(errs, "RELAYQ_HTTP_ADDR must not be empty")
	}
	if !strings.HasPrefix(c.DatabaseURL, "postgres://") && !strings.HasPrefix(c.DatabaseURL, "postgresql://") {
		errs = append(errs, "RELAYQ_DATABASE_URL must be a postgres:// or postgresql:// URL")
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, "RELAYQ_LOG_LEVEL must be one of debug, info, warn, error")
	}
	if strings.TrimSpace(c.DefaultQueue) == "" {
		errs = append(errs, "RELAYQ_DEFAULT_QUEUE must not be empty")
	}
	if c.LeaseDuration < time.Second {
		errs = append(errs, "RELAYQ_LEASE_DURATION must be at least 1s")
	}
	if c.HeartbeatInterval < 100*time.Millisecond {
		errs = append(errs, "RELAYQ_HEARTBEAT_INTERVAL must be at least 100ms")
	}
	if c.HeartbeatInterval >= c.LeaseDuration {
		errs = append(errs, "RELAYQ_HEARTBEAT_INTERVAL must be shorter than RELAYQ_LEASE_DURATION")
	}
	if c.ShutdownTimeout < time.Second {
		errs = append(errs, "RELAYQ_SHUTDOWN_TIMEOUT must be at least 1s")
	}
	if c.PollInterval < 10*time.Millisecond {
		errs = append(errs, "RELAYQ_POLL_INTERVAL must be at least 10ms")
	}
	if c.RetryBase < 10*time.Millisecond {
		errs = append(errs, "RELAYQ_RETRY_BASE must be at least 10ms")
	}
	if c.RetryMax < c.RetryBase {
		errs = append(errs, "RELAYQ_RETRY_MAX must be greater than or equal to RELAYQ_RETRY_BASE")
	}
	if role == "worker" {
		if c.WorkerConcurrency < 1 || c.WorkerConcurrency > 1024 {
			errs = append(errs, "RELAYQ_WORKER_CONCURRENCY must be between 1 and 1024")
		}
	}
	for _, o := range c.CORSOrigins {
		if o == "*" {
			continue
		}
		if !strings.HasPrefix(o, "http://") && !strings.HasPrefix(o, "https://") {
			errs = append(errs, fmt.Sprintf("RELAYQ_CORS_ORIGINS entry %q must start with http:// or https://", o))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("invalid configuration: %s", strings.Join(errs, "; "))
	}
	return nil
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "worker"
	}
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return host
	}
	return host + "-" + hex.EncodeToString(b)
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return strings.TrimSpace(v)
	}
	return def
}

func envBool(key string, def bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return def
	}
	return b
}

func envInt(key string, def int) int {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return def
	}
	return n
}

func envDuration(key string, def time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		return -1
	}
	return d
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
