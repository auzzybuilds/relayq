package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load("api")
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.DefaultQueue != "default" || cfg.LeaseDuration != 30*time.Second ||
		cfg.HeartbeatInterval != 10*time.Second || cfg.WorkerConcurrency != 4 || !cfg.AutoMigrate {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.DatabaseURL != DefaultDatabaseURL {
		t.Fatalf("unexpected database url: %s", cfg.DatabaseURL)
	}
	if len(cfg.CORSOrigins) != 2 || cfg.CORSOrigins[0] != "http://localhost:5173" {
		t.Fatalf("unexpected cors origins: %v", cfg.CORSOrigins)
	}
	if cfg.WorkerID == "" {
		t.Fatal("worker id should have a generated default")
	}
	if !strings.Contains(cfg.WorkerID, "-") {
		t.Fatalf("worker id should include a random suffix: %s", cfg.WorkerID)
	}
}

func TestLoadEnvOverrides(t *testing.T) {
	t.Setenv("RELAYQ_HTTP_ADDR", "127.0.0.1:9090")
	t.Setenv("RELAYQ_DATABASE_URL", "postgresql://u:p@db:5432/relayq")
	t.Setenv("RELAYQ_LOG_LEVEL", "debug")
	t.Setenv("RELAYQ_CORS_ORIGINS", "https://ops.example.com, http://localhost:5173")
	t.Setenv("RELAYQ_AUTO_MIGRATE", "false")
	t.Setenv("RELAYQ_DEFAULT_QUEUE", "emails")
	t.Setenv("RELAYQ_LEASE_DURATION", "45s")
	t.Setenv("RELAYQ_HEARTBEAT_INTERVAL", "5s")
	t.Setenv("RELAYQ_SHUTDOWN_TIMEOUT", "20s")
	t.Setenv("RELAYQ_WORKER_ID", "worker-42")
	t.Setenv("RELAYQ_WORKER_CONCURRENCY", "12")
	t.Setenv("RELAYQ_POLL_INTERVAL", "50ms")
	t.Setenv("RELAYQ_RETRY_BASE", "250ms")
	t.Setenv("RELAYQ_RETRY_MAX", "30s")

	cfg, err := Load("worker")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.HTTPAddr != "127.0.0.1:9090" || cfg.LogLevel != "debug" || cfg.AutoMigrate || cfg.DefaultQueue != "emails" ||
		cfg.LeaseDuration != 45*time.Second || cfg.HeartbeatInterval != 5*time.Second || cfg.WorkerID != "worker-42" ||
		cfg.WorkerConcurrency != 12 || cfg.PollInterval != 50*time.Millisecond || cfg.RetryBase != 250*time.Millisecond ||
		cfg.RetryMax != 30*time.Second || cfg.ShutdownTimeout != 20*time.Second {
		t.Fatalf("overrides not applied: %+v", cfg)
	}
	if len(cfg.CORSOrigins) != 2 || cfg.CORSOrigins[0] != "https://ops.example.com" || cfg.CORSOrigins[1] != "http://localhost:5173" {
		t.Fatalf("cors list: %v", cfg.CORSOrigins)
	}
}

func TestValidationRejectsBadValues(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		role string
		want string
	}{
		{"bad url", map[string]string{"RELAYQ_DATABASE_URL": "mysql://x"}, "api", "RELAYQ_DATABASE_URL"},
		{"bad log level", map[string]string{"RELAYQ_LOG_LEVEL": "trace"}, "api", "RELAYQ_LOG_LEVEL"},
		{"empty addr", map[string]string{"RELAYQ_HTTP_ADDR": " "}, "api", "RELAYQ_HTTP_ADDR"},
		{"empty queue", map[string]string{"RELAYQ_DEFAULT_QUEUE": " "}, "api", "RELAYQ_DEFAULT_QUEUE"},
		{"short lease", map[string]string{"RELAYQ_LEASE_DURATION": "500ms"}, "worker", "RELAYQ_LEASE_DURATION"},
		{"heartbeat >= lease", map[string]string{"RELAYQ_LEASE_DURATION": "5s", "RELAYQ_HEARTBEAT_INTERVAL": "5s"}, "worker", "RELAYQ_HEARTBEAT_INTERVAL"},
		{"bad duration", map[string]string{"RELAYQ_SHUTDOWN_TIMEOUT": "soon"}, "api", "RELAYQ_SHUTDOWN_TIMEOUT"},
		{"bad poll", map[string]string{"RELAYQ_POLL_INTERVAL": "1ms"}, "worker", "RELAYQ_POLL_INTERVAL"},
		{"retry max < base", map[string]string{"RELAYQ_RETRY_BASE": "2s", "RELAYQ_RETRY_MAX": "1s"}, "worker", "RELAYQ_RETRY_MAX"},
		{"zero concurrency", map[string]string{"RELAYQ_WORKER_CONCURRENCY": "0"}, "worker", "RELAYQ_WORKER_CONCURRENCY"},
		{"huge concurrency", map[string]string{"RELAYQ_WORKER_CONCURRENCY": "5000"}, "worker", "RELAYQ_WORKER_CONCURRENCY"},
		{"bad cors", map[string]string{"RELAYQ_CORS_ORIGINS": "ftp://x"}, "api", "RELAYQ_CORS_ORIGINS"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			_, err := Load(tc.role)
			if err == nil {
				t.Fatalf("expected error mentioning %s", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q should mention %s", err.Error(), tc.want)
			}
		})
	}
}

func TestWorkerConcurrencyIgnoredForAPI(t *testing.T) {
	t.Setenv("RELAYQ_WORKER_CONCURRENCY", "0")
	if _, err := Load("api"); err != nil {
		t.Fatalf("api should not validate worker concurrency: %v", err)
	}
	if _, err := Load("worker"); err == nil {
		t.Fatal("worker should reject concurrency 0")
	}
}
