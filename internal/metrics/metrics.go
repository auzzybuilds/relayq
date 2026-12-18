// Package metrics defines Prometheus metrics and the DB-backed collector.
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds every custom metric for one process.
type Metrics struct {
	Registry        *prometheus.Registry
	Enqueued        *prometheus.CounterVec
	Processed       *prometheus.CounterVec
	ProcessDuration *prometheus.HistogramVec
	Reclaimed       *prometheus.CounterVec
	LeaseLost       prometheus.Counter
	HTTPRequests    *prometheus.CounterVec
	HTTPDuration    *prometheus.HistogramVec
}

// New builds a registry with Go runtime, process and relayq metrics.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	m := &Metrics{
		Registry: reg,
		Enqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relayq_jobs_enqueued_total",
			Help: "Jobs accepted by the enqueue API, deduplicated jobs excluded.",
		}, []string{"queue"}),
		Processed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relayq_jobs_processed_total",
			Help: "Job processing outcomes by queue and outcome (completed, retried, dead, cancelled, lost).",
		}, []string{"queue", "outcome"}),
		ProcessDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "relayq_job_processing_seconds",
			Help:    "Time spent executing a job handler.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"queue", "outcome"}),
		Reclaimed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relayq_leases_reclaimed_total",
			Help: "Expired worker leases reclaimed, by result (requeued, dead).",
		}, []string{"result"}),
		LeaseLost: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relayq_lease_lost_total",
			Help: "Times a worker lost a lease before it could record a result.",
		}),
		HTTPRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relayq_http_requests_total",
			Help: "HTTP requests handled by the API.",
		}, []string{"method", "route", "status"}),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "relayq_http_request_duration_seconds",
			Help:    "HTTP request latency.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "route"}),
	}
	reg.MustRegister(m.Enqueued, m.Processed, m.ProcessDuration, m.Reclaimed, m.LeaseLost, m.HTTPRequests, m.HTTPDuration)
	return m
}

// Handler returns the Prometheus scrape handler for /metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// DBCollector exposes job counts per queue and state, plus active workers,
// as gauges computed at scrape time.
type DBCollector struct {
	pool        *pgxpool.Pool
	log         *slog.Logger
	descJobs    *prometheus.Desc
	descWorkers *prometheus.Desc
}

// NewDBCollector creates a collector that reads from Postgres on each scrape.
func NewDBCollector(pool *pgxpool.Pool, log *slog.Logger) *DBCollector {
	return &DBCollector{
		pool: pool,
		log:  log,
		descJobs: prometheus.NewDesc("relayq_jobs",
			"Current number of jobs by queue and state.", []string{"queue", "state"}, nil),
		descWorkers: prometheus.NewDesc("relayq_workers_active",
			"Workers with a fresh heartbeat and no stop timestamp.", nil, nil),
	}
}

// Describe implements prometheus.Collector.
func (c *DBCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.descJobs
	ch <- c.descWorkers
}

// Collect implements prometheus.Collector.
func (c *DBCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	rows, err := c.pool.Query(ctx, `SELECT queue, state, count(*) FROM jobs GROUP BY queue, state`)
	if err != nil {
		if c.log != nil {
			c.log.Warn("metrics: query jobs failed", "error", err)
		}
		return
	}
	defer rows.Close()
	for rows.Next() {
		var queue, state string
		var n int64
		if err := rows.Scan(&queue, &state, &n); err != nil {
			return
		}
		ch <- prometheus.MustNewConstMetric(c.descJobs, prometheus.GaugeValue, float64(n), queue, state)
	}
	if rows.Err() != nil {
		return
	}

	var workers int
	if err := c.pool.QueryRow(ctx, `SELECT count(*) FROM workers
		WHERE stopped_at IS NULL AND last_heartbeat_at > now() - interval '30 seconds'`).Scan(&workers); err != nil {
		if c.log != nil {
			c.log.Warn("metrics: query workers failed", "error", err)
		}
		return
	}
	ch <- prometheus.MustNewConstMetric(c.descWorkers, prometheus.GaugeValue, float64(workers))
}
