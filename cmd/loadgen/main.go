// Command loadgen is a repeatable HTTP load generator for relayq.
//
// It creates a fresh queue through the API, enqueues N jobs over HTTP, waits
// for workers to drain them, then reads latency percentiles from Postgres and
// prints a single result line plus an optional JSON report.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type result struct {
	Label              string  `json:"label"`
	Queue              string  `json:"queue"`
	Jobs               int     `json:"jobs_requested"`
	Enqueued           int     `json:"jobs_enqueued"`
	EnqueueErrors      int     `json:"enqueue_errors"`
	EnqueueSeconds     float64 `json:"enqueue_seconds"`
	EnqueuePerSec      float64 `json:"enqueue_per_sec"`
	Completed          int     `json:"completed"`
	Dead               int     `json:"dead"`
	Failed             int     `json:"failed"`
	DrainSeconds       float64 `json:"drain_seconds"`
	ThroughputPerSec   float64 `json:"throughput_per_sec"`
	PickupP50MS        float64 `json:"pickup_p50_ms"`
	PickupP95MS        float64 `json:"pickup_p95_ms"`
	PickupP99MS        float64 `json:"pickup_p99_ms"`
	ProcessingP50MS    float64 `json:"processing_p50_ms"`
	LoadgenPeakRSSMB   float64 `json:"loadgen_peak_rss_mb"`
	WorkersPeakRSSMB   float64 `json:"workers_peak_rss_mb"`
	WorkersPIDCount    int     `json:"workers_pid_count"`
	WorkersConcurrency int     `json:"workers_concurrency"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		apiURL      = flag.String("api", "http://127.0.0.1:8080", "relayq API base URL")
		dbURL       = flag.String("database-url", "postgres://relayq:relayq@127.0.0.1:5432/relayq?sslmode=disable", "Postgres URL used to read latencies")
		jobs        = flag.Int("jobs", 1000, "number of jobs to enqueue")
		conc        = flag.Int("enqueue-concurrency", 32, "concurrent HTTP enqueue clients")
		label       = flag.String("label", "", "label for this run")
		kind        = flag.String("kind", "echo", "job kind")
		payload     = flag.String("payload", `{"bench":true}`, "job payload JSON")
		timeout     = flag.Duration("timeout", 5*time.Minute, "maximum time to wait for the queue to drain")
		rssPids     = flag.String("rss-pids", "", "comma-separated worker PIDs for RSS sampling")
		rssPidFile  = flag.String("rss-pid-file", "", "file containing worker PIDs (one or more per line, re-read while sampling)")
		readyFile   = flag.String("ready-file", "", "create this file after the enqueue phase finishes (to start workers on a full backlog)")
		workerSlots = flag.Int("worker-slots", 0, "total worker concurrency for the report")
		jsonOut     = flag.Bool("json", false, "print the result as JSON only")
	)
	flag.Parse()
	if *jobs < 1 || *conc < 1 {
		return errors.New("-jobs and -enqueue-concurrency must be positive")
	}
	if !json.Valid([]byte(*payload)) {
		return errors.New("-payload must be valid JSON")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, *dbURL)
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}

	queue := fmt.Sprintf("bench-%d", time.Now().UnixNano())
	if len(queue) > 60 {
		queue = queue[:60]
	}
	client := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *conc + 4,
			MaxIdleConnsPerHost: *conc + 4,
			MaxConnsPerHost:     *conc + 4,
		},
	}
	if err := createQueue(ctx, client, *apiURL, queue); err != nil {
		return err
	}

	staticPids := parsePIDs(*rssPids)
	readPids := func() []int {
		pids := append([]int{}, staticPids...)
		if *rssPidFile != "" {
			if b, err := os.ReadFile(*rssPidFile); err == nil {
				pids = append(pids, parsePIDs(strings.Join(strings.Fields(string(b)), ","))...)
			}
		}
		return pids
	}
	stopSample := make(chan struct{})
	sampleDone := make(chan struct{})
	var stopOnce sync.Once
	stopSampling := func() { stopOnce.Do(func() { close(stopSample) }) }
	var peakWorkersRSS float64
	go func() {
		defer close(sampleDone)
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stopSample:
				return
			case <-t.C:
				sum := 0.0
				for _, pid := range readPids() {
					sum += procRSSMB(pid)
				}
				if sum > peakWorkersRSS {
					peakWorkersRSS = sum
				}
			}
		}
	}()
	defer func() {
		stopSampling()
		<-sampleDone
	}()

	res := result{Label: *label, Queue: queue, Jobs: *jobs, WorkersConcurrency: *workerSlots}

	// Enqueue phase.
	start := time.Now()
	var next int64
	var enqErr atomic.Int64
	var wg sync.WaitGroup
	body := fmt.Sprintf(`{"queue":%q,"kind":%q,"payload":%s}`, queue, *kind, *payload)
	for i := 0; i < *conc; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n := atomic.AddInt64(&next, 1)
				if n > int64(*jobs) {
					return
				}
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(*apiURL, "/")+"/api/v1/jobs", bytes.NewBufferString(body))
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				if err != nil {
					enqErr.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
					enqErr.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	enqElapsed := time.Since(start)
	res.EnqueueSeconds = round3(enqElapsed.Seconds())
	res.EnqueueErrors = int(enqErr.Load())
	res.Enqueued = *jobs - res.EnqueueErrors
	if res.Enqueued == 0 {
		return fmt.Errorf("no jobs were enqueued (%d errors)", res.EnqueueErrors)
	}
	res.EnqueuePerSec = round1(float64(res.Enqueued) / enqElapsed.Seconds())
	if *readyFile != "" {
		if err := os.WriteFile(*readyFile, []byte("ready\n"), 0o644); err != nil {
			return fmt.Errorf("write ready file: %w", err)
		}
	}

	// Drain phase: wait until every job in the queue reached a terminal state.
	deadline := time.Now().Add(*timeout)
	for {
		var done, dead, failed int
		err := pool.QueryRow(ctx, `SELECT
				count(*) FILTER (WHERE state = 'completed'),
				count(*) FILTER (WHERE state = 'dead'),
				count(*) FILTER (WHERE state = 'failed')
			FROM jobs WHERE queue = $1`, queue).Scan(&done, &dead, &failed)
		if err != nil {
			return fmt.Errorf("poll completion: %w", err)
		}
		res.Completed, res.Dead, res.Failed = done, dead, failed
		if done+dead+failed >= res.Enqueued {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for queue to drain: completed=%d dead=%d failed=%d of %d", done, dead, failed, res.Enqueued)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	stopSampling()
	<-sampleDone

	// Latency and timing from Postgres.
	var minStart, maxFinish *time.Time
	var pickupP50, pickupP95, pickupP99, avgProc float64
	err = pool.QueryRow(ctx, `SELECT MIN(j.started_at), MAX(j.finished_at) FROM jobs j WHERE j.queue = $1`, queue).Scan(&minStart, &maxFinish)
	if err != nil {
		return fmt.Errorf("read window: %w", err)
	}
	err = pool.QueryRow(ctx, `SELECT
			COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (ja.started_at - j.created_at)) * 1000), 0),
			COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (ja.started_at - j.created_at)) * 1000), 0),
			COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (ja.started_at - j.created_at)) * 1000), 0),
			COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (j.finished_at - j.started_at)) * 1000), 0)
		FROM jobs j JOIN job_attempts ja ON ja.job_id = j.id AND ja.attempt = 1
		WHERE j.queue = $1`, queue).Scan(&pickupP50, &pickupP95, &pickupP99, &avgProc)
	if err != nil {
		return fmt.Errorf("read latencies: %w", err)
	}
	res.PickupP50MS = round2(pickupP50)
	res.PickupP95MS = round2(pickupP95)
	res.PickupP99MS = round2(pickupP99)
	res.ProcessingP50MS = round2(avgProc)
	if minStart != nil && maxFinish != nil {
		drain := maxFinish.Sub(*minStart).Seconds()
		res.DrainSeconds = round3(drain)
		if drain > 0 {
			res.ThroughputPerSec = round1(float64(res.Completed) / drain)
		}
	}
	res.LoadgenPeakRSSMB = round1(procPeakRSSMB(os.Getpid()))
	res.WorkersPeakRSSMB = round1(peakWorkersRSS)
	res.WorkersPIDCount = len(readPids())

	// Remove benchmark queue only when it is empty of non-terminal jobs.
	_, _ = pool.Exec(context.Background(), `DELETE FROM jobs WHERE queue = $1`, queue)
	_, _ = pool.Exec(context.Background(), `DELETE FROM queues WHERE name = $1`, queue)

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(res)
	}
	fmt.Printf("label=%s queue=%s jobs=%d enqueued=%d enqueue_errors=%d\n", res.Label, res.Queue, res.Jobs, res.Enqueued, res.EnqueueErrors)
	fmt.Printf("enqueue_per_sec=%.1f (%.3fs) throughput_per_sec=%.1f (%.3fs drain) completed=%d dead=%d\n",
		res.EnqueuePerSec, res.EnqueueSeconds, res.ThroughputPerSec, res.DrainSeconds, res.Completed, res.Dead)
	fmt.Printf("pickup_latency_ms p50=%.2f p95=%.2f p99=%.2f processing_p50_ms=%.2f\n",
		res.PickupP50MS, res.PickupP95MS, res.PickupP99MS, res.ProcessingP50MS)
	fmt.Printf("loadgen_peak_rss_mb=%.1f workers_peak_rss_mb=%.1f workers=%d worker_slots=%d\n",
		res.LoadgenPeakRSSMB, res.WorkersPeakRSSMB, res.WorkersPIDCount, res.WorkersConcurrency)
	return nil
}

func createQueue(ctx context.Context, client *http.Client, apiURL, name string) error {
	body, _ := json.Marshal(map[string]any{"name": name, "description": "loadgen benchmark queue", "default_max_attempts": 3})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(apiURL, "/")+"/api/v1/queues", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("create queue: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("create queue: status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return nil
}

func parsePIDs(s string) []int {
	var out []int
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if n, err := strconv.Atoi(p); err == nil && n > 0 {
			out = append(out, n)
		}
	}
	return out
}

func procRSSMB(pid int) float64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			f := strings.Fields(line)
			if len(f) >= 2 {
				kb, _ := strconv.ParseFloat(f[1], 64)
				return kb / 1024
			}
		}
	}
	return 0
}

func procPeakRSSMB(pid int) float64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmHWM:") {
			f := strings.Fields(line)
			if len(f) >= 2 {
				kb, _ := strconv.ParseFloat(f[1], 64)
				return kb / 1024
			}
		}
	}
	return 0
}

func round1(v float64) float64 { return float64(int64(v*10+0.5)) / 10 }
func round2(v float64) float64 { return float64(int64(v*100+0.5)) / 100 }
func round3(v float64) float64 { return float64(int64(v*1000+0.5)) / 1000 }
