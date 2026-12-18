package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/auzzybuilds/relayq/internal/metrics"
	"github.com/auzzybuilds/relayq/internal/store"
	"github.com/auzzybuilds/relayq/internal/testdb"
)

func newTestServer(t *testing.T) (*store.Store, http.Handler) {
	t.Helper()
	pool := testdb.Open(t)
	st := store.New(pool, nil)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := metrics.New()
	m.Registry.MustRegister(metrics.NewDBCollector(pool, log))
	srv := New(st, log, m, []string{"http://localhost:5173"}, "default")
	return st, srv.Handler()
}

type apiResponse struct {
	Status int
	Body   map[string]any
	Raw    string
	Header http.Header
}

func call(t *testing.T, h http.Handler, method, path, body string, headers map[string]string) apiResponse {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	resp := apiResponse{Status: rec.Code, Raw: rec.Body.String(), Header: rec.Header()}
	if strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
		_ = json.Unmarshal(rec.Body.Bytes(), &resp.Body)
	}
	return resp
}

func jstr(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestHealthReadyAndMetrics(t *testing.T) {
	st, h := newTestServer(t)

	r := call(t, h, http.MethodGet, "/healthz", "", nil)
	if r.Status != 200 || r.Body["status"] != "ok" {
		t.Fatalf("healthz: %d %s", r.Status, r.Raw)
	}
	r = call(t, h, http.MethodGet, "/readyz", "", nil)
	if r.Status != 200 || r.Body["status"] != "ready" {
		t.Fatalf("readyz: %d %s", r.Status, r.Raw)
	}

	// Create traffic so metrics have values.
	if st.RegisterWorker(context.Background(), "w-metrics", "host", 2) != nil {
		t.Fatal("register worker")
	}
	if _, _, err := st.Enqueue(context.Background(), store.EnqueueParams{}); err != nil {
		t.Fatal(err)
	}
	_ = call(t, h, http.MethodGet, "/api/v1/stats", "", nil)

	r = call(t, h, http.MethodGet, "/metrics", "", nil)
	if r.Status != 200 {
		t.Fatalf("metrics status: %d", r.Status)
	}
	for _, want := range []string{
		"relayq_http_requests_total",
		"relayq_http_request_duration_seconds_bucket",
		`relayq_jobs{queue="default",state="queued"} 1`,
		"relayq_workers_active 1",
		"go_goroutines",
		"process_resident_memory_bytes",
	} {
		if !strings.Contains(r.Raw, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}
}

func TestQueueAPI(t *testing.T) {
	_, h := newTestServer(t)

	r := call(t, h, http.MethodGet, "/api/v1/queues", "", nil)
	if r.Status != 200 {
		t.Fatalf("list queues: %d %s", r.Status, r.Raw)
	}
	queues := r.Body["queues"].([]any)
	if len(queues) != 1 { // default from migration
		t.Fatalf("expected default queue, got %v", queues)
	}

	r = call(t, h, http.MethodPost, "/api/v1/queues", `{"name":"emails","description":"outbound emails","default_max_attempts":5}`, nil)
	if r.Status != 201 {
		t.Fatalf("create queue: %d %s", r.Status, r.Raw)
	}
	q := r.Body["queue"].(map[string]any)
	if q["name"] != "emails" || q["default_max_attempts"].(float64) != 5 {
		t.Fatalf("queue body: %v", q)
	}

	r = call(t, h, http.MethodPost, "/api/v1/queues", `{"name":"emails"}`, nil)
	if r.Status != 409 {
		t.Fatalf("duplicate queue: want 409, got %d %s", r.Status, r.Raw)
	}
	r = call(t, h, http.MethodPost, "/api/v1/queues", `{"name":"Bad Name!"}`, nil)
	if r.Status != 400 {
		t.Fatalf("invalid queue name: want 400, got %d", r.Status)
	}
	r = call(t, h, http.MethodPost, "/api/v1/queues", `{"name":"x","default_max_attempts":0}`, nil)
	if r.Status != 400 {
		t.Fatalf("invalid default_max_attempts: want 400, got %d", r.Status)
	}
	r = call(t, h, http.MethodPost, "/api/v1/queues", `{"name":"x","bogus":true}`, nil)
	if r.Status != 400 {
		t.Fatalf("unknown field: want 400, got %d", r.Status)
	}

	r = call(t, h, http.MethodGet, "/api/v1/queues/emails", "", nil)
	if r.Status != 200 || r.Body["queue"].(map[string]any)["description"] != "outbound emails" {
		t.Fatalf("get queue: %d %s", r.Status, r.Raw)
	}
	r = call(t, h, http.MethodGet, "/api/v1/queues/nope", "", nil)
	if r.Status != 404 {
		t.Fatalf("missing queue: want 404, got %d", r.Status)
	}
	if r.Body["error"].(map[string]any)["code"] != "not_found" {
		t.Fatalf("error shape: %s", r.Raw)
	}
}

func TestEnqueueGetListAndErrors(t *testing.T) {
	_, h := newTestServer(t)

	r := call(t, h, http.MethodPost, "/api/v1/jobs", `{"kind":"echo","payload":{"to":"a@example.com"},"priority":5}`, nil)
	if r.Status != 201 {
		t.Fatalf("enqueue: %d %s", r.Status, r.Raw)
	}
	if r.Body["deduplicated"] != false {
		t.Fatalf("deduplicated flag: %s", r.Raw)
	}
	job := r.Body["job"].(map[string]any)
	id := job["id"].(string)
	if job["state"] != "queued" || job["queue"] != "default" || job["priority"].(float64) != 5 {
		t.Fatalf("job body: %v", job)
	}

	// Idempotent enqueue returns 200 with the same job.
	first := call(t, h, http.MethodPost, "/api/v1/jobs", `{"kind":"echo","idempotency_key":"req-1","payload":{"n":1}}`, nil)
	if first.Status != 201 {
		t.Fatalf("first idempotent: %d", first.Status)
	}
	second := call(t, h, http.MethodPost, "/api/v1/jobs", `{"kind":"echo","idempotency_key":"req-1","payload":{"n":2}}`, nil)
	if second.Status != 200 || second.Body["deduplicated"] != true {
		t.Fatalf("second idempotent: %d %s", second.Status, second.Raw)
	}
	if second.Body["job"].(map[string]any)["id"] != first.Body["job"].(map[string]any)["id"] {
		t.Fatalf("idempotent enqueue returned a different job")
	}

	// Unique key conflict returns 409 with the existing job id.
	u1 := call(t, h, http.MethodPost, "/api/v1/jobs", `{"kind":"echo","unique_key":"daily-report"}`, nil)
	if u1.Status != 201 {
		t.Fatalf("unique enqueue: %d %s", u1.Status, u1.Raw)
	}
	u2 := call(t, h, http.MethodPost, "/api/v1/jobs", `{"kind":"echo","unique_key":"daily-report"}`, nil)
	if u2.Status != 409 {
		t.Fatalf("unique conflict: want 409, got %d %s", u2.Status, u2.Raw)
	}
	errObj := u2.Body["error"].(map[string]any)
	if errObj["code"] != "unique_conflict" {
		t.Fatalf("conflict code: %s", u2.Raw)
	}
	details := errObj["details"].(map[string]any)
	if details["existing_job_id"] != u1.Body["job"].(map[string]any)["id"] {
		t.Fatalf("existing_job_id mismatch: %s", u2.Raw)
	}

	// Validation and bad input.
	bad := []string{
		`{`,
		`{"queue":"missing","kind":"echo"}`,
		`{"kind":"echo","unknown":1}`,
		`{"kind":"echo","priority":9999}`,
		`{"kind":"echo","delay_ms":5,"run_at":"2030-01-01T00:00:00Z"}`,
		`{"kind":"echo","depends_on":["not-a-uuid"]}`,
		`{"kind":"echo","payload":"not-an-object"}`, // payload must be JSON; a JSON string is valid JSON though
	}
	for i, body := range bad {
		resp := call(t, h, http.MethodPost, "/api/v1/jobs", body, nil)
		if i == len(bad)-1 {
			// A JSON string is valid JSON and accepted; documented as any JSON value.
			if resp.Status != 201 {
				t.Fatalf("payload string should be accepted: %d %s", resp.Status, resp.Raw)
			}
			continue
		}
		if resp.Status != 400 && resp.Status != 404 {
			t.Fatalf("bad body %d (%s): want 4xx, got %d %s", i, body, resp.Status, resp.Raw)
		}
	}

	// Get job detail includes attempts array.
	r = call(t, h, http.MethodGet, "/api/v1/jobs/"+id, "", nil)
	if r.Status != 200 {
		t.Fatalf("get job: %d %s", r.Status, r.Raw)
	}
	detail := r.Body["job"].(map[string]any)
	if detail["id"] != id {
		t.Fatalf("get job id: %v", detail["id"])
	}
	if _, ok := detail["attempts"].([]any); !ok {
		t.Fatalf("attempts should be an array: %s", r.Raw)
	}
	if r = call(t, h, http.MethodGet, "/api/v1/jobs/not-a-uuid", "", nil); r.Status != 404 {
		t.Fatalf("bad id: want 404, got %d", r.Status)
	}
	if r = call(t, h, http.MethodGet, "/api/v1/jobs/00000000-0000-0000-0000-000000000000", "", nil); r.Status != 404 {
		t.Fatalf("missing id: want 404, got %d", r.Status)
	}

	// List with filters, search and pagination.
	r = call(t, h, http.MethodGet, "/api/v1/jobs?queue=default&state=queued", "", nil)
	if r.Status != 200 {
		t.Fatalf("list jobs: %d %s", r.Status, r.Raw)
	}
	total := r.Body["total"].(float64)
	if total < 4 {
		t.Fatalf("expected at least 4 queued jobs, got %v", total)
	}
	r = call(t, h, http.MethodGet, "/api/v1/jobs?q=a@example.com", "", nil)
	if r.Status != 200 || r.Body["total"].(float64) != 1 {
		t.Fatalf("search payload: %d %s", r.Status, r.Raw)
	}
	r = call(t, h, http.MethodGet, "/api/v1/jobs?q=daily-report", "", nil)
	if r.Status != 200 || r.Body["total"].(float64) != 1 {
		t.Fatalf("search unique key: %d %s", r.Status, r.Raw)
	}
	r = call(t, h, http.MethodGet, "/api/v1/jobs?limit=2&offset=1", "", nil)
	if r.Status != 200 || len(r.Body["jobs"].([]any)) != 2 {
		t.Fatalf("pagination: %d %s", r.Status, r.Raw)
	}
	for _, q := range []string{"?state=bogus", "?limit=0", "?limit=999", "?offset=-1"} {
		if resp := call(t, h, http.MethodGet, "/api/v1/jobs"+q, "", nil); resp.Status != 400 {
			t.Fatalf("bad query %s: want 400, got %d", q, resp.Status)
		}
	}

	// Cancel and retry through the API.
	r = call(t, h, http.MethodPost, "/api/v1/jobs/"+id+"/cancel", "", nil)
	if r.Status != 200 || r.Body["job"].(map[string]any)["state"] != "cancelled" {
		t.Fatalf("cancel: %d %s", r.Status, r.Raw)
	}
	r = call(t, h, http.MethodPost, "/api/v1/jobs/"+id+"/cancel", "", nil)
	if r.Status != 409 {
		t.Fatalf("cancel twice: want 409, got %d %s", r.Status, r.Raw)
	}
	r = call(t, h, http.MethodPost, "/api/v1/jobs/"+id+"/retry", "", nil)
	if r.Status != 200 || r.Body["job"].(map[string]any)["state"] != "queued" {
		t.Fatalf("retry: %d %s", r.Status, r.Raw)
	}
	r = call(t, h, http.MethodPost, "/api/v1/jobs/"+id+"/retry", "", nil)
	if r.Status != 409 {
		t.Fatalf("retry queued: want 409, got %d %s", r.Status, r.Raw)
	}
}

func TestDelayedJobCreateAndWorkflowAPI(t *testing.T) {
	st, h := newTestServer(t)

	r := call(t, h, http.MethodPost, "/api/v1/jobs", `{"kind":"echo","delay_ms":60000,"max_attempts":2,"timeout_ms":5000,"priority":1}`, nil)
	if r.Status != 201 {
		t.Fatalf("delayed enqueue: %d %s", r.Status, r.Raw)
	}
	job := r.Body["job"].(map[string]any)
	if job["state"] != "scheduled" || job["max_attempts"].(float64) != 2 || job["timeout_ms"].(float64) != 5000 {
		t.Fatalf("delayed job: %v", job)
	}

	// Record the first job id to use as an explicit dependency.
	depID := job["id"].(string)
	body := fmt.Sprintf(`{"queue":"default","kind":"echo","depends_on":[%q]}`, depID)
	r = call(t, h, http.MethodPost, "/api/v1/jobs", body, nil)
	if r.Status != 201 || r.Body["job"].(map[string]any)["state"] != "blocked" {
		t.Fatalf("dependent job: %d %s", r.Status, r.Raw)
	}

	wf := `{"name":"etl","steps":[{"name":"extract"},{"name":"transform","depends_on":["extract"]},{"name":"load","depends_on":["transform"]}]}`
	r = call(t, h, http.MethodPost, "/api/v1/workflows", wf, nil)
	if r.Status != 201 {
		t.Fatalf("workflow: %d %s", r.Status, r.Raw)
	}
	w := r.Body["workflow"].(map[string]any)
	if len(w["jobs"].([]any)) != 3 || w["id"] == "" {
		t.Fatalf("workflow body: %s", r.Raw)
	}
	cycle := `{"name":"bad","steps":[{"name":"a","depends_on":["b"]},{"name":"b","depends_on":["a"]}]}`
	if r = call(t, h, http.MethodPost, "/api/v1/workflows", cycle, nil); r.Status != 400 {
		t.Fatalf("workflow cycle: want 400, got %d %s", r.Status, r.Raw)
	}
	if r = call(t, h, http.MethodPost, "/api/v1/workflows", `{"name":"bad"}`, nil); r.Status != 400 {
		t.Fatalf("empty workflow: want 400, got %d", r.Status)
	}
	if r = call(t, h, http.MethodPost, "/api/v1/workflows", `{"name":"bad","queue":"nope","steps":[{"name":"a"}]}`, nil); r.Status != 404 {
		t.Fatalf("workflow missing queue: want 404, got %d", r.Status)
	}

	// Stats reflect the new jobs.
	r = call(t, h, http.MethodGet, "/api/v1/stats", "", nil)
	if r.Status != 200 {
		t.Fatalf("stats: %d %s", r.Status, r.Raw)
	}
	totals := r.Body["totals"].(map[string]any)
	if totals["queued"].(float64) < 1 || totals["scheduled"].(float64) != 1 {
		t.Fatalf("stats totals: %v", totals)
	}
	if _, ok := r.Body["timeline"].([]any); !ok {
		t.Fatalf("timeline missing: %s", r.Raw)
	}
	if _, ok := r.Body["throughput"].(map[string]any); !ok {
		t.Fatalf("throughput missing: %s", r.Raw)
	}

	// Workers endpoint.
	if err := st.RegisterWorker(context.Background(), "w-api", "host-api", 3); err != nil {
		t.Fatal(err)
	}
	r = call(t, h, http.MethodGet, "/api/v1/workers", "", nil)
	if r.Status != 200 {
		t.Fatalf("workers: %d %s", r.Status, r.Raw)
	}
	workers := r.Body["workers"].([]any)
	if len(workers) != 1 || workers[0].(map[string]any)["active"] != true {
		t.Fatalf("workers body: %s", r.Raw)
	}
}

func TestCORSAndMiddleware(t *testing.T) {
	_, h := newTestServer(t)

	// Preflight from an allowed origin.
	r := call(t, h, http.MethodOptions, "/api/v1/jobs", "", map[string]string{
		"Origin":                        "http://localhost:5173",
		"Access-Control-Request-Method": "POST",
	})
	if r.Status != 204 {
		t.Fatalf("preflight: want 204, got %d", r.Status)
	}
	if got := r.Header.Get("Access-Control-Allow-Origin"); got != "http://localhost:5173" {
		t.Fatalf("allow origin: %q", got)
	}
	if r.Header.Get("Access-Control-Allow-Methods") == "" || r.Header.Get("Access-Control-Allow-Headers") == "" {
		t.Fatalf("cors headers missing: %v", r.Header)
	}

	// Actual request from an allowed origin.
	r = call(t, h, http.MethodGet, "/api/v1/queues", "", map[string]string{"Origin": "http://localhost:5173"})
	if r.Status != 200 || r.Header.Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
		t.Fatalf("cors get: %d %v", r.Status, r.Header)
	}
	if !strings.Contains(strings.Join(r.Header.Values("Vary"), ","), "Origin") {
		t.Fatalf("Vary should include Origin: %v", r.Header.Values("Vary"))
	}
	if r.Header.Get("X-Request-ID") == "" {
		t.Fatal("X-Request-ID response header missing")
	}

	// Request from a disallowed origin gets no allow-origin header.
	r = call(t, h, http.MethodGet, "/api/v1/queues", "", map[string]string{"Origin": "http://evil.example"})
	if r.Status != 200 {
		t.Fatalf("disallowed origin status: %d", r.Status)
	}
	if got := r.Header.Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("disallowed origin got allow-origin %q", got)
	}

	// Custom request id is echoed back.
	r = call(t, h, http.MethodGet, "/healthz", "", map[string]string{"X-Request-ID": "req-abc"})
	if r.Header.Get("X-Request-ID") != "req-abc" {
		t.Fatalf("request id not echoed: %q", r.Header.Get("X-Request-ID"))
	}

	// Unknown route is a 404.
	r = call(t, h, http.MethodGet, "/api/v1/unknown", "", nil)
	if r.Status != 404 {
		t.Fatalf("unknown route: want 404, got %d", r.Status)
	}
}

func TestPanicRecovery(t *testing.T) {
	st, h := newTestServer(t)
	_ = st
	// Wrap the panic into the router by calling recoverer directly with a panicking handler.
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := &Server{Log: log}
	panicking := s.recoverer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("test panic")
	}))
	req := httptest.NewRequest(http.MethodGet, "/boom", nil)
	rec := httptest.NewRecorder()
	panicking.ServeHTTP(rec, req)
	if rec.Code != 500 || !strings.Contains(rec.Body.String(), "internal_error") {
		t.Fatalf("panic recovery: %d %s", rec.Code, rec.Body.String())
	}
	_ = h
}
