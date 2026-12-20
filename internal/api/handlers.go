package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/verkstaddev/relayq/internal/store"
	"github.com/google/uuid"
)

var (
	queueNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	kindRe      = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,64}$`)
	validStates = map[string]bool{
		store.StateBlocked: true, store.StateScheduled: true, store.StateQueued: true,
		store.StateRunning: true, store.StateCompleted: true, store.StateFailed: true,
		store.StateDead: true, store.StateCancelled: true,
	}
)

func (s *Server) listQueues(w http.ResponseWriter, r *http.Request) {
	queues, err := s.Store.ListQueues(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queues": queues})
}

type createQueueRequest struct {
	Name               string `json:"name"`
	Description        string `json:"description"`
	DefaultMaxAttempts *int   `json:"default_max_attempts"`
}

func (s *Server) createQueue(w http.ResponseWriter, r *http.Request) {
	var req createQueueRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", err.Error(), nil)
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if !queueNameRe.MatchString(req.Name) {
		writeError(w, http.StatusBadRequest, "validation_error", "name must match ^[a-z0-9][a-z0-9_-]{0,63}$", nil)
		return
	}
	maxAttempts := 3
	if req.DefaultMaxAttempts != nil {
		maxAttempts = *req.DefaultMaxAttempts
	}
	if maxAttempts < 1 || maxAttempts > 100 {
		writeError(w, http.StatusBadRequest, "validation_error", "default_max_attempts must be between 1 and 100", nil)
		return
	}
	if len(req.Description) > 500 {
		writeError(w, http.StatusBadRequest, "validation_error", "description must be 500 characters or fewer", nil)
		return
	}
	q, err := s.Store.CreateQueue(r.Context(), req.Name, req.Description, maxAttempts)
	if err != nil {
		var ve *store.ValidationError
		if errors.As(err, &ve) {
			writeError(w, http.StatusConflict, "queue_exists", ve.Message, nil)
			return
		}
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"queue": q})
}

func (s *Server) getQueue(w http.ResponseWriter, r *http.Request) {
	q, err := s.Store.GetQueue(r.Context(), r.PathValue("name"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queue": q})
}

type enqueueRequest struct {
	Queue          string          `json:"queue"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	DelayMS        int64           `json:"delay_ms"`
	RunAt          *time.Time      `json:"run_at"`
	MaxAttempts    *int            `json:"max_attempts"`
	TimeoutMS      *int            `json:"timeout_ms"`
	IdempotencyKey *string         `json:"idempotency_key"`
	UniqueKey      *string         `json:"unique_key"`
	DependsOn      []string        `json:"depends_on"`
}

func (s *Server) enqueueJob(w http.ResponseWriter, r *http.Request) {
	var req enqueueRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", err.Error(), nil)
		return
	}
	if req.Queue == "" {
		req.Queue = s.DefaultQueue
	}
	if !queueNameRe.MatchString(req.Queue) {
		writeError(w, http.StatusBadRequest, "validation_error", "queue must match ^[a-z0-9][a-z0-9_-]{0,63}$", nil)
		return
	}
	if req.Kind == "" {
		req.Kind = "echo"
	}
	if !kindRe.MatchString(req.Kind) {
		writeError(w, http.StatusBadRequest, "validation_error", "kind must match ^[a-zA-Z0-9._-]{1,64}$", nil)
		return
	}
	if len(req.Payload) > 64*1024 {
		writeError(w, http.StatusBadRequest, "validation_error", "payload must be 64 KiB or smaller", nil)
		return
	}
	if req.IdempotencyKey != nil && (len(*req.IdempotencyKey) == 0 || len(*req.IdempotencyKey) > 200) {
		writeError(w, http.StatusBadRequest, "validation_error", "idempotency_key must be 1 to 200 characters", nil)
		return
	}
	if req.UniqueKey != nil && (len(*req.UniqueKey) == 0 || len(*req.UniqueKey) > 200) {
		writeError(w, http.StatusBadRequest, "validation_error", "unique_key must be 1 to 200 characters", nil)
		return
	}
	if req.RunAt != nil && req.DelayMS > 0 {
		writeError(w, http.StatusBadRequest, "validation_error", "use either delay_ms or run_at, not both", nil)
		return
	}
	if req.RunAt != nil && req.RunAt.Before(time.Now().Add(-time.Hour)) {
		writeError(w, http.StatusBadRequest, "validation_error", "run_at must not be more than one hour in the past", nil)
		return
	}
	if len(req.DependsOn) > 100 {
		writeError(w, http.StatusBadRequest, "validation_error", "depends_on can list at most 100 jobs", nil)
		return
	}
	depIDs := make([]uuid.UUID, 0, len(req.DependsOn))
	for _, d := range req.DependsOn {
		id, err := uuid.Parse(d)
		if err != nil {
			writeError(w, http.StatusBadRequest, "validation_error", fmt.Sprintf("depends_on contains an invalid job id: %s", d), nil)
			return
		}
		depIDs = append(depIDs, id)
	}
	p := store.EnqueueParams{
		Queue: req.Queue, Kind: req.Kind, Payload: req.Payload, Priority: req.Priority,
		DelayMS: req.DelayMS, RunAt: req.RunAt, MaxAttempts: req.MaxAttempts, TimeoutMS: req.TimeoutMS,
		IdempotencyKey: req.IdempotencyKey, UniqueKey: req.UniqueKey, DependsOn: depIDs,
	}
	job, dedup, err := s.Store.Enqueue(r.Context(), p)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if s.Metrics != nil && !dedup {
		s.Metrics.Enqueued.WithLabelValues(job.Queue).Inc()
	}
	status := http.StatusCreated
	if dedup {
		status = http.StatusOK
	}
	writeJSON(w, status, map[string]any{"job": job, "deduplicated": dedup})
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := store.ListFilter{
		Queue:  q.Get("queue"),
		State:  q.Get("state"),
		Search: strings.TrimSpace(q.Get("q")),
	}
	if f.State != "" && !validStates[f.State] {
		writeError(w, http.StatusBadRequest, "validation_error", "state is not a valid job state", nil)
		return
	}
	if f.Search != "" && len(f.Search) > 200 {
		writeError(w, http.StatusBadRequest, "validation_error", "q must be 200 characters or fewer", nil)
		return
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			writeError(w, http.StatusBadRequest, "validation_error", "limit must be between 1 and 200", nil)
			return
		}
		f.Limit = n
	}
	if v := q.Get("offset"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "validation_error", "offset must be zero or positive", nil)
			return
		}
		f.Offset = n
	}
	jobs, total, err := s.Store.ListJobs(r.Context(), f)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 25
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs, "total": total, "limit": limit, "offset": f.Offset})
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	detail, err := s.Store.GetJob(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": detail})
}

func (s *Server) cancelJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.Store.CancelJob(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": job})
}

func (s *Server) retryJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.Store.RetryJob(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": job})
}

func (s *Server) enqueueWorkflow(w http.ResponseWriter, r *http.Request) {
	var req store.WorkflowParams
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", err.Error(), nil)
		return
	}
	if req.Queue != "" && !queueNameRe.MatchString(req.Queue) {
		writeError(w, http.StatusBadRequest, "validation_error", "queue must match ^[a-z0-9][a-z0-9_-]{0,63}$", nil)
		return
	}
	res, err := s.Store.EnqueueWorkflow(r.Context(), req)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if s.Metrics != nil {
		for _, j := range res.Jobs {
			s.Metrics.Enqueued.WithLabelValues(j.Queue).Inc()
		}
	}
	writeJSON(w, http.StatusCreated, map[string]any{"workflow": res})
}

func (s *Server) listWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.Store.ListWorkers(r.Context(), store.ActiveWindow)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": workers, "active_window_seconds": int(store.ActiveWindow.Seconds())})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	st, err := s.Store.Stats(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}
