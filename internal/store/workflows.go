package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// WorkflowStep is one step in a workflow. DependsOn lists step names that must
// complete before this step becomes runnable.
type WorkflowStep struct {
	Name        string          `json:"name"`
	Kind        string          `json:"kind,omitempty"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	Priority    int             `json:"priority,omitempty"`
	DelayMS     int64           `json:"delay_ms,omitempty"`
	MaxAttempts *int            `json:"max_attempts,omitempty"`
	TimeoutMS   *int            `json:"timeout_ms,omitempty"`
	DependsOn   []string        `json:"depends_on,omitempty"`
}

// WorkflowParams describes a DAG of jobs to create atomically.
type WorkflowParams struct {
	Name  string         `json:"name"`
	Queue string         `json:"queue,omitempty"`
	Steps []WorkflowStep `json:"steps"`
}

// WorkflowResult is returned after creating a workflow.
type WorkflowResult struct {
	ID    uuid.UUID `json:"id"`
	Name  string    `json:"name"`
	Queue string    `json:"queue"`
	Jobs  []*Job    `json:"jobs"`
}

// EnqueueWorkflow validates a DAG and inserts all of its jobs in one
// transaction. Steps with dependencies start blocked and are unlocked when
// their dependencies complete.
func (s *Store) EnqueueWorkflow(ctx context.Context, p WorkflowParams) (*WorkflowResult, error) {
	if p.Queue == "" {
		p.Queue = "default"
	}
	if len(p.Steps) == 0 {
		return nil, &ValidationError{Field: "steps", Message: "at least one step is required"}
	}
	if len(p.Steps) > 100 {
		return nil, &ValidationError{Field: "steps", Message: "at most 100 steps are allowed"}
	}
	byName := map[string]int{}
	for i, st := range p.Steps {
		if st.Name == "" {
			return nil, &ValidationError{Field: fmt.Sprintf("steps[%d].name", i), Message: "must not be empty"}
		}
		if _, dup := byName[st.Name]; dup {
			return nil, &ValidationError{Field: fmt.Sprintf("steps[%d].name", i), Message: fmt.Sprintf("duplicate step name %q", st.Name)}
		}
		byName[st.Name] = i
		if len(st.Payload) > 0 && !json.Valid(st.Payload) {
			return nil, &ValidationError{Field: fmt.Sprintf("steps[%d].payload", i), Message: "must be valid JSON"}
		}
		if st.Priority < -1000 || st.Priority > 1000 {
			return nil, &ValidationError{Field: fmt.Sprintf("steps[%d].priority", i), Message: "must be between -1000 and 1000"}
		}
		if st.DelayMS < 0 {
			return nil, &ValidationError{Field: fmt.Sprintf("steps[%d].delay_ms", i), Message: "must not be negative"}
		}
		if st.MaxAttempts != nil && (*st.MaxAttempts < 1 || *st.MaxAttempts > 100) {
			return nil, &ValidationError{Field: fmt.Sprintf("steps[%d].max_attempts", i), Message: "must be between 1 and 100"}
		}
		if st.TimeoutMS != nil && (*st.TimeoutMS < 100 || *st.TimeoutMS > 3600000) {
			return nil, &ValidationError{Field: fmt.Sprintf("steps[%d].timeout_ms", i), Message: "must be between 100 and 3600000"}
		}
	}
	for i, st := range p.Steps {
		for _, dep := range st.DependsOn {
			if dep == st.Name {
				return nil, &ValidationError{Field: fmt.Sprintf("steps[%d].depends_on", i), Message: "a step cannot depend on itself"}
			}
			if _, ok := byName[dep]; !ok {
				return nil, &ValidationError{Field: fmt.Sprintf("steps[%d].depends_on", i), Message: fmt.Sprintf("unknown step %q", dep)}
			}
		}
	}
	if err := detectCycle(p.Steps, byName); err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var queueDefaultMax int
	if err := tx.QueryRow(ctx, `SELECT default_max_attempts FROM queues WHERE name = $1`, p.Queue).Scan(&queueDefaultMax); err != nil {
		if err.Error() == "no rows in result set" {
			return nil, &NotFoundError{Resource: "queue", Key: p.Queue}
		}
		return nil, fmt.Errorf("load queue: %w", err)
	}

	workflowID := uuid.New()
	stepIDs := map[string]uuid.UUID{}
	jobs := make([]*Job, 0, len(p.Steps))
	for _, st := range p.Steps {
		id := uuid.New()
		stepIDs[st.Name] = id
		kind := st.Kind
		if kind == "" {
			kind = "echo"
		}
		payload := st.Payload
		if len(payload) == 0 {
			payload = json.RawMessage(`{}`)
		}
		maxAttempts := queueDefaultMax
		if st.MaxAttempts != nil {
			maxAttempts = *st.MaxAttempts
		}
		timeoutMS := 30000
		if st.TimeoutMS != nil {
			timeoutMS = *st.TimeoutMS
		}
		state := StateQueued
		runAt := time.Now()
		if len(st.DependsOn) > 0 {
			state = StateBlocked
		} else if st.DelayMS > 0 {
			state = StateScheduled
			runAt = time.Now().Add(time.Duration(st.DelayMS) * time.Millisecond)
		}
		step := st.Name
		job, err := scanJob(tx.QueryRow(ctx, `INSERT INTO jobs AS j
			(id, queue, kind, payload, state, priority, run_at, max_attempts, timeout_ms, workflow_id, workflow_step)
			VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8, $9, $10, $11)
			RETURNING `+jobColumns,
			id, p.Queue, kind, string(payload), state, st.Priority, runAt, maxAttempts, timeoutMS, workflowID, &step))
		if err != nil {
			return nil, fmt.Errorf("insert workflow step %q: %w", st.Name, err)
		}
		jobs = append(jobs, job)
	}
	for i, st := range p.Steps {
		deps := make([]uuid.UUID, 0, len(st.DependsOn))
		for _, dep := range st.DependsOn {
			deps = append(deps, stepIDs[dep])
		}
		if len(deps) > 0 {
			if err := insertDependencies(ctx, tx, jobs[i].ID, deps); err != nil {
				return nil, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit workflow: %w", err)
	}
	return &WorkflowResult{ID: workflowID, Name: p.Name, Queue: p.Queue, Jobs: jobs}, nil
}

func detectCycle(steps []WorkflowStep, byName map[string]int) error {
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make([]int, len(steps))
	var visit func(i int) error
	visit = func(i int) error {
		color[i] = gray
		for _, dep := range steps[i].DependsOn {
			j := byName[dep]
			switch color[j] {
			case gray:
				return &ValidationError{Field: "steps", Message: "dependency cycle detected at step " + steps[j].Name}
			case white:
				if err := visit(j); err != nil {
					return err
				}
			}
		}
		color[i] = black
		return nil
	}
	for i := range steps {
		if color[i] == white {
			if err := visit(i); err != nil {
				return err
			}
		}
	}
	return nil
}
