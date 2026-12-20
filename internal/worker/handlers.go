package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/verkstaddev/relayq/internal/store"
)

// Handler executes one job. A nil error means success and result is stored on
// the job. Returning an error fails the attempt and triggers retry logic.
type Handler func(ctx context.Context, job *store.Job) (json.RawMessage, error)

// Registry maps job kinds to handlers.
type Registry map[string]Handler

// DefaultHandlers returns the built-in demo handlers. Real deployments register
// their own handlers on the same interface.
//
//   - echo: returns the payload unchanged.
//   - sleep: waits payload.ms milliseconds (max 60000), then returns {"slept_ms": ms}.
//   - fail: always fails. Useful for dead-letter tests.
//   - flaky: fails while job.Attempt <= payload.fail_until_attempt, then succeeds.
func DefaultHandlers() Registry {
	return Registry{
		"echo": func(_ context.Context, job *store.Job) (json.RawMessage, error) {
			out := make(json.RawMessage, len(job.Payload))
			copy(out, job.Payload)
			return out, nil
		},
		"sleep": func(ctx context.Context, job *store.Job) (json.RawMessage, error) {
			var p struct {
				MS int `json:"ms"`
			}
			if len(job.Payload) > 0 {
				if err := json.Unmarshal(job.Payload, &p); err != nil {
					return nil, fmt.Errorf("sleep payload: %w", err)
				}
			}
			if p.MS < 0 || p.MS > 60000 {
				return nil, fmt.Errorf("sleep ms must be between 0 and 60000")
			}
			t := time.NewTimer(time.Duration(p.MS) * time.Millisecond)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-t.C:
			}
			return json.RawMessage(fmt.Sprintf(`{"slept_ms":%d}`, p.MS)), nil
		},
		"fail": func(_ context.Context, _ *store.Job) (json.RawMessage, error) {
			return nil, fmt.Errorf("simulated permanent failure")
		},
		"flaky": func(_ context.Context, job *store.Job) (json.RawMessage, error) {
			var p struct {
				FailUntilAttempt int `json:"fail_until_attempt"`
			}
			if len(job.Payload) > 0 {
				if err := json.Unmarshal(job.Payload, &p); err != nil {
					return nil, fmt.Errorf("flaky payload: %w", err)
				}
			}
			if job.Attempt <= p.FailUntilAttempt {
				return nil, fmt.Errorf("simulated failure on attempt %d (fail_until_attempt=%d)", job.Attempt, p.FailUntilAttempt)
			}
			return json.RawMessage(fmt.Sprintf(`{"ok":true,"attempt":%d}`, job.Attempt)), nil
		},
	}
}

// Names returns the registered kind names in sorted order.
func (r Registry) Names() []string {
	names := make([]string, 0, len(r))
	for k := range r {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}
