package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/auzzybuilds/relayq/internal/store"
)

func TestDefaultHandlers(t *testing.T) {
	h := DefaultHandlers()
	names := h.Names()
	want := []string{"echo", "fail", "flaky", "sleep"}
	if len(names) != len(want) {
		t.Fatalf("names: %v", names)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("names: %v, want %v", names, want)
		}
	}
	ctx := context.Background()

	res, err := h["echo"](ctx, &store.Job{Payload: json.RawMessage(`{"hello":"world"}`)})
	if err != nil || string(res) != `{"hello":"world"}` {
		t.Fatalf("echo: %s %v", res, err)
	}

	start := time.Now()
	res, err = h["sleep"](ctx, &store.Job{Payload: json.RawMessage(`{"ms":25}`)})
	if err != nil || string(res) != `{"slept_ms":25}` {
		t.Fatalf("sleep: %s %v", res, err)
	}
	if time.Since(start) < 20*time.Millisecond {
		t.Fatalf("sleep returned too early: %s", time.Since(start))
	}

	// Cancellation interrupts sleep.
	cctx, cancel := context.WithCancel(ctx)
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	_, err = h["sleep"](cctx, &store.Job{Payload: json.RawMessage(`{"ms":5000}`)})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("sleep cancel: want context.Canceled, got %v", err)
	}

	if _, err := h["sleep"](ctx, &store.Job{Payload: json.RawMessage(`{"ms":999999}`)}); err == nil {
		t.Fatal("sleep should reject ms above 60000")
	}
	if _, err := h["sleep"](ctx, &store.Job{Payload: json.RawMessage(`{`)}); err == nil {
		t.Fatal("sleep should reject bad JSON")
	}

	if _, err := h["fail"](ctx, &store.Job{}); err == nil || !strings.Contains(err.Error(), "simulated") {
		t.Fatalf("fail handler: %v", err)
	}

	if _, err := h["flaky"](ctx, &store.Job{Attempt: 1, Payload: json.RawMessage(`{"fail_until_attempt":1}`)}); err == nil {
		t.Fatal("flaky should fail on attempt 1")
	}
	res, err = h["flaky"](ctx, &store.Job{Attempt: 2, Payload: json.RawMessage(`{"fail_until_attempt":1}`)})
	if err != nil || !strings.Contains(string(res), `"attempt":2`) {
		t.Fatalf("flaky attempt 2: %s %v", res, err)
	}
	if _, err := h["flaky"](ctx, &store.Job{Payload: json.RawMessage(`[`)}); err == nil {
		t.Fatal("flaky should reject bad JSON")
	}
}
