package retry

import (
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	base := 100 * time.Millisecond
	max := time.Second
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{-3, 100 * time.Millisecond},
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{3, 400 * time.Millisecond},
		{4, 800 * time.Millisecond},
		{5, time.Second},
		{50, time.Second},
	}
	for _, tc := range cases {
		if got := Backoff(tc.attempt, base, max); got != tc.want {
			t.Errorf("Backoff(%d) = %s, want %s", tc.attempt, got, tc.want)
		}
	}
	if got := Backoff(3, 0, 0); got != 4*time.Second {
		t.Errorf("defaults: got %s, want 4s", got)
	}
}

func TestJitter(t *testing.T) {
	v := 100 * time.Millisecond
	if got := Jitter(v, 0, 0); got != v {
		t.Fatalf("frac 0 = %s, want %s", got, v)
	}
	for _, frac := range []float64{-1, 0.2, 0.5, 0.99, 1.5} {
		got := Jitter(v, frac, 0)
		if got < v || got > v+v/5 {
			t.Errorf("Jitter(frac=%v) = %s, want within [%s, %s]", frac, got, v, v+v/5)
		}
	}
	if got := Jitter(time.Second, 0.99, 900*time.Millisecond); got != 900*time.Millisecond {
		t.Errorf("max cap: got %s, want 900ms", got)
	}
}
