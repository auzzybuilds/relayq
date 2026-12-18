// Package retry computes exponential backoff delays for failed jobs.
package retry

import "time"

// Backoff returns base * 2^(attempt-1), capped at max. attempt starts at 1 for
// the first failure.
func Backoff(attempt int, base, max time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		base = time.Second
	}
	if max <= 0 {
		max = 5 * time.Minute
	}
	d := base
	for i := 1; i < attempt; i++ {
		if d >= max/2 {
			return max
		}
		d *= 2
	}
	if d > max {
		return max
	}
	return d
}

// Jitter returns v plus up to 20% of v, using frac in [0,1). The result never
// exceeds max when max > 0.
func Jitter(v time.Duration, frac float64, max time.Duration) time.Duration {
	if frac < 0 {
		frac = 0
	}
	if frac >= 1 {
		frac = 0.999
	}
	out := v + time.Duration(float64(v)*0.2*frac)
	if max > 0 && out > max {
		out = max
	}
	return out
}
