package simulator

import (
	"math"
	"math/rand/v2"
	"time"
)

// ExponentialBackoffWithJitter computes a capped exponential backoff duration with full jitter
// (AWS Architecture Blog "Full Jitter" strategy) for resilient TCU cellular reconnection (RNF-05).
func ExponentialBackoffWithJitter(attempt int, base, maxDelay time.Duration) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	if maxDelay < base {
		maxDelay = 30 * time.Second
	}

	exp := math.Pow(2, float64(min(attempt, 16)))
	ceiling := time.Duration(float64(base) * exp)
	if ceiling > maxDelay || ceiling <= 0 {
		ceiling = maxDelay
	}
	if ceiling <= time.Millisecond {
		return ceiling
	}
	// Full jitter: uniform random in [base/2, ceiling]
	minDelay := base / 2
	if minDelay >= ceiling {
		return ceiling
	}
	jitterRange := int64(ceiling - minDelay)
	return minDelay + time.Duration(rand.Int64N(jitterRange+1))
}
