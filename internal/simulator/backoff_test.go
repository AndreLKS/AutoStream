package simulator

import (
	"testing"
	"time"
)

func TestExponentialBackoffWithJitterBounds(t *testing.T) {
	base := 500 * time.Millisecond
	maxDelay := 10 * time.Second

	for attempt := 0; attempt <= 12; attempt++ {
		for i := 0; i < 20; i++ {
			d := ExponentialBackoffWithJitter(attempt, base, maxDelay)
			if d < base/2 || d > maxDelay {
				t.Fatalf("attempt %d produced out-of-bounds backoff %s (expected [%s, %s])", attempt, d, base/2, maxDelay)
			}
		}
	}
}
