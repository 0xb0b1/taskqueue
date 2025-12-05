package worker

import (
	"math"
	"math/rand"
	"time"
)

type ExponentialBackoff struct {
	InitialInterval time.Duration
	MaxInterval     time.Duration
	Multiplier      float64
}

func NewExponentialBackoff(initial, max time.Duration, multiplier float64) *ExponentialBackoff {
	return &ExponentialBackoff{
		InitialInterval: initial,
		MaxInterval:     max,
		Multiplier:      multiplier,
	}
}

// Duration calculates the backoff duration for a given retry attempt.
// Uses exponential backoff with jitter to prevent thundering herd.
func (b *ExponentialBackoff) Duration(attempt int) time.Duration {
	if attempt <= 0 {
		return b.InitialInterval
	}

	// Calculate exponential backoff
	backoff := float64(b.InitialInterval) * math.Pow(b.Multiplier, float64(attempt))

	// Cap at max interval
	if backoff > float64(b.MaxInterval) {
		backoff = float64(b.MaxInterval)
	}

	// Add jitter (±25%)
	jitter := backoff * 0.25 * (rand.Float64()*2 - 1)
	backoff += jitter

	return time.Duration(backoff)
}

// DefaultBackoff returns a backoff with sensible defaults:
// - Initial: 1 second
// - Max: 5 minutes
// - Multiplier: 2x
func DefaultBackoff() *ExponentialBackoff {
	return NewExponentialBackoff(time.Second, 5*time.Minute, 2.0)
}
