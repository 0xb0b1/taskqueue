package worker

import (
	"testing"
	"time"
)

func TestExponentialBackoff_Duration(t *testing.T) {
	backoff := NewExponentialBackoff(time.Second, time.Minute, 2.0)

	tests := []struct {
		attempt  int
		minWant  time.Duration
		maxWant  time.Duration
	}{
		{0, 750 * time.Millisecond, 1250 * time.Millisecond},  // ~1s ± 25%
		{1, 1500 * time.Millisecond, 2500 * time.Millisecond}, // ~2s ± 25%
		{2, 3 * time.Second, 5 * time.Second},                  // ~4s ± 25%
		{3, 6 * time.Second, 10 * time.Second},                 // ~8s ± 25%
	}

	for _, tt := range tests {
		t.Run("", func(t *testing.T) {
			got := backoff.Duration(tt.attempt)
			if got < tt.minWant || got > tt.maxWant {
				t.Errorf("attempt %d: got %v, want between %v and %v",
					tt.attempt, got, tt.minWant, tt.maxWant)
			}
		})
	}
}

func TestExponentialBackoff_MaxCapped(t *testing.T) {
	backoff := NewExponentialBackoff(time.Second, 10*time.Second, 2.0)

	// At attempt 10, without cap: 2^10 * 1s = 1024s
	// With cap: should be around 10s (± 25% jitter)
	got := backoff.Duration(10)

	maxAllowed := 12500 * time.Millisecond // 10s + 25%
	if got > maxAllowed {
		t.Errorf("got %v, should be capped at ~%v", got, maxAllowed)
	}
}

func TestDefaultBackoff(t *testing.T) {
	backoff := DefaultBackoff()

	if backoff.InitialInterval != time.Second {
		t.Errorf("got initial interval %v, want 1s", backoff.InitialInterval)
	}

	if backoff.MaxInterval != 5*time.Minute {
		t.Errorf("got max interval %v, want 5m", backoff.MaxInterval)
	}

	if backoff.Multiplier != 2.0 {
		t.Errorf("got multiplier %v, want 2.0", backoff.Multiplier)
	}
}
