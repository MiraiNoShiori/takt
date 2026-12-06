package notify

import (
	"sync"
	"time"
)

// SlidingWindowLimiter bounds alert frequency per key (e.g. job_id:channel_id)
// to prevent alert storms during flapping or persistent failures.
type SlidingWindowLimiter struct {
	window time.Duration
	max    int

	mu      sync.Mutex
	history map[string][]time.Time
}

func NewSlidingWindowLimiter(window time.Duration, max int) *SlidingWindowLimiter {
	if window <= 0 {
		window = 5 * time.Minute
	}
	if max <= 0 {
		max = 3
	}
	return &SlidingWindowLimiter{
		window:  window,
		max:     max,
		history: make(map[string][]time.Time),
	}
}

// Allow records an event at now and returns true if it stays within the window quota.
func (l *SlidingWindowLimiter) Allow(key string, now time.Time) bool {
	if l == nil {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	cutoff := now.Add(-l.window)
	ts := l.history[key]
	kept := ts[:0]
	for _, t := range ts {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	if len(kept) >= l.max {
		l.history[key] = kept
		return false
	}
	kept = append(kept, now)
	l.history[key] = kept
	return true
}
