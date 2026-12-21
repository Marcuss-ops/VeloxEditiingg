package worker

import (
	"context"
	"sync"
)

// phaseLimiter is the execution-time reservation behind render/prefetch
// phase admission. capacitySnapshot is only a view; this object owns slots.
type phaseLimiter struct {
	mu     sync.Mutex
	max    int
	active int
	wake   chan struct{}
}

func newPhaseLimiter(max int) *phaseLimiter {
	if max < 1 {
		max = 1
	}
	return &phaseLimiter{max: max, wake: make(chan struct{})}
}

func (l *phaseLimiter) signalLocked() { close(l.wake); l.wake = make(chan struct{}) }

func (l *phaseLimiter) Acquire(ctx context.Context) error {
	if l == nil {
		return nil
	}
	for {
		l.mu.Lock()
		if l.active < l.max {
			l.active++
			l.mu.Unlock()
			return nil
		}
		wake := l.wake
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		}
	}
}

func (l *phaseLimiter) Release() {
	if l == nil {
		return
	}
	l.mu.Lock()
	if l.active > 0 {
		l.active--
	}
	l.signalLocked()
	l.mu.Unlock()
}

func (l *phaseLimiter) SetMax(max int) {
	if l == nil || max < 1 {
		return
	}
	l.mu.Lock()
	l.max = max
	l.signalLocked()
	l.mu.Unlock()
}

func (l *phaseLimiter) Stats() (active, max int) {
	if l == nil {
		return 0, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.active, l.max
}
