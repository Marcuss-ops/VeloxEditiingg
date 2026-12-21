package worker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velox-worker-agent/pkg/config"
)

// TestPhaseLimiterEnforcesConfiguredConcurrency pins the R7 invariant:
// a saturated limiter admits exactly the configured number of concurrent
// holders — not fewer (capacity wasted) and not more (overload).
func TestPhaseLimiterEnforcesConfiguredConcurrency(t *testing.T) {
	for _, max := range []int{1, 2, 3} {
		limiter := newPhaseLimiter(max)
		var inFlight, peak atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < max+2; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := limiter.Acquire(context.Background()); err != nil {
					t.Errorf("Acquire with max=%d: %v", max, err)
					return
				}
				current := inFlight.Add(1)
				for {
					observed := peak.Load()
					if current <= observed || peak.CompareAndSwap(observed, current) {
						break
					}
				}
				time.Sleep(15 * time.Millisecond)
				inFlight.Add(-1)
				limiter.Release()
			}()
		}
		wg.Wait()
		if got := peak.Load(); got != int32(max) {
			t.Fatalf("max=%d observed peak concurrency = %d, want %d", max, got, max)
		}
		if active, reportedMax := limiter.Stats(); active != 0 || reportedMax != max {
			t.Fatalf("stats after drain = (%d, %d), want (0, %d)", active, reportedMax, max)
		}
	}
}

// TestPhaseLimiterCancelledWaiterDoesNotLeakSlot: a waiter that gives up
// returns ctx.Err() and leaves the held slot intact.
func TestPhaseLimiterCancelledWaiterDoesNotLeakSlot(t *testing.T) {
	limiter := newPhaseLimiter(1)
	if err := limiter.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := limiter.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("saturated Acquire err = %v, want context deadline exceeded", err)
	}
	if active, max := limiter.Stats(); active != 1 || max != 1 {
		t.Fatalf("stats after cancelled waiter = (%d, %d), want (1, 1)", active, max)
	}
	limiter.Release()
	if err := limiter.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire after release: %v", err)
	}
	limiter.Release()
}

// TestPhaseLimiterSetMaxWakesBlockedWaiter: raising the cap through
// SetMax immediately admits a blocked waiter instead of waiting for a
// Release that may never come.
func TestPhaseLimiterSetMaxWakesBlockedWaiter(t *testing.T) {
	limiter := newPhaseLimiter(1)
	if err := limiter.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	acquired := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		acquired <- limiter.Acquire(ctx)
	}()
	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-acquired:
		t.Fatalf("waiter acquired before SetMax with err=%v", err)
	default:
	}
	limiter.SetMax(2)
	if err := <-acquired; err != nil {
		t.Fatalf("waiter not admitted after SetMax(2): %v", err)
	}
	if active, max := limiter.Stats(); active != 2 || max != 2 {
		t.Fatalf("stats after SetMax = (%d, %d), want (2, 2)", active, max)
	}
	limiter.Release()
	limiter.Release()
}

// TestPhaseLimiterNilIsNoop: nil receivers tolerate Acquire/Release/SetMax
// (lite deployments without per-phase limits).
func TestPhaseLimiterNilIsNoop(t *testing.T) {
	var limiter *phaseLimiter
	if err := limiter.Acquire(context.Background()); err != nil {
		t.Fatalf("nil Acquire err = %v", err)
	}
	limiter.Release()
	limiter.SetMax(4)
	if active, max := limiter.Stats(); active != 0 || max != 0 {
		t.Fatalf("nil Stats = (%d, %d), want (0, 0)", active, max)
	}
}

// TestCapacitySnapshotMatchesEnforcedLimiter: the diagnostic snapshot and
// the limiter that actually admits work agree on configured max and live
// occupancy (the ticket's "snapshot != enforcement" gap).
func TestCapacitySnapshotMatchesEnforcedLimiter(t *testing.T) {
	w := &Worker{
		config: &config.WorkerConfig{RenderSlots: 2, PrefetchSlots: 1, PublisherSlots: 3, MaxActiveJobs: 4},
		phaseLimiters: map[TaskPhase]*phaseLimiter{
			PhaseRender:    newPhaseLimiter(2),
			PhasePrefetch:  newPhaseLimiter(1),
			PhasePublisher: newPhaseLimiter(3),
		},
	}
	if err := w.phaseLimiters[PhaseRender].Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	snap := w.capacitySnapshot(PhaseRender)
	if snap.RenderSlots != 2 || snap.ActiveRender != 1 {
		t.Fatalf("render snapshot = slots %d active %d, want 2/1", snap.RenderSlots, snap.ActiveRender)
	}
	if snap.PrefetchSlots != 1 || snap.ActivePrefetch != 0 {
		t.Fatalf("prefetch snapshot = slots %d active %d, want 1/0", snap.PrefetchSlots, snap.ActivePrefetch)
	}
	if !snap.PhaseAvailable {
		t.Fatalf("render phase reported unavailable with 1/2 slots used")
	}
	if err := w.phaseLimiters[PhaseRender].Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	snap = w.capacitySnapshot(PhaseRender)
	if snap.ActiveRender != 2 || snap.PhaseAvailable {
		t.Fatalf("saturated render snapshot = active %d available %t, want 2/false", snap.ActiveRender, snap.PhaseAvailable)
	}
}
