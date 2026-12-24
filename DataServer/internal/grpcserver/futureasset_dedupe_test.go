package grpcserver

import (
	"testing"
	"time"

	"velox-shared/futureasset"
)

func TestFuturePlanContentHashIgnoresVolatileEnvelope(t *testing.T) {
	base := futureasset.Plan{
		Version:     1,
		PlanID:      "plan-a",
		WorkerID:    "w1",
		GeneratedAt: time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC),
		ExpiresAt:   time.Date(2026, 12, 24, 10, 5, 0, 0, time.UTC),
		CurrentJob:  "job-1",
	}
	refreshed := base
	refreshed.Version = 2
	refreshed.PlanID = "plan-b"
	refreshed.GeneratedAt = base.GeneratedAt.Add(time.Minute)
	refreshed.ExpiresAt = base.ExpiresAt.Add(time.Minute)
	if got, want := futurePlanContentHash(refreshed), futurePlanContentHash(base); got != want {
		t.Fatalf("volatile fields changed content hash: got %s want %s", got, want)
	}

	changed := base
	changed.CurrentJob = "job-2"
	if got, want := futurePlanContentHash(changed), futurePlanContentHash(base); got == want {
		t.Fatalf("content change produced identical hash %s", got)
	}
}
