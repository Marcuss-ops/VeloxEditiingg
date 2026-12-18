package grpcserver

import (
	"testing"
	"time"
)

func TestPreparationLeaseFailureUsesProgressAndAbsoluteDeadline(t *testing.T) {
	started := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		now        time.Time
		last       time.Time
		phase      string
		wantReason string
	}{
		{name: "slow transfer keeps renewing while bytes advance beyond former ttl", now: started.Add(31 * time.Minute), last: started.Add(30*time.Minute + 45*time.Second), phase: "prefetching"},
		{name: "stalled asset preparation expires", now: started.Add(3 * time.Minute), last: started.Add(30 * time.Second), phase: "waiting_runtime_assets", wantReason: "PREPARATION_NO_PROGRESS"},
		{name: "absolute operation limit expires despite recent progress", now: started.Add(preparationMaxDuration), last: started.Add(preparationMaxDuration - time.Second), phase: "prefetching", wantReason: "PREPARATION_MAX_DURATION"},
		{name: "render phase is outside preparation lease deadline", now: started.Add(2 * preparationMaxDuration), last: started, phase: "rendering"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, expired := preparationLeaseFailure(tc.now, started, tc.last, tc.phase)
			if tc.wantReason == "" {
				if expired || got != "" {
					t.Fatalf("preparationLeaseFailure() = %q, %t; want live lease", got, expired)
				}
				return
			}
			if !expired || got != tc.wantReason {
				t.Fatalf("preparationLeaseFailure() = %q, %t; want %q", got, expired, tc.wantReason)
			}
		})
	}
}
