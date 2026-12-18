package grpcserver

import (
	"bytes"
	"io"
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
		{name: "absolute operation limit expires despite recent progress", now: started.Add(defaultPreparationMaxDuration), last: started.Add(defaultPreparationMaxDuration - time.Second), phase: "prefetching", wantReason: "PREPARATION_MAX_DURATION"},
		{name: "render phase is outside preparation lease deadline", now: started.Add(2 * defaultPreparationMaxDuration), last: started, phase: "rendering"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, expired := preparationLeaseFailure(tc.now, started, tc.last, tc.phase, defaultPreparationNoProgressTimeout, defaultPreparationMaxDuration)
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

func TestPreparationLeaseAllowsSlowTwoGiBTransferWithProgress(t *testing.T) {
	const (
		transferBytes = int64(2 << 30)
		chunkBytes    = int64(1 << 20)
		progressBytes = int64(64 << 20)
	)
	started := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	now := started
	var lastProgress time.Time
	var transferred int64
	buffer := bytes.Repeat([]byte{0x5a}, int(chunkBytes))

	// This exercises the full byte count with bounded memory. The fake clock
	// advances 15 seconds per persisted progress checkpoint, so the transfer
	// spans more than the previous 120-second lease while never going stale.
	for transferred < transferBytes {
		remaining := transferBytes - transferred
		readBytes := chunkBytes
		if remaining < readBytes {
			readBytes = remaining
		}
		if _, err := io.CopyN(io.Discard, bytes.NewReader(buffer), readBytes); err != nil {
			t.Fatalf("copy simulated transfer chunk: %v", err)
		}
		transferred += readBytes
		if transferred%progressBytes == 0 || transferred == transferBytes {
			now = now.Add(15 * time.Second)
			lastProgress = now
			if reason, expired := preparationLeaseFailure(now, started, lastProgress, "prefetching", defaultPreparationNoProgressTimeout, defaultPreparationMaxDuration); expired {
				t.Fatalf("lease expired after %d transferred bytes: %s", transferred, reason)
			}
		}
	}
	if transferred != transferBytes {
		t.Fatalf("transferred %d bytes, want %d", transferred, transferBytes)
	}
	if elapsed := now.Sub(started); elapsed <= defaultPreparationNoProgressTimeout {
		t.Fatalf("simulated transfer elapsed %s, want more than %s", elapsed, defaultPreparationNoProgressTimeout)
	}
}

func TestPreparationLeaseFailureUsesConfiguredTimeouts(t *testing.T) {
	started := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	if reason, expired := preparationLeaseFailure(started.Add(11*time.Second), started, started, "prefetching", 10*time.Second, time.Hour); !expired || reason != "PREPARATION_NO_PROGRESS" {
		t.Fatalf("configured no-progress timeout result = %q, %t", reason, expired)
	}
	if reason, expired := preparationLeaseFailure(started.Add(2*time.Minute), started, started.Add(time.Minute+59*time.Second), "prefetching", 10*time.Minute, 2*time.Minute); !expired || reason != "PREPARATION_MAX_DURATION" {
		t.Fatalf("configured max-duration result = %q, %t", reason, expired)
	}
}
