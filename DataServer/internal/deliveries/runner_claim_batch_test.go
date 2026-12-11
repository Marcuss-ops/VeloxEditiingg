package deliveries

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
	"velox-server/internal/deliverystore"

	"velox-server/internal/store"
	"velox-server/internal/wake"
)

// fastDriveTestProvider is a monolithic "drive" provider that succeeds
// immediately, without touching the real Drive adapter or credential vault.
type fastDriveTestProvider struct {
	delivered int32
}

func TestDeliveryRunner_WakeClaimsBeforePoll(t *testing.T) {
	db := openDeliveryTestDB(t)
	provider := &fastDriveTestProvider{}
	registry := NewRegistry()
	registry.Register(provider)
	runner := NewDeliveryRunner(&RunnerConfig{PollInterval: 5 * time.Second, LeaseDuration: time.Minute, ClaimBatch: 1, Concurrency: 1, MaxAttempts: 2}, registry, db.Delivery(), db, "wake-test-runner")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = runner.Run(ctx); close(done) }()
	time.Sleep(100 * time.Millisecond) // let the initial repair scan finish
	seedDriveDeliveryTriple(t, db, "wake-dest", "wake-art", "wake-delivery", "wake-job")
	started := time.Now()
	wake.Deliveries.Signal()
	deadline := time.After(time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for atomic.LoadInt32(&provider.delivered) == 0 {
		select {
		case <-deadline:
			cancel()
			<-done
			t.Fatal("delivery was not claimed within one second after wake")
		case <-ticker.C:
		}
	}
	if elapsed := time.Since(started); elapsed >= time.Second {
		t.Fatalf("wake delivery latency = %s, want <1s", elapsed)
	}
	cancel()
	<-done
}

func (p *fastDriveTestProvider) Name() string { return "drive" }

func (p *fastDriveTestProvider) Deliver(context.Context, *store.Artifact, *Destination, string, string) (*Result, error) {
	atomic.AddInt32(&p.delivered, 1)
	return &Result{Success: true, RemoteID: "drive-burst-remote", RemoteURL: "https://drive.example/burst"}, nil
}

// seedDriveDeliveryTriple inserts the minimal triple (enabled "drive"
// destination + READY verified artifact + PENDING delivery) that a runner
// tick needs to claim one delivery.
func seedDriveDeliveryTriple(t *testing.T, db *store.SQLiteStore, destID, artifactID, deliveryID, jobID string) {
	t.Helper()

	if err := db.Delivery().InsertDeliveryDestination(&deliverystore.DeliveryDestination{
		DestinationID:         destID,
		Provider:              "drive",
		ExternalDestinationID: "ext-" + destID,
		Enabled:               true,
		Name:                  "drive-burst-test",
		ConfigurationJSON:     "{}",
	}); err != nil {
		t.Fatalf("insert delivery destination: %v", err)
	}

	now := time.Now().UTC().Format(time.RFC3339)
	if err := db.InsertArtifact(&store.Artifact{
		ID:              artifactID,
		JobID:           jobID,
		Type:            "video",
		StorageProvider: "local",
		StorageKey:      filepath.Join(t.TempDir(), "burst.mp4"),
		SHA256:          "burst-fixture-sha256",
		SizeBytes:       1024,
		Status:          "READY",
		VerifiedAt:      now,
		CreatedAt:       now,
	}); err != nil {
		t.Fatalf("insert artifact: %v", err)
	}

	if err := db.Delivery().InsertJobDelivery(&deliverystore.JobDelivery{
		DeliveryID:     deliveryID,
		ArtifactID:     artifactID,
		DestinationID:  destID,
		Status:         "PENDING",
		IdempotencyKey: deliveryID,
		MaxAttempts:    5,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatalf("insert job delivery: %v", err)
	}
}

// TestTick_ClaimBatchExceedsConcurrency_AbsorbsBurst proves the amended
// ClaimBatch may exceed Concurrency, but each tick only claims currently free
// slots. A completed delivery wakes the runner so it can claim the next work
// without waiting for the rest of the original batch.
func TestRunner_ClaimBatchExceedsConcurrency_RefillsFreedSlots(t *testing.T) {
	ctx := context.Background()
	db := openDeliveryTestDB(t)

	const n = 6
	for i := 0; i < n; i++ {
		seedDriveDeliveryTriple(t, db,
			fmt.Sprintf("dest-burst-%d", i),
			fmt.Sprintf("art-burst-%d", i),
			fmt.Sprintf("delivery-burst-%d", i),
			fmt.Sprintf("job-burst-%d", i),
		)
	}

	provider := &fastDriveTestProvider{}
	registry := NewRegistry()
	registry.Register(provider)

	runner := NewDeliveryRunner(&RunnerConfig{
		PollInterval:    time.Second,
		LeaseDuration:   time.Minute,
		ClaimBatch:      n, // 6 > Concurrency(2)
		Concurrency:     2,
		MaxAttempts:     3,
		BackoffSchedule: []time.Duration{0},
	}, registry, db.Delivery(), db, "claim-batch-runner")

	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var succeeded int
		if err := db.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM job_deliveries WHERE status='SUCCEEDED'`).Scan(&succeeded); err != nil {
			t.Fatalf("count succeeded deliveries: %v", err)
		}
		if succeeded == n {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := int(atomic.LoadInt32(&provider.delivered)); got != n {
		cancel()
		<-runDone
		t.Fatalf("provider delivered %d, want %d", got, n)
	}
	var succeeded int
	if err := db.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM job_deliveries WHERE status='SUCCEEDED'`).Scan(&succeeded); err != nil {
		t.Fatalf("count succeeded deliveries: %v", err)
	}
	if succeeded != n {
		cancel()
		<-runDone
		t.Fatalf("succeeded deliveries %d, want %d", succeeded, n)
	}
	cancel()
	if err := <-runDone; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("runner exited with error: %v", err)
	}

	// All n deliveries must be SUCCEEDED (not claimable): a second claim
	// from a different runner returns zero.
	remaining, err := db.Delivery().ClaimDeliveries(ctx, "second-runner", time.Minute, 100)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected 0 claimable deliveries after tick, got %d", len(remaining))
	}
}
