package deliveries

import (
	"context"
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
// immediately, so a tick can drain a burst without touching the real
// Drive adapter or the credential vault.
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
// P0-02 contract: ClaimBatch may exceed Concurrency, and successive ticks
// refill the slots as they free instead of waiting for the whole batch. Six
// PENDING deliveries are drained to SUCCEEDED without deadlock and without
// over-claiming past the current free capacity.
func TestTick_ClaimBatchExceedsConcurrency_AbsorbsBurst(t *testing.T) {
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

	deadline := time.Now().Add(30 * time.Second)
	for atomic.LoadInt32(&provider.delivered) < n {
		if time.Now().After(deadline) {
			t.Fatalf("delivered %d/%d before deadline (tick did not refill free slots)", atomic.LoadInt32(&provider.delivered), n)
		}
		if err := runner.tick(ctx); err != nil {
			t.Fatalf("tick: %v", err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	runner.inFlight.Wait()

	if got := int(atomic.LoadInt32(&provider.delivered)); got != n {
		t.Fatalf("provider delivered %d, want %d", got, n)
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

// TestTickReturnsWhileDeliveryIsInFlight pins the free-slot contract: tick
// launches the delivery and returns, the launch still occupies exactly one
// slot, and a second tick cannot claim past the current free capacity.
func TestTickReturnsWhileDeliveryIsInFlight(t *testing.T) {
	ctx := context.Background()
	db := openDeliveryTestDB(t)
	for i := 0; i < 2; i++ {
		seedDriveDeliveryTriple(t, db,
			fmt.Sprintf("dest-slow-%d", i),
			fmt.Sprintf("art-slow-%d", i),
			fmt.Sprintf("delivery-slow-%d", i),
			fmt.Sprintf("job-slow-%d", i),
		)
	}

	blocked := make(chan struct{})
	started := make(chan struct{}, 2)
	provider := &blockingDriveTestProvider{blocked: blocked, started: started}
	registry := NewRegistry()
	registry.Register(provider)
	runner := NewDeliveryRunner(&RunnerConfig{
		PollInterval: time.Second, LeaseDuration: time.Minute,
		ClaimBatch: 2, Concurrency: 1, MaxAttempts: 2, BackoffSchedule: []time.Duration{0},
	}, registry, db.Delivery(), db, "slow-slot-runner")

	if err := runner.tick(ctx); err != nil {
		t.Fatalf("first tick: %v", err)
	}
	if got := runner.inFlightCount.Load(); got != 1 {
		t.Fatalf("in-flight after first tick = %d, want 1 (Concurrency=1)", got)
	}
	if err := runner.tick(ctx); err != nil {
		t.Fatalf("second tick: %v", err)
	}
	if got := runner.inFlightCount.Load(); got != 1 {
		t.Fatalf("in-flight after second tick = %d, want 1 (no free slot)", got)
	}
	close(blocked)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("delivery never started")
	}
	runner.inFlight.Wait()
}

type blockingDriveTestProvider struct {
	blocked chan struct{}
	started chan struct{}
}

func (p *blockingDriveTestProvider) Name() string { return "drive" }

func (p *blockingDriveTestProvider) Deliver(context.Context, *store.Artifact, *Destination, string, string) (*Result, error) {
	select {
	case p.started <- struct{}{}:
	default:
	}
	<-p.blocked
	return &Result{Success: true, RemoteID: "drive-slow-remote", RemoteURL: "https://drive.example/slow"}, nil
}
