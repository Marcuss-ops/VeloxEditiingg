// Package deliveries runner: DB-driven delivery claim + lease + retry.
//
// DeliveryRunner is the durable analog of the legacy in-handler goroutines
// (maybeAutoUploadDrive). It claims a batch
// of pending/retryable/expired deliveries per tick via the typed
// ClaimDeliveries method (atomic UPDATE+RETURNING with lease columns),
// dispatches to the right provider via the Registry, persists the outcome
// through typed MarkDelivery* methods, and emits outbox events.
//
// Lease + retry semantics (PR4e):
//
//   - claim sets status=RUNNING, lease_id, lease_expires_at, locked_by
//   - on success: MarkDeliverySucceeded (RUNNING → SUCCEEDED)
//   - on transient failure: MarkDeliveryRetry (RUNNING → RETRY_WAIT with backoff)
//   - on permanent failure: MarkDeliveryFailed (RUNNING → FAILED)
//   - on auth failure: MarkDeliveryBlockedAuth (RUNNING → BLOCKED_AUTH)
//   - on rate limit: MarkDeliveryRetry with RetryAfter-based backoff
//   - zombie reclamation: claim picks up RUNNING rows with expired leases
//
// A restart mid-upload resolves cleanly because:
//
//   - the runner only acts on rows where claim succeeded
//   - lease_expires_at is set every tick; zombie deliveries are reclaimed
//     on the next tick after the lease expires
//   - the idempotency_key on (artifact_id, destination_id) prevents the
//     runner from duplicating work on the remote side
//
// File intentionally does NOT spawn goroutines: the caller (cmd/server
// bootstrap) starts one runner and calls Run(ctx) inside a goroutine.
//
// File split by responsibility:
//   - runner.go        → struct, constructor, Run / Stop / tick
//   - runner_config.go → RunnerConfig + backoff schedule
//   - runner_process.go → processLease + lease renewal loop
//   - runner_helpers.go → result validation, error classification, hydrators
package deliveries

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"velox-server/internal/credentials"
	"velox-server/internal/deliverystore"
	"velox-server/internal/logging"
	"velox-server/internal/publicationstate"
	"velox-server/internal/repository"
	"velox-server/internal/store"
	"velox-server/internal/supervisor"
	"velox-server/internal/wake"
)

var errDeliveryStatePersistence = errors.New("delivery state persistence failed")

func deliveryStatePersistenceError(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w: %s: %w", supervisor.ErrInfrastructure, errDeliveryStatePersistence, operation, err)
}

func joinDeliveryErrors(primary error, persistence ...error) error {
	var joined []error
	if primary != nil {
		joined = append(joined, primary)
	}
	for _, err := range persistence {
		if err != nil {
			joined = append(joined, err)
		}
	}
	return errors.Join(joined...)
}

// DeliveryStore is the consumer-owned delivery persistence contract the
// DeliveryRunner depends on. It is satisfied by
// *deliverystore.SQLiteDeliveryStore (wired explicitly as a constructor port at
// the composition root, not re-derived from the store inside the runner). The
// runner never touches the internal/store facade for delivery persistence;
// publication-state and artifact operations go through a separate port.
type DeliveryStore interface {
	ClaimDeliveries(ctx context.Context, runnerID string, lease time.Duration, batch int) ([]deliverystore.DeliveryLease, error)
	RenewDeliveryLease(ctx context.Context, deliveryID, runnerID, leaseID string, newExpiry time.Time) error
	MarkDeliverySucceeded(ctx context.Context, deliveryID, runnerID, leaseID, remoteID, remoteURL string) error
	MarkDeliveryRetry(ctx context.Context, deliveryID, runnerID, leaseID, errorCode, errorMsg string, nextAttemptAt time.Time) error
	MarkDeliveryFailed(ctx context.Context, deliveryID, runnerID, leaseID, errorCode, errorMsg string) error
	MarkDeliveryBlockedAuth(ctx context.Context, deliveryID, runnerID, leaseID, errorCode, errorMsg string) error
	GetDeliveryPlanMetadata(ctx context.Context, artifactID, publicationID, destinationID string) (string, error)
	GetDeliveryDestination(ctx context.Context, destID string) (*deliverystore.DeliveryDestination, error)
}

type deliveryWorkflowStore interface {
	GetArtifact(id string) (*repository.Artifact, error)
	GetJob(ctx context.Context, jobID string) (map[string]any, error)
	GetPublicationIDForArtifact(ctx context.Context, artifactID string) (string, error)
	GetPublicationState(ctx context.Context, publicationID string) (*store.PublicationState, error)
	GetPublicationPhaseEffectStatus(ctx context.Context, publicationID string, phase publicationstate.State, operation string) (string, error)
	ValidatePublishedAfterReconciliation(ctx context.Context, publicationID, verificationOperation string) error
	PublicationWriterForDelivery(lease deliverystore.DeliveryLease) store.PublicationWriter
}

type deliveryTimingWriter interface {
	MarkDeliverySucceededWithTiming(ctx context.Context, deliveryID, runnerID, leaseID, remoteID, remoteURL string, uploadNetworkMS, uploadLocalBufferMS int64) error
}

// DeliveryRunner drives delivery_attempts persistence + provider dispatch.
type DeliveryRunner struct {
	cfg           *RunnerConfig
	registry      *Registry
	deliveryStore DeliveryStore
	store         deliveryWorkflowStore
	vault         *credentials.Vault

	sem chan struct{} // bounded concurrency

	// inFlight tracks the deliveries a tick has launched. tick claims only
	// capacity-currentInFlight, so a completed upload frees its slot for the
	// NEXT tick instead of waiting for the slowest upload in the batch
	// (the old wg.Wait kept the runner from claiming anything until every
	// lease of the batch had finished).
	inFlight      sync.WaitGroup
	inFlightCount atomic.Int64
	stateErrs     chan error

	mu        sync.Mutex
	stopCh    chan struct{}
	stoppedCh chan struct{}

	// identity holds a stable per-runner id written on delivery_attempts
	// so concurrent runners do not race on the same row.
	identity  string
	telemetry Telemetry
	logger    *logging.Logger // structured logger; nil-safe via logInfo/logWarn/logError
}

// WithTelemetry wires the bounded delivery measurement sink.
func (r *DeliveryRunner) WithTelemetry(t Telemetry) *DeliveryRunner {
	if r != nil {
		r.telemetry = t
	}
	return r
}

// WithCredentialVault connects the runner to the central credential
// boundary. Credential-aware providers fail closed when it is not set.
func (r *DeliveryRunner) WithCredentialVault(vault *credentials.Vault) *DeliveryRunner {
	if r != nil {
		r.vault = vault
	}
	return r
}

// WithLogger wires a structured logger for the runner's operator-facing
// events. Defaults to logging.NewLogger("deliveries.runner") at construction;
// tests inject a custom (or nil) logger to silence or redirect output.
func (r *DeliveryRunner) WithLogger(l *logging.Logger) *DeliveryRunner {
	if r != nil {
		r.logger = l
	}
	return r
}

// logWarn/logError are nil-safe structured emit helpers so a nil injected
// logger (tests) never panics. They thread ctx so the logger can inject
// trace_id/span_id when an active span is present (GAP 4).
func (r *DeliveryRunner) logWarn(ctx context.Context, code string, fields map[string]interface{}) {
	if r != nil && r.logger != nil {
		r.logger.WarnContext(ctx, code, fields)
	}
}

func (r *DeliveryRunner) logError(ctx context.Context, code string, fields map[string]interface{}) {
	if r != nil && r.logger != nil {
		r.logger.ErrorContext(ctx, code, fields)
	}
}

// NewDeliveryRunner wires the delivery and workflow persistence ports at the
// composition root. Run requires both ports before claiming work.
func NewDeliveryRunner(cfg *RunnerConfig, registry *Registry, deliveryStore *deliverystore.SQLiteDeliveryStore, workflowStore *store.SQLiteStore, identity string) *DeliveryRunner {
	if cfg == nil {
		cfg = DefaultRunnerConfig()
	}
	if registry == nil {
		registry = NewRegistry()
	}
	if identity == "" {
		identity = fmt.Sprintf("delivery-runner-%d", time.Now().UnixNano())
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	var delivery DeliveryStore
	if deliveryStore != nil {
		delivery = deliveryStore
	}
	var workflow deliveryWorkflowStore
	if workflowStore != nil {
		workflow = workflowStore
	}
	return &DeliveryRunner{
		cfg:           cfg,
		registry:      registry,
		deliveryStore: delivery,
		store:         workflow,
		identity:      identity,
		logger:        logging.NewLogger("deliveries.runner"),
		sem:           make(chan struct{}, cfg.Concurrency),
		stateErrs:     make(chan error, 16),
		stopCh:        make(chan struct{}),
		stoppedCh:     make(chan struct{}),
	}
}

// Run is the durable tick loop. It blocks until ctx is cancelled or Stop is
// called. The loop polls the database at cfg.PollInterval, claims up to
// ClaimBatch claimable deliveries per cycle, and dispatches each to its
// provider through the registry.
//
// Verdetto P1 #10 (Blocco 4): tick errors are CLASSIFIED rather than
// logged-and-continued. Per-element errors (one delivery hit a
// permanent / auth / rate-limit error) are persisted on the row by
// processLease via MarkDeliveryFailed / MarkDeliveryBlockedAuth /
// MarkDeliveryRetry and don't count. Lease-lost cancels the in-flight
// upload via the renewal-loop onFailure callback. Infrastructure errors
// (DB closed, sql.ErrConnDone) accumulate in a supervisor.FailureTracker;
// once the consecutive-error threshold trips, Run returns the wrapped
// ErrInfrastructure to the BackgroundSupervisor so the ClassRestartable /
// ClassCritical restart machinery kicks in.
func (r *DeliveryRunner) Run(ctx context.Context) error {
	if r == nil {
		return errors.New("deliveries: nil runner")
	}
	defer close(r.stoppedCh)
	// Wait for the launches of the last tick: Stop promises that in-flight
	// uploads have completed (or observed the cancelled context).
	defer r.inFlight.Wait()
	if r.deliveryStore == nil || r.store == nil {
		return errors.New("deliveries: runner store is not configured")
	}

	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()
	wakeCh, unsubscribe := wake.Deliveries.Subscribe()
	defer unsubscribe()
	wake.Deliveries.Signal() // initial scan; periodic polling remains the repair path.

	tracker := supervisor.NewFailureTrackerWithClock(supervisor.DefaultRetryPolicy(), supervisor.RealClock{})

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-r.stopCh:
			return nil
		case <-ticker.C:
			if err := r.tick(ctx); err == nil {
				tracker.Reset()
			} else {
				classified := supervisor.ClassifyError(err)
				if escalated := tracker.Record(classified); escalated != nil {
					return fmt.Errorf("delivery runner: %w", escalated)
				}
			}
		case <-wakeCh:
			err := r.tick(ctx)
			if err == nil {
				tracker.Reset()
				continue
			}
			classified := supervisor.ClassifyError(err)
			if escalated := tracker.Record(classified); escalated != nil {
				return fmt.Errorf("delivery runner: %w", escalated)
			}
			// Per-element errors are already persisted on disk by
			// processLease. Lease-lost cancels the in-flight upload.
			// Neither needs a log-and-continue entry.
		}
	}
}

// Stop signals the runner to exit after the in-flight tick completes.
func (r *DeliveryRunner) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	select {
	case <-r.stopCh:
	default:
		close(r.stopCh)
	}
	<-r.stoppedCh
}

// tick performs one poll: claim at most the number of FREE delivery slots,
// launch each delivery asynchronously, and return immediately. A slow upload
// keeps only its own slot; the next tick claims work for every slot that has
// finished since. ClaimBatch still bounds a burst, but it can no longer
// over-claim past the current free capacity (the queued-lease renewal path is
// retained as a safety net for a claim that races a lease expiry).
func (r *DeliveryRunner) tick(ctx context.Context) error {
	if err := r.takeStateError(); err != nil {
		return err
	}
	free := cap(r.sem) - int(r.inFlightCount.Load())
	if free <= 0 {
		return nil
	}
	batch := r.cfg.ClaimBatch
	if batch <= 0 || batch > free {
		batch = free
	}
	leases, err := r.deliveryStore.ClaimDeliveries(ctx, r.identity, r.cfg.LeaseDuration, batch)
	if err != nil {
		return fmt.Errorf("claim deliveries: %w", err)
	}
	if len(leases) == 0 {
		return nil
	}

	for _, lease := range leases {
		r.inFlightCount.Add(1)
		r.inFlight.Add(1)
		go func(l deliverystore.DeliveryLease) {
			defer r.inFlight.Done()
			defer r.inFlightCount.Add(-1)

			// Wait-phase renewal (P0-02 amended): a claimed lease can still
			// sit behind the semaphore if another tick won the race. Renew it
			// here so it cannot expire before it starts. The loop stops as
			// soon as a slot is acquired and processLease starts its own
			// renewal loop, so there is no double renewal.
			waitCtx, cancelWait := context.WithCancel(ctx)
			waitDone := make(chan struct{})
			go r.renewDeliveryLeaseLoop(waitCtx, waitDone, l,
				func(err error) {
					r.logWarn(ctx, logging.CodeDeliveryLeaseRenewalFail, logging.F("delivery", l.DeliveryID, "err", err))
					cancelWait()
				})

			select {
			case r.sem <- struct{}{}:
			case <-waitCtx.Done():
				r.logWarn(ctx, logging.CodeDeliveryLeaseAbandoned, logging.F("delivery", l.DeliveryID))
				return
			}
			cancelWait()
			<-waitDone
			defer func() { <-r.sem }()

			if err := r.processLease(ctx, l); err != nil {
				r.logError(ctx, logging.CodeDeliveryProcessFailed, logging.F("delivery", l.DeliveryID, "err", err))
				if errors.Is(err, errDeliveryStatePersistence) {
					r.reportStateError(err)
				}
			}
		}(lease)
	}
	return nil
}

// reportStateError records a persistence failure for the next tick to surface
// through the supervisor's classified-error path. tick no longer waits for the
// launches, so the error cannot be returned from the same call.
func (r *DeliveryRunner) reportStateError(err error) {
	if err == nil {
		return
	}
	select {
	case r.stateErrs <- err:
	default:
		r.logError(context.Background(), logging.CodeDeliveryProcessFailed, logging.F("err", err, "detail", "delivery state error queue full; previous error still pending"))
	}
}

// takeStateError removes one pending state-persistence failure and wraps it in
// the classified error the Run loop routes through supervisor.ClassifyError.
func (r *DeliveryRunner) takeStateError() error {
	select {
	case err := <-r.stateErrs:
		return fmt.Errorf("delivery state persistence: %w", err)
	default:
		return nil
	}
}
