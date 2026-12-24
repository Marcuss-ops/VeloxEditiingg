// Package grpcserver / handler_placement.go
//
// Push-mode placement pipeline (PR #4): worker notification loop, the
// check→select→claim→send TaskOffer flow with pre/post-claim fencing,
// and placement rejection recording. Extracted from handler_workers.go
// (split per responsabilità) so heartbeat lifecycle and task placement
// stay in separate files.
package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"velox-server/internal/logging"
	velmetrics "velox-server/internal/metrics"
	"velox-server/internal/placement"
	"velox-server/internal/taskattempts"
	"velox-server/internal/taskgraph"
	"velox-shared/contract"
	"velox-shared/controltransport"
	pb "velox-shared/controltransport/pb"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	pendingTaskOfferTimeout = 15 * time.Second
	// A capacity_full rejection is authoritative for a short interval. This
	// prevents the safety ticker from repeatedly offering the same worker.
	capacityFullCooldown = 30 * time.Second
)

// notifyTasksAvailable checks for READY tasks and sends TaskOffers (push mode, PR #4).
func (h *Handler) notifyTasksAvailable(ctx context.Context, workerID string, trigger <-chan struct{}, done <-chan struct{}) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-trigger:
		case <-ticker.C:
		}

		if h.config.PushMode {
			h.sendPushTaskOffer(ctx, workerID)
		}
	}
}

// sendPushTaskOffer runs the placement pipeline: snapshot the worker,
// list READY candidates, select the best match via the placement
// matcher, atomically claim that specific task, and send a TaskOffer.
// Fencing is applied before and after the claim so a stale session or
// capability bump tears the offer down cleanly.
// logLeaseRelease records a structured offer-release event with the reason so
// lease churn is diagnosable (LEAN-05). Best-effort: never blocks placement.
func (h *Handler) logLeaseRelease(jobID, taskID, workerID, leaseID, reason string) {
	if h == nil || h.dbStore == nil || jobID == "" {
		return
	}
	if err := h.dbStore.LogJobEvent(jobID, "lease.offer_released", map[string]interface{}{
		"task_id": taskID, "lease_id": leaseID, "worker_id": workerID,
		"reason": reason, "released_at": time.Now().UTC(),
	}); err != nil {
		logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPlacementFailed,
			"[PLACEMENT] persist lease.offer_released failed job=%s task=%s reason=%s: %v", jobID, taskID, reason, err)
	}
}

// laneCapacityExceeded enforces the master-side longform lane cap at offer
// time (LEAN-08). Only the longform lane is capped; default-lane jobs keep the
// existing per-worker slot behaviour.
func (h *Handler) laneCapacityExceeded(ctx context.Context, tws *taskgraph.TaskWithSpec) bool {
	if h == nil || h.config == nil || h.config.MaxConcurrentLongform <= 0 || h.dbStore == nil || tws == nil {
		return false
	}
	lane := "default"
	if tws.SpecPayload != nil {
		if v, ok := tws.SpecPayload["lane"].(string); ok && v != "" {
			lane = v
		}
	}
	if lane != "longform" {
		return false
	}
	active, err := h.dbStore.CountActiveLaneTasks(ctx, "longform")
	if err != nil {
		return false
	}
	// The current task is already LEASED, so it is included in the count.
	return active > h.config.MaxConcurrentLongform
}

func (h *Handler) sendPushTaskOffer(ctx context.Context, workerID string) {
	sess := h.getSession(workerID)
	if sess == nil {
		return
	}
	if sess.capacityCooldownActive(time.Now().UTC()) {
		return
	}

	// Serialize the check+select+claim+send flow to prevent TOCTOU races.
	sess.claimMu.Lock()
	defer sess.claimMu.Unlock()

	// Reconcile an offer that can no longer receive an accept/reject. A job
	// cancellation, lease reaper, or a lost worker message can change the
	// durable task state without sending a worker response. Leaving the
	// in-memory offer set forever would make this connected worker look idle
	// while blocking every subsequent offer.
	if sess.pendingTaskOffer != nil {
		offer := sess.pendingTaskOffer
		stale := !sess.pendingTaskOfferAt.IsZero() && time.Since(sess.pendingTaskOfferAt) >= pendingTaskOfferTimeout
		// Always read the durable row, including after the offer timeout. A
		// successful accept may have promoted the task to RUNNING just before
		// this placement tick, and the timeout alone must not revoke it.
		current, err := h.taskRepo.Get(ctx, offer.ID)
		if err == nil && (current == nil || (current.Status != taskgraph.StatusLeased && current.Status != taskgraph.StatusRunning) || current.WorkerID != workerID || current.LeaseID != offer.LeaseID) {
			stale = true
		}
		// TaskAccepted promotes the task to RUNNING before the handler clears
		// pendingTaskOffer. A placement wake-up can arrive in that narrow
		// interval. RUNNING with the same worker/lease is a valid in-flight
		// offer, never a stale lease: releasing it here would requeue a task
		// that the worker is already executing and allow a second attempt to
		// be claimed concurrently.
		if current != nil && current.Status == taskgraph.StatusRunning && current.WorkerID == workerID && current.LeaseID == offer.LeaseID {
			sess.pendingTaskOffer = nil
			sess.pendingTaskOfferAt = time.Time{}
			return
		}
		if !stale {
			return
		}
		if err := h.taskRepo.ReleaseLease(ctx, offer.ID, workerID, offer.LeaseID); err != nil {
			// The lease may already have been released by cancellation/reaping.
			// Clear the local gate anyway; the durable state is authoritative and
			// the next tick will select a fresh READY task.
			logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] stale pending offer cleanup worker=%s task=%s: %v", workerID, offer.ID, err)
		}
		h.logLeaseRelease(offer.JobID, offer.ID, workerID, offer.LeaseID, "offer_stale_or_cancelled")
		sess.pendingTaskOffer = nil
		sess.pendingTaskOfferAt = time.Time{}
	}

	offerStartedAt := time.Now()
	snapshot := h.placementSnapshot(ctx, workerID, sess)
	if h.dbStore == nil {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] authoritative lease store unavailable worker=%s", workerID)
		return
	}
	if snapshot.MaxParallelJobs <= 0 {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] worker has no declared max slots worker=%s", workerID)
		return
	}
	capacity, err := h.dbStore.GetWorkerPhaseCapacity(ctx, workerID, time.Now().UTC().Format(time.RFC3339))
	if err != nil {
		logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] authoritative lease capacity query failed worker=%s: %v", workerID, err)
		return
	}
	// Lease store is the sole occupancy source. The session only owns
	// the declared max slot limit; heartbeat active_jobs is telemetry.
	snapshot.ActiveJobs = capacity.ActiveSlots
	if !sess.phaseOccupancyAuthoritative.Load() {
		snapshot.ActiveRender = capacity.ActiveRender
		snapshot.ActivePrefetch = capacity.ActivePrefetch
		snapshot.ActivePublisher = capacity.ActivePublisher
	}

	candidates, err := h.taskRepo.ListReadyCandidates(ctx, 64)
	if err != nil {
		logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] ListReadyCandidates failed worker=%s: %v", workerID, err)
		return
	}

	// ── Fencing pre-claim ────────────────────────────────────────────
	// After building the snapshot and selecting a candidate, verify
	// the session hasn't been replaced by a reconnect. If it has,
	// the candidate list belongs to a stale view of the worker.
	current := h.getSession(workerID)
	if current != sess || current.sessionID != snapshot.SessionID {
		return
	}

	var reservationSnapshot []taskgraph.FutureReservationWithPayload
	var cachedReservations *[]taskgraph.FutureReservationWithPayload
	if store, ok := h.taskRepo.(taskgraph.FutureReservationStore); ok {
		reservationSnapshot, err = store.ListFutureReservations(ctx, "")
		if err != nil {
			logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] reservation snapshot failed worker=%s: %v", workerID, err)
			return
		}
		cachedReservations = &reservationSnapshot
	}

	// An automatic PREPARE→FINALIZE pin is a strong cache hint, not a lease:
	// relax it on this pass when the pinned worker disconnected, is draining,
	// or no longer advertises the final executor. The durable pin is left in
	// place, so a reconnecting worker regains its affinity.
	for i := range candidates {
		h.resolveAutoPlacementPin(ctx, workerID, &candidates[i])
	}

	// A READY task whose preparation gate is temporarily blocked must not
	// starve a later READY task that is already prepared.  This is especially
	// important after a restart, when an expired/orphaned reservation can sit
	// ahead of a fresh PREPARE job in created-at order.  Try the next matcher
	// candidate in the same placement pass; the blocked task remains READY and
	// will be retried by the next wake-up/tick.
	remaining := candidates
	var candidate *placement.TaskCandidate
	for len(remaining) > 0 {
		result := h.placementMatcher.Select(snapshot, remaining)
		if result.Candidate == nil {
			h.recordPlacementRejections(snapshot, result.Rejections)
			return
		}
		selected := *result.Candidate
		candidate = &selected

		canClaim, err := h.ensureFutureReservationOwnershipWithReservations(ctx, workerID, candidate, cachedReservations)
		if err != nil {
			logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] future reservation fallback check failed worker=%s task=%s: %v", workerID, candidate.TaskID, err)
			return
		}
		if !canClaim {
			logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] candidate skipped while another worker owns preparation worker=%s task=%s", workerID, candidate.TaskID)
			remaining = withoutTaskCandidate(remaining, candidate.TaskID)
			candidate = nil
			continue
		}

		// Cache-aware worker scoring: when another eligible worker already
		// holds a strictly larger fraction of this task's inputs in its CAS,
		// leave the task READY for that worker instead of forcing a full
		// download here. Preparation reservations are authoritative and are
		// never deferred.
		if h.deferToWarmAffinity(ctx, snapshot, *candidate, cachedReservations) {
			remaining = withoutTaskCandidate(remaining, candidate.TaskID)
			candidate = nil
			continue
		}

		blocked := false
		if gate := h.getPrepGate(); h.config.StrictPrefetchClaim && gate != nil {
			decision, err := gate.EnsurePreparedWithReservations(ctx, workerID, candidate, cachedReservations)
			if err != nil {
				logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate check failed worker=%s task=%s: %v", workerID, candidate.TaskID, err)
				return
			}
			switch decision {
			case PreparationReady, PreparationNotRequired:
				// Proceed to claim this candidate.
			case PreparationWaiting, PreparationExpired, PreparationRejected:
				blocked = true
			default:
				logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate UNKNOWN decision=%s worker=%s task=%s", decision, workerID, candidate.TaskID)
				return
			}
		} else if h.config.StrictPrefetchClaim {
			// Fallback: gate not wired (test/legacy path).
			prepared, err := h.ensurePreparedBeforeClaim(ctx, workerID, candidate)
			if err != nil {
				logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate check failed worker=%s task=%s: %v", workerID, candidate.TaskID, err)
				return
			}
			if !prepared {
				h.refreshFutureAssetPlan(ctx, workerID, "")
				blocked = true
			}
		}
		if !blocked {
			break
		}
		logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] candidate skipped while preparation is pending worker=%s task=%s", workerID, candidate.TaskID)
		remaining = withoutTaskCandidate(remaining, candidate.TaskID)
		candidate = nil
	}
	if candidate == nil {
		return
	}
	leaseID := fmt.Sprintf("l-%s-%s", workerID, uuid.NewString()[:8])

	tws, attempt, err := h.taskRepo.ClaimTaskForWorkerAtomic(ctx, taskgraph.ClaimTaskForWorkerCommand{
		TaskID:               candidate.TaskID,
		ExpectedTaskRevision: candidate.Revision,
		WorkerID:             workerID,
		SessionID:            snapshot.SessionID,
		WorkerSnapshotID:     sess.workerSnapshotID,
		LeaseID:              leaseID,
		ExecutorID:           candidate.Executor.ID,
		ExecutorVersion:      candidate.Executor.Version,
		CapabilityRevision:   snapshot.CapabilityRevision,
	})

	if err != nil {
		if errors.Is(err, taskgraph.ErrTransitionConflict) {
			// The task was claimed by a concurrent dispatcher between
			// ListReadyCandidates and our Claim — harmless, retry on
			// the next tick.
			return
		}
		logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] ClaimTaskForWorkerAtomic failed worker=%s task=%s: %v", workerID, candidate.TaskID, err)
		return
	}
	if tws == nil || tws.ID == "" || attempt == nil {
		return
	}

	// ── Fencing post-claim ───────────────────────────────────────────
	// After the claim has been committed, verify the session is still
	// the current one AND the capability revision hasn't changed. If
	// the worker reconnected between the claim and this check, release
	// the lease immediately so it can be re-dispatched.
	current = h.getSession(workerID)
	if current != sess ||
		current.sessionID != snapshot.SessionID ||
		current.capabilityRevision.Load() != snapshot.CapabilityRevision {

		if releaseErr := h.taskRepo.ReleaseLease(ctx, tws.ID, workerID, leaseID); releaseErr != nil {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] ReleaseLease after fencing failure worker=%s task=%s: %v", workerID, tws.ID, releaseErr)
		}
		return
	}

	h.deliverClaimedTask(ctx, workerID, sess, tws, attempt, leaseID, offerStartedAt)
}

// deliverClaimedTask queues the TaskOffer before refreshing the worker-scoped
// prefetch window. The refresh is best-effort and must never delay delivery of
// an already-claimed task; a slow planner must not turn into FINALIZE→TaskOffer
// latency.
func (h *Handler) deliverClaimedTask(ctx context.Context, workerID string, sess *workerSession, tws *taskgraph.TaskWithSpec, attempt *taskattempts.TaskAttempt, leaseID string, startedAt time.Time) {
	h.sendClaimedTaskOffer(ctx, sess, tws, attempt, leaseID)
	if sink, ok := h.prefetchTelemetry.(velmetrics.TaskOfferDispatchSink); ok && sink != nil {
		sink.RecordTaskOfferDispatch(workerID, time.Since(startedAt))
	}
	h.refreshFutureAssetPlan(ctx, workerID, tws.JobID)
}

// resolveAutoPlacementPin clears a Master-derived placement pin for this
// placement pass when the pinned worker can no longer execute the candidate.
// Operator pins (PlacementPinAuto=false) are never relaxed.
func (h *Handler) resolveAutoPlacementPin(ctx context.Context, requestingWorker string, candidate *placement.TaskCandidate) {
	if candidate == nil || !candidate.PlacementPinAuto || candidate.PlacementPinWorkerID == "" {
		return
	}
	pinWorker := candidate.PlacementPinWorkerID
	if pinWorker == requestingWorker {
		return
	}
	reason := "worker session is not active"
	if sess := h.getSession(pinWorker); sess != nil {
		reason = autoPlacementPinUnavailableReason(h.placementSnapshot(ctx, pinWorker, sess), candidate.Executor)
		if reason == "" {
			return
		}
	}
	logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCPlacement,
		"[PLACEMENT] automatic PREPARE→FINALIZE pin relaxed task=%s pinned_worker=%s requesting_worker=%s reason=%s",
		candidate.TaskID, pinWorker, requestingWorker, reason)
	candidate.PlacementPinWorkerID = ""
	candidate.PlacementPinAuto = false
}

// autoPlacementPinUnavailableReason returns "" while the pinned worker can
// still execute the task. Any non-empty value is the operator-facing reason
// the automatic affinity is relaxed for this placement pass.
func autoPlacementPinUnavailableReason(snapshot placement.WorkerSnapshot, executor placement.ExecutorKey) string {
	switch {
	case !snapshot.SessionAlive:
		return "worker session is not active"
	case !snapshot.Ready:
		return "worker is not ready"
	case snapshot.Draining:
		return "worker is draining"
	case !snapshot.HasExecutor(executor):
		return "worker does not advertise the final executor"
	case snapshot.MaxParallelJobs <= 0:
		return "worker has no declared slots"
	default:
		return ""
	}
}

// deferToWarmAffinity reports whether another live worker is a strictly
// warmer target for the candidate. It only defers when the peer's cache score
// is positive and higher than this worker's, so an all-cold fleet keeps its
// normal FIFO/priority ordering.
func (h *Handler) deferToWarmAffinity(ctx context.Context, self placement.WorkerSnapshot, candidate placement.TaskCandidate, reservations *[]taskgraph.FutureReservationWithPayload) bool {
	if candidate.PlacementPinWorkerID != "" {
		return false
	}
	// A master-wide operator pin selects exactly one worker; deferring to a
	// peer would strand the task outside that pin.
	if h.placementMatcher.PinnedWorker() != "" {
		return false
	}
	if reservations != nil {
		for _, reservation := range *reservations {
			if reservation.TaskID == candidate.TaskID {
				// The preparation lease owns placement while it is live.
				return false
			}
		}
	}
	ownScore := placement.WarmAffinityScore(self, candidate)
	peers := h.eligibleWarmPeers(ctx, candidate.Executor, candidate.Phase, candidate.RequiredCapabilities, self.WorkerID)
	if len(peers) == 0 {
		return false
	}
	best, bestScore := placement.SelectWarmestWorker(append([]placement.WorkerSnapshot{self}, peers...), candidate)
	if best.WorkerID == "" || best.WorkerID == self.WorkerID || bestScore <= ownScore {
		return false
	}
	h.recordPlacementRejections(self, []placement.Rejection{{
		TaskID: candidate.TaskID,
		Code:   placement.RejectWarmAffinityDeferred,
		Detail: fmt.Sprintf("deferred to warmer worker %s (score=%d own=%d)", best.WorkerID, bestScore, ownScore),
	}})
	return true
}

// eligibleWarmPeers snapshots the live workers that could actually execute
// the candidate right now. A busy, draining or incompatible worker never
// causes a deferral, so warm scoring cannot starve a READY task.
func (h *Handler) eligibleWarmPeers(ctx context.Context, executor placement.ExecutorKey, phase placement.TaskPhase, requiredCapabilities []string, exclude string) []placement.WorkerSnapshot {
	h.mu.RLock()
	sessions := make([]*workerSession, 0, len(h.sessions))
	for _, sess := range h.sessions {
		if sess != nil {
			sessions = append(sessions, sess)
		}
	}
	h.mu.RUnlock()
	peers := make([]placement.WorkerSnapshot, 0, len(sessions))
	for _, sess := range sessions {
		if sess.workerID == exclude {
			continue
		}
		snapshot := h.placementSnapshot(ctx, sess.workerID, sess)
		// Peer occupancy must come from the same authoritative lease store the
		// normal dispatch path uses; a stale heartbeat must never make a busy
		// worker look warm-but-free and delay a READY task.
		if h.dbStore != nil {
			capacity, err := h.dbStore.GetWorkerPhaseCapacity(ctx, sess.workerID, time.Now().UTC().Format(time.RFC3339))
			if err != nil {
				continue
			}
			snapshot.ActiveJobs = capacity.ActiveSlots
			if !sess.phaseOccupancyAuthoritative.Load() {
				snapshot.ActiveRender = capacity.ActiveRender
				snapshot.ActivePrefetch = capacity.ActivePrefetch
				snapshot.ActivePublisher = capacity.ActivePublisher
			}
		}
		if !warmPeerEligible(snapshot, executor, phase, requiredCapabilities) {
			continue
		}
		peers = append(peers, snapshot)
	}
	return peers
}

// warmPeerEligible is the pure admission check for a warm-deferral target.
// It mirrors everything the matcher will verify before claiming (session,
// readiness, executor, capabilities and phase slots) so a warm but ineligible
// peer can never strand a READY task on the current worker.
func warmPeerEligible(snapshot placement.WorkerSnapshot, executor placement.ExecutorKey, phase placement.TaskPhase, requiredCapabilities []string) bool {
	if !snapshot.SessionAlive || !snapshot.Ready || snapshot.Draining || !snapshot.HasExecutor(executor) {
		return false
	}
	capabilities := snapshot.Capabilities.Set()
	for _, capability := range requiredCapabilities {
		if _, ok := capabilities[capability]; !ok {
			return false
		}
	}
	return snapshot.FreeSlotsForPhase(phase) > 0
}

func withoutTaskCandidate(candidates []placement.TaskCandidate, taskID string) []placement.TaskCandidate {
	remaining := make([]placement.TaskCandidate, 0, len(candidates)-1)
	for _, candidate := range candidates {
		if candidate.TaskID != taskID {
			remaining = append(remaining, candidate)
		}
	}
	return remaining
}

// sendClaimedTaskOffer builds the protobuf TaskOffer envelope from a
// successfully claimed task+attempt and sends it via the session's
// sendCh. Extracted from sendPushTaskOffer to keep the placement
// pipeline readable. On send failure the claim is released.
func (h *Handler) sendClaimedTaskOffer(
	ctx context.Context,
	sess *workerSession,
	tws *taskgraph.TaskWithSpec,
	attempt *taskattempts.TaskAttempt,
	leaseID string,
) {
	if h.laneCapacityExceeded(ctx, tws) {
		logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCPlacement, "[PLACEMENT] lane_capacity skip task=%s lane=longform worker=%s", tws.ID, sess.workerID)
		if releaseErr := h.taskRepo.ReleaseLease(ctx, tws.ID, sess.workerID, leaseID); releaseErr != nil {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] lane_capacity release task=%s: %v", tws.ID, releaseErr)
		}
		h.logLeaseRelease(tws.JobID, tws.ID, sess.workerID, leaseID, "lane_capacity")
		return
	}
	workerPayload, projectionErr := projectPayloadForWorker(tws.SpecPayload, tws.ExecutorVersion)
	if projectionErr != nil {
		logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] Failed to project payload for worker %s task %s: %v", sess.workerID, tws.ID, projectionErr)
		if releaseErr := h.taskRepo.ReleaseLease(ctx, tws.ID, sess.workerID, leaseID); releaseErr != nil {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] Failed to release claim for task %s after payload projection failure: %v", tws.ID, releaseErr)
		}
		return
	}
	inputDiag := diagnoseRenderInput(workerPayload)
	inputLevel := logging.LevelInfo
	if inputDiag.DuplicateClipStockCount > 0 {
		inputLevel = logging.LevelWarn
	}
	logGRPCf(ctx, inputLevel, logging.CodeGRPCPlacement,
		"[RENDER_INPUT_DIAGNOSTIC] job_id=%s task_id=%s worker_id=%s executor=%s scenes=%d declared_scene_duration_s=%.3f duplicate_clip_stock_scenes=%d duplicate_scene_indexes=%v runtime_assets=%d runtime_audio_present=%t overlays=%d copy_only=%t runtime_assets_pending=%t kind_clip_without_clip=%d clip_audio_selected=%d clip_audio_dropped=%d diagnosis=%q",
		tws.JobID, tws.ID, sess.workerID, tws.ExecutorID, inputDiag.Scenes,
		inputDiag.DeclaredSceneDurationS, inputDiag.DuplicateClipStockCount,
		inputDiag.DuplicateSceneIndexes, inputDiag.RuntimeAssets,
		inputDiag.RuntimeAudioPresent, inputDiag.Overlays, inputDiag.CopyOnly,
		inputDiag.RuntimeAssetsPending, inputDiag.KindClipWithoutClip,
		inputDiag.ClipAudioSelected, inputDiag.ClipAudioDropped, inputDiag.Diagnosis)

	// Fase D: validate/stamp the canonical compiled plan. Only a V2 plan that
	// was already present in the TaskSpec may be delivered through the V2 wire
	// keys. The compatibility compiler still persists its V1 plan on the
	// attempt for evidence, but must not place that V1 document in the V2
	// envelope: the worker's V2 resolver would (correctly) reject fields such
	// as job_id and attempt_id. Legacy tasks continue through their existing
	// payload path until they explicitly opt into CompiledRenderPlanV2.
	if _, _, v2Present := compiledV2Payload(tws.SpecPayload); v2Present {
		if planJSON, planSHA := h.compileAndStampAttemptRenderPlan(ctx, tws, attempt); planJSON != "" {
			workerPayload[contract.PayloadKeyCompiledRenderPlanJSON] = planJSON
			workerPayload[contract.PayloadKeyCompiledRenderPlanSHA] = planSHA
		}
	}
	// CompiledRenderPlanV2 has no safe legacy fallback: a missing or malformed
	// envelope must release the claim instead of offering a task that the
	// worker can only reject after lease acquisition. The only executor that
	// consumes this envelope is the canonical native packet-copy route.
	if isCompiledPlanExecutor(tws.ExecutorID) {
		if err := contract.ValidateCompiledRenderPlanV2Payload(workerPayload); err != nil {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] refusing compiled-plan task=%s executor=%s: invalid CompiledRenderPlanV2: %v", tws.ID, tws.ExecutorID, err)
			if releaseErr := h.taskRepo.ReleaseLease(ctx, tws.ID, sess.workerID, leaseID); releaseErr != nil {
				logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] failed to release compiled-plan claim task=%s: %v", tws.ID, releaseErr)
			}
			h.logLeaseRelease(tws.JobID, tws.ID, sess.workerID, leaseID, "compiled_plan_invalid")
			return
		}
	}

	var taskSpecPB *structpb.Struct
	if workerPayload != nil {
		var err error
		taskSpecPB, err = structpb.NewStruct(workerPayload)
		if err != nil {
			logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] Failed to encode TaskOffer payload for worker %s task %s: %v", sess.workerID, tws.ID, err)
			if releaseErr := h.taskRepo.ReleaseLease(ctx, tws.ID, sess.workerID, leaseID); releaseErr != nil {
				logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] Failed to release claim for task %s after TaskOffer payload encoding failure: %v", tws.ID, releaseErr)
			}
			h.logLeaseRelease(tws.JobID, tws.ID, sess.workerID, leaseID, "payload_encode_failed")
			return
		}
	}

	leaseDeadline := time.Now().UTC().Add(30 * time.Minute)
	jobRevision := int32(0)
	if h.jobsRepo != nil {
		job, err := h.jobsRepo.Get(ctx, tws.JobID)
		if err != nil {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] Failed to load job revision for task %s job %s: %v", tws.ID, tws.JobID, err)
		} else if job != nil {
			jobRevision = int32(job.Revision)
		}
	}

	env := &pb.MasterToWorkerEnvelope{
		MessageId:       fmt.Sprintf("taskoffer-%s-%s", sess.workerID, tws.ID),
		WorkerId:        sess.workerID,
		SentAt:          timestamppb.Now(),
		ProtocolVersion: controltransport.ProtocolVersionCurrent,
		Msg: &pb.MasterToWorkerEnvelope_TaskOffer{
			TaskOffer: &pb.TaskOffer{
				TaskId:          tws.ID,
				JobId:           tws.JobID,
				AttemptId:       attempt.ID,
				ExecutorId:      tws.ExecutorID,
				ExecutorVersion: int32(tws.ExecutorVersion),
				TaskSpec:        taskSpecPB,
				LeaseId:         leaseID,
				LeaseDeadline:   timestamppb.New(leaseDeadline),
				AttemptNumber:   int32(attempt.AttemptNumber),
				Revision:        int32(tws.Revision),
				JobRevision:     jobRevision,
			},
		},
	}

	offeredAt := time.Now().UTC()
	if !safeSend(sess.sendCh, &outboundMessage{Envelope: env}) {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] sendCh full/closed for TaskOffer to worker %s — releasing claim for task %s", sess.workerID, tws.ID)
		if releaseErr := h.taskRepo.ReleaseLease(ctx, tws.ID, sess.workerID, leaseID); releaseErr != nil {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] Failed to release claim for task %s after send failure: %v", tws.ID, releaseErr)
		}
		h.logLeaseRelease(tws.JobID, tws.ID, sess.workerID, leaseID, "send_backpressure")
		return
	}

	sess.pendingTaskOffer = tws
	sess.pendingTaskOfferAt = offeredAt
	if h.dbStore != nil {
		if err := h.dbStore.LogJobEvent(tws.JobID, "lease.offered", map[string]interface{}{
			"task_id": tws.ID, "attempt_id": attempt.ID, "lease_id": leaseID,
			"worker_id": sess.workerID, "offered_at": offeredAt,
		}); err != nil {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed,
				"[PLACEMENT] persist lease offer timestamp failed job=%s task=%s: %v", tws.JobID, tws.ID, err)
		}
	}
	logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCPlacement, "[PLACEMENT] TaskOffer queued for worker %s: task=%s job=%s attempt=%s lease=%s executor=%s@%d rev=%d", sess.workerID, tws.ID, tws.JobID, attempt.ID, leaseID, tws.ExecutorID, tws.ExecutorVersion, tws.Revision)
}

// compileAndStampAttemptRenderPlan stamps the already-compiled
// CompiledRenderPlanV2 (produced at enqueue time) onto the freshly-minted
// attempt and returns the canonical document + its SHA256 so the caller can
// DELIVER the plan in the TaskOffer payload. The legacy V1 RenderPlanCompiler
// is retired: only a pre-compiled V2 envelope in the TaskSpec is stamped, and
// a task without one skips the stamp entirely. Best-effort and NIL-safe — a
// missing repo, an invalid envelope, or a persist failure returns ("", ""),
// so the worker offer is never blocked by plan stamping.
func (h *Handler) compileAndStampAttemptRenderPlan(ctx context.Context, tws *taskgraph.TaskWithSpec, attempt *taskattempts.TaskAttempt) (string, string) {
	if h == nil || tws == nil || attempt == nil {
		return "", ""
	}
	if h.taskAttemptRepo == nil {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCRenderPlan, "[RENDERPLAN] skipped task=%s attempt=%s reason=persistence_unavailable", tws.ID, attempt.ID)
		return "", ""
	}

	// V2 is compiled before the task is persisted. Re-validate the exact
	// bytes delivered in the TaskSpec and stamp those bytes, rather than
	// reconstructing a second plan from legacy float-based fields.
	rawJSON, rawSHA, present := compiledV2Payload(tws.SpecPayload)
	if !present {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCRenderPlan, "[RENDERPLAN] skipped task=%s attempt=%s reason=no_compiled_v2", tws.ID, attempt.ID)
		return "", ""
	}
	if err := contract.ValidateCompiledRenderPlanV2Payload(tws.SpecPayload); err != nil {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCRenderPlan, "[RENDERPLAN] skipped task=%s attempt=%s reason=v2_validation_error error=%v", tws.ID, attempt.ID, err)
		return "", ""
	}
	if err := h.taskAttemptRepo.UpsertRenderPlan(ctx, attempt.ID, contract.CompiledPlanVersionV2, rawSHA, rawJSON); err != nil {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCRenderPlan, "[RENDERPLAN] skipped task=%s attempt=%s reason=v2_persist_error error=%v", tws.ID, attempt.ID, err)
		return "", ""
	}
	logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCRenderPlan, "[RENDERPLAN] stamped V2 attempt=%s task=%s plan_version=%d plan_sha256=%s", attempt.ID, tws.ID, contract.CompiledPlanVersionV2, rawSHA[:16])
	return rawJSON, rawSHA
}

func compiledV2Payload(payload map[string]interface{}) (string, string, bool) {
	if payload == nil {
		return "", "", false
	}
	rawJSON, hasJSON := payload[contract.PayloadKeyCompiledRenderPlanJSON].(string)
	rawSHA, hasSHA := payload[contract.PayloadKeyCompiledRenderPlanSHA].(string)
	if !hasJSON && !hasSHA {
		return "", "", false
	}
	return rawJSON, rawSHA, true
}

func isCompiledPlanExecutor(executorID string) bool {
	return executorID == contract.VideoAssemblyCopyExecutorID ||
		strings.HasPrefix(executorID, contract.VideoAssemblyCopyExecutorID+"@")
}

// recordPlacementRejections logs the rejection reasons produced by the
// placement matcher and increments the per-reason Prometheus counter
// via the PlacementRejectionSink (when wired).
func (h *Handler) recordPlacementRejections(snapshot placement.WorkerSnapshot, rejections []placement.Rejection) {
	for _, r := range rejections {
		logGRPCf(context.Background(), logging.LevelInfo, logging.CodeGRPCPlacement, "[PLACEMENT] Rejection worker=%s task=%s code=%s detail=%s", snapshot.WorkerID, r.TaskID, r.Code, r.Detail)
		if h.placementRejectionSink != nil {
			h.placementRejectionSink.RecordPlacementRejection(string(r.Code))
		}
	}
}
