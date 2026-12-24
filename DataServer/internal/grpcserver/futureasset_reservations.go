package grpcserver

// futureasset_reservations.go builds the desired reservation list from
// candidates and handles reconciliation with the store.  It also owns
// the post-send reservation state transitions (RESERVED → PLANNING).

import (
	"context"
	"fmt"
	"strings"
	"time"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/logging"
	"velox-server/internal/placement"
	"velox-server/internal/taskgraph"
	"velox-shared/contract/assembly"
	"velox-shared/futureasset"
)

// buildDesiredReservations iterates candidates and produces the desired
// reservation list and job manifest list.  Existing ownership is sticky;
// new reservations are acquired via TryReserveFutureTask only within the
// prefetch horizon.
func (h *Handler) buildDesiredReservations(
	ctx context.Context,
	workerID string,
	candidates []placement.TaskCandidate,
	owned map[string]taskgraph.FutureReservationWithPayload,
	reservedByOther map[string]struct{},
	snapshot placement.WorkerSnapshot,
	warmSnapshots []assembly.WorkerPlacementSnapshot,
	store taskgraph.FutureReservationStore,
	prefetchLimit int,
	protectionLimit int,
	skipCounts *prefetchSkipCounter,
	currentJobID string,
) (
	desired []taskgraph.FutureReservation,
	jobs []futureasset.Job,
) {
	// The job that triggered PREPARE/FINALIZE must win the first hard
	// reservation slot.  Without this ordering, an already-populated
	// prefetch horizon can include the new task only as a protection job
	// (reservation_id=""), which sends a plan but leaves the preparation gate
	// with no worker-affinity lease to advance or claim.
	candidates = prioritizeCurrentJobCandidates(candidates, currentJobID)
	desired = make([]taskgraph.FutureReservation, 0, prefetchLimit)
	jobs = make([]futureasset.Job, 0, protectionLimit)

	for _, candidate := range candidates {
		if len(jobs) >= protectionLimit {
			break
		}
		if _, blocked := reservedByOther[candidate.TaskID]; blocked {
			skipCounts.add(SkipReservedByOther)
			continue
		}
		if existing, exists := owned[candidate.TaskID]; exists {
			// Existing ownership is sticky until TTL/reconciliation, but its
			// payload is only the snapshot captured when PREPARE reserved it.
			// FINALIZE patches runtime_assets (including direct HTTPS locators)
			// on the task spec, so a refresh must read that current payload rather
			// than replaying the stale PREPARE snapshot to the worker.
			payload := latestFutureTaskPayload(ctx, store, candidate.TaskID, existing.Payload)
			reservation := existing.FutureReservation
			reservation.Distance = len(jobs) + 1
			// Keep the same reservation lineage while certifying the expanded
			// manifest against the revision placement will actually claim.
			reservation.TaskRevision = candidate.Revision
			desired = append(desired, reservation)
			jobs = append(jobs, futureasset.Job{
				JobID:         existing.JobID,
				TaskID:        existing.TaskID,
				ReservationID: existing.ReservationID,
				TaskRevision:  candidate.Revision,
				Assets:        h.futureAssetManifestsWithCatalog(ctx, payload),
			})
			continue
		}

		payload, err := store.FutureTaskPayload(ctx, candidate.TaskID)
		if err != nil {
			skipCounts.add(SkipPayloadUnavailable)
			continue
		}
		assets := h.futureAssetManifestsWithCatalog(ctx, payload)
		if !h.prefetchAssetsAdmitted(ctx, assets, skipCounts) {
			continue
		}
		candidateWarmSnapshots := warmSnapshots
		if candidate.Executor.Valid() {
			candidateWarmSnapshots = h.warmPlacementSnapshotsForExecutor(candidate.Executor)
		}
		decision, err := selectWarmPlacement(candidateWarmSnapshots, assets)
		// The task currently being dispatched is already owned by the normal
		// placement decision.  It must be allowed to establish its own
		// preparation reservation on that worker; applying warm-cache affinity
		// here can make every worker reject the same first job and strand it in
		// reservation_pending forever.  Cache affinity remains authoritative for
		// lookahead tasks.
		if candidate.JobID != currentJobID && (err != nil || decision.WorkerID != workerID) {
			skipCounts.add(SkipDifferentWarmWorker)
			continue
		}
		match := h.placementMatcher.Select(snapshot, []placement.TaskCandidate{candidate})
		if match.Candidate == nil {
			skipCounts.add(SkipPlacementRejected)
			continue
		}
		reservation := taskgraph.FutureReservation{
			TaskID:        candidate.TaskID,
			JobID:         candidate.JobID,
			WorkerID:      workerID,
			ReservationID: fmt.Sprintf("future:%s:%s", workerID, candidate.TaskID),
			TaskRevision:  candidate.Revision,
			Distance:      len(jobs) + 1,
			State:         taskgraph.ReservationReserved,
			ExpiresAt:     time.Now().UTC().Add(h.futureAssetPlanTTL()),
		}
		if len(jobs) < prefetchLimit {
			acquired, err := store.TryReserveFutureTask(ctx, reservation)
			if err != nil {
				logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPrefetchFailed,
					"[PREFETCH] reserve worker=%s task=%s: %v", workerID, candidate.TaskID, err)
				continue
			}
			if !acquired {
				skipCounts.add(SkipReservationConflict)
				continue
			}
			logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCPrefetch,
				"[PREFETCH_TIMING] event=reservation_created worker=%s task=%s at=%s",
				workerID, candidate.TaskID, time.Now().UTC().Format(time.RFC3339Nano))
			h.persistReservationCreated(ctx, candidate.JobID, workerID, candidate.TaskID, reservation.ReservationID, reservation.Distance)
		} else {
			// N+4..N+10 are retention forecasts only — no hard reservation.
			reservation.ReservationID = ""
		}
		if reservation.ReservationID != "" {
			desired = append(desired, reservation)
		}
		jobs = append(jobs, futureasset.Job{
			JobID:         candidate.JobID,
			TaskID:        candidate.TaskID,
			ReservationID: reservation.ReservationID,
			TaskRevision:  candidate.Revision,
			Assets:        assets,
		})
	}
	return desired, jobs
}

func prioritizeCurrentJobCandidates(candidates []placement.TaskCandidate, currentJobID string) []placement.TaskCandidate {
	if currentJobID == "" || len(candidates) < 2 {
		return candidates
	}
	prioritized := make([]placement.TaskCandidate, 0, len(candidates))
	rest := make([]placement.TaskCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.JobID == currentJobID {
			prioritized = append(prioritized, candidate)
			continue
		}
		rest = append(rest, candidate)
	}
	if len(prioritized) == 0 {
		return candidates
	}
	return append(prioritized, rest...)
}

// reconcileReservations persists the desired reservation list and returns
// the post-reconciliation timestamp.
func (h *Handler) reconcileReservations(
	ctx context.Context,
	workerID string,
	store taskgraph.FutureReservationStore,
	desired []taskgraph.FutureReservation,
) (time.Time, bool) {
	if err := store.ReconcileFutureReservations(ctx, workerID, desired); err != nil {
		logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPrefetchFailed,
			"[PREFETCH] reconcile worker=%s: %v", workerID, err)
		return time.Time{}, false
	}
	return time.Now().UTC(), true
}

// updateReservationStates advances only freshly-created RESERVED reservations
// to PLANNING after the plan has been sent. Existing PLANNING/PREPARING/
// PREPARED reservations are deliberately left untouched: a refresh is not a
// lifecycle reset and must never downgrade already-prepared evidence.
func (h *Handler) updateReservationStates(
	ctx context.Context,
	store taskgraph.FutureReservationStore,
	desired []taskgraph.FutureReservation,
) {
	for _, r := range desired {
		if r.ReservationID == "" {
			continue
		}
		if r.State != "" && r.State != taskgraph.ReservationReserved {
			continue
		}
		_ = store.UpdateReservationState(ctx, r.ReservationID, taskgraph.ReservationPlanning)
	}
}

// latestFutureTaskPayload refreshes the snapshot held by a reservation after
// PREPARE/FINALIZE payload patches. The fallback preserves legacy callers if
// the task payload lookup is temporarily unavailable.
func latestFutureTaskPayload(ctx context.Context, store taskgraph.FutureReservationStore, taskID string, fallback []byte) []byte {
	if store == nil || strings.TrimSpace(taskID) == "" {
		return fallback
	}
	if latest, err := store.FutureTaskPayload(ctx, taskID); err == nil && len(latest) > 0 {
		return latest
	}
	return fallback
}

// prefetchAssetsAdmitted filters candidates whose assets are known to be
// unavailable at the Master asset bridge. Only terminal admission rejections
// skip the candidate; missing checker data fails open so prefetch keeps
// working when admission evidence is not wired (LEAN-06).
func (h *Handler) prefetchAssetsAdmitted(ctx context.Context, assets []futureasset.AssetManifest, skipCounts *prefetchSkipCounter) bool {
	if h == nil || h.assetService == nil || len(assets) == 0 {
		return true
	}
	requirements := make([]voiceoverassets.AssetAdmissionRequirement, 0, len(assets))
	for _, asset := range assets {
		if strings.TrimSpace(asset.AssetID) == "" {
			continue
		}
		requirements = append(requirements, voiceoverassets.AssetAdmissionRequirement{
			AssetID: asset.AssetID, SHA256: asset.SHA256, SizeBytes: asset.SizeBytes,
			Kind: asset.Role,
		})
	}
	if len(requirements) == 0 {
		return true
	}
	report, err := h.assetService.AdmissionPreflight(ctx, requirements)
	if err != nil || report == nil {
		return true
	}
	for _, item := range report.Items {
		if item.State != "REJECTED" {
			continue
		}
		switch item.Issue {
		case "asset_quarantined":
			skipCounts.add(SkipAssetQuarantined)
			return false
		case "asset_not_registered", "asset_blob_missing", "asset_not_ready":
			skipCounts.add(SkipAssetNotAdmitted)
			return false
		}
	}
	return true
}
