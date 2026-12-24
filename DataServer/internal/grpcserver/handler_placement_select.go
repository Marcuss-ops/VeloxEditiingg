package grpcserver

import (
	"context"

	"velox-server/internal/logging"
	"velox-server/internal/placement"
	"velox-server/internal/taskgraph"
)

// selectPlacementCandidate runs the matcher/preparation loop and returns the
// first candidate that can be claimed now. It mirrors the existing behavior:
// blocked or deferred candidates are skipped in this pass and stay READY.
func (h *Handler) selectPlacementCandidate(
	ctx context.Context,
	workerID string,
	snapshot placement.WorkerSnapshot,
	candidates []placement.TaskCandidate,
	cachedReservations *[]taskgraph.FutureReservationWithPayload,
) *placement.TaskCandidate {
	remaining := candidates
	for len(remaining) > 0 {
		result := h.placementMatcher.Select(snapshot, remaining)
		if result.Candidate == nil {
			h.recordPlacementRejections(snapshot, result.Rejections)
			return nil
		}
		selected := *result.Candidate
		candidate := &selected

		canClaim, err := h.ensureFutureReservationOwnershipWithReservations(ctx, workerID, candidate, cachedReservations)
		if err != nil {
			logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] future reservation fallback check failed worker=%s task=%s: %v", workerID, candidate.TaskID, err)
			return nil
		}
		if !canClaim {
			logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] candidate skipped while another worker owns preparation worker=%s task=%s", workerID, candidate.TaskID)
			remaining = withoutTaskCandidate(remaining, candidate.TaskID)
			continue
		}

		// Cache-aware worker scoring: when another eligible worker already
		// holds a strictly larger fraction of this task's inputs in its CAS,
		// leave the task READY for that worker instead of forcing a full
		// download here. Preparation reservations are authoritative and are
		// never deferred.
		if h.deferToWarmAffinity(ctx, snapshot, *candidate, cachedReservations) {
			remaining = withoutTaskCandidate(remaining, candidate.TaskID)
			continue
		}

		blocked := false
		if gate := h.getPrepGate(); h.config.StrictPrefetchClaim && gate != nil {
			decision, err := gate.EnsurePreparedWithReservations(ctx, workerID, candidate, cachedReservations)
			if err != nil {
				logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate check failed worker=%s task=%s: %v", workerID, candidate.TaskID, err)
				return nil
			}
			switch decision {
			case PreparationReady, PreparationNotRequired:
				// Proceed to claim this candidate.
			case PreparationWaiting, PreparationExpired, PreparationRejected:
				blocked = true
			default:
				logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate UNKNOWN decision=%s worker=%s task=%s", decision, workerID, candidate.TaskID)
				return nil
			}
		} else if h.config.StrictPrefetchClaim {
			// Fallback: gate not wired (test/legacy path).
			prepared, err := h.ensurePreparedBeforeClaim(ctx, workerID, candidate)
			if err != nil {
				logGRPCf(ctx, logging.LevelError, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate check failed worker=%s task=%s: %v", workerID, candidate.TaskID, err)
				return nil
			}
			if !prepared {
				h.refreshFutureAssetPlan(ctx, workerID, "")
				blocked = true
			}
		}
		if !blocked {
			return candidate
		}
		logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] candidate skipped while preparation is pending worker=%s task=%s", workerID, candidate.TaskID)
		remaining = withoutTaskCandidate(remaining, candidate.TaskID)
	}
	return nil
}
