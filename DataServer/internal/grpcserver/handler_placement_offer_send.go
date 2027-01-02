package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"velox-server/internal/logging"
	"velox-server/internal/placement"
	"velox-server/internal/taskgraph"
)

// claimAndOfferCandidate performs the authoritative claim, post-claim fencing
// and delivery of one selected candidate. It is a no-op when the claim loses
// a race or the session changed while claiming.
func (h *Handler) claimAndOfferCandidate(
	ctx context.Context,
	workerID string,
	sess *workerSession,
	snapshot placement.WorkerSnapshot,
	candidate placement.TaskCandidate,
	offerStartedAt time.Time,
) {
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
		if errors.Is(err, taskgraph.ErrLaneCapacityFull) {
			logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCPlacement,
				"[PLACEMENT] lane_capacity skip task=%s worker=%s", candidate.TaskID, workerID)
			return
		}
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
	current := h.getSession(workerID)
	if current != sess ||
		current.sessionID != snapshot.SessionID ||
		current.capabilityRevision.Load() != snapshot.CapabilityRevision {
		if releaseErr := h.taskRepo.ReleaseLease(ctx, tws.ID, workerID, leaseID); releaseErr != nil {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] ReleaseLease after fencing failure worker=%s task=%s: %v", workerID, tws.ID, releaseErr)
		}
		h.logLeaseRelease(tws.JobID, tws.ID, workerID, leaseID, "fencing_failed")
		return
	}

	h.deliverClaimedTask(ctx, workerID, sess, tws, attempt, leaseID, offerStartedAt)
}
