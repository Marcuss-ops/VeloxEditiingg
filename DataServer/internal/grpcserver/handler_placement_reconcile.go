package grpcserver

import (
	"context"
	"time"

	"velox-server/internal/logging"
	"velox-server/internal/taskgraph"
)

// reconcilePendingOffer resolves an in-flight offer before a new placement
// pass. It returns true when the session still has a valid pending offer (or
// one just promoted to RUNNING) and the caller must stop this tick.
func (h *Handler) reconcilePendingOffer(ctx context.Context, sess *workerSession, workerID string) bool {
	if sess.pendingTaskOffer == nil {
		return false
	}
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
		return true
	}
	if !stale {
		return true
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
	return false
}
