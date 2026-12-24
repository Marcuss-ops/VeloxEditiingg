package grpcserver

import (
	"context"
	"fmt"
	"time"

	"velox-server/internal/logging"
	"velox-server/internal/placement"
	"velox-server/internal/taskgraph"
)

// evaluatePreparedReservation runs the TTL/state/evidence/attempt-verification
// gates after the reservation has been resolved or created (ARCH-06).
func (pg *PreparationGate) evaluatePreparedReservation(
	ctx context.Context,
	workerID string,
	candidate *placement.TaskCandidate,
	reservation taskgraph.FutureReservationWithPayload,
	liveTaskPayload []byte,
) (PreparationDecision, error) {
	var err error
	_ = err
	// A placement pass may have snapshotted the reservation before FINALIZE
	// committed runtime_assets_pending=false. Re-read the task spec once so a
	// stale pass cannot pin an already-prepared task behind the gate until the
	// next tick/reservation invalidation.
	if fresh, payloadErr := pg.store.FutureTaskPayload(ctx, candidate.TaskID); payloadErr != nil {
		return PreparationWaiting, fmt.Errorf("preparation gate: refresh task payload: %w", payloadErr)
	} else if len(fresh) > 0 {
		reservation.Payload = fresh
	}

	// PREPARE intentionally reserves and downloads the initial stock/clip
	// assets, but must not render until FINALIZE clears this marker on the
	// same TaskSpec. Keeping the decision here preserves the existing strict
	// reservation/certificate path and the worker affinity.
	// The reservation list is a placement-pass snapshot and may have been
	// loaded before FINALIZE committed its TaskSpec update. The task spec is
	// authoritative for this gate bit; re-read it immediately before deciding
	// whether assembly is still blocked. Prepared asset manifests remain bound
	// to the reservation snapshot and are independently checked below.
	if liveTaskPayload == nil {
		liveTaskPayload, err = pg.store.FutureTaskPayload(ctx, candidate.TaskID)
		if err != nil {
			return PreparationWaiting, err
		}
	}
	if runtimeAssetsPending(liveTaskPayload) {
		logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate BLOCKED runtime_assets_pending worker=%s task=%s reservation=%s task_revision=%d reservation_revision=%d", workerID, candidate.TaskID, reservation.ReservationID, candidate.Revision, reservation.TaskRevision)
		return PreparationWaiting, nil
	}
	if runtimeAssetsPending(reservation.Payload) {
		logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate refreshed stale reservation payload worker=%s task=%s reservation=%s task_revision=%d reservation_revision=%d", workerID, candidate.TaskID, reservation.ReservationID, candidate.Revision, reservation.TaskRevision)
	}

	// TTL expiry gate.
	if !reservation.ExpiresAt.IsZero() && time.Now().UTC().After(reservation.ExpiresAt) {
		logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate BLOCKED expired worker=%s task=%s reservation=%s expired_at=%s", workerID, candidate.TaskID, reservation.ReservationID, reservation.ExpiresAt.Format(time.RFC3339))
		return PreparationExpired, nil
	}

	// A PLANNING or PREPARING reservation must be evaluated against its
	// preparation evidence before it can transition to PREPARED. RESERVED
	// remains blocked until the plan has been sent. PREPARING is deliberately
	// not an early-return state: the worker's evidence is what advances the
	// reservation out of PREPARING. Returning here would strand every
	// reservation after its first prepared-asset event.
	if reservation.State == taskgraph.ReservationExpired {
		logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate BLOCKED state=%s worker=%s task=%s reservation=%s", reservation.State, workerID, candidate.TaskID, reservation.ReservationID)
		return PreparationExpired, nil
	}
	if reservation.State == taskgraph.ReservationReserved {
		// RESERVED means ownership exists but the worker has not yet been
		// given a plan that can start the downloads. This state can survive a
		// lost send or a reconnect between reservation creation and plan
		// delivery. Re-drive the worker-scoped snapshot before returning
		// WAITING; the operation is idempotent and preserves the fail-closed
		// claim gate until matching PREPARED evidence arrives.
		if pg.handler != nil && pg.handler.getSession(workerID) != nil {
			pg.handler.refreshFutureAssetPlan(ctx, workerID, candidate.JobID)
		}
		logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate BLOCKED state=%s worker=%s task=%s reservation=%s", reservation.State, workerID, candidate.TaskID, reservation.ReservationID)
		return PreparationWaiting, nil
	}

	// Drive state transitions when the reservation state is empty (legacy).
	// Once evidence exists, the reservation should be at least PREPARING.
	if reservation.State == "" {
		assets := pg.handler.futureAssetManifestsWithCatalog(ctx, reservation.Payload)
		if len(assets) > 0 {
			pg.handler.preparedMu.RLock()
			prepared := pg.handler.prepared[reservation.ReservationID]
			hasPreparedAssets := len(prepared) > 0
			pg.handler.preparedMu.RUnlock()
			if hasPreparedAssets {
				_ = pg.store.UpdateReservationState(ctx, reservation.ReservationID, taskgraph.ReservationPreparing)
			}
		}
	}

	prepared, err := pg.reservationPrepared(ctx, workerID, reservation)
	if err != nil {
		return PreparationWaiting, err
	}
	if !prepared {
		logGRPCf(ctx, logging.LevelDebug, logging.CodeGRPCPlacementFailed, "[PLACEMENT] preparation gate BLOCKED worker=%s task=%s reservation=%s", workerID, candidate.TaskID, reservation.ReservationID)
		return PreparationWaiting, nil
	}

	// Attempt identity verification.
	assets := pg.handler.futureAssetManifestsWithCatalog(ctx, reservation.Payload)
	cert := pg.buildCertificate(reservation.ReservationID, assets)
	if ok, reason := verifyAttempt(cert, workerID, candidate.Revision, reservation.ReservationID); !ok {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, "[PLACEMENT] attempt verification FAILED worker=%s task=%s reservation=%s reason=%s", workerID, candidate.TaskID, reservation.ReservationID, reason)
		return PreparationWaiting, nil
	}

	// Drive the reservation to PREPARED state on successful gate pass.
	if reservation.State != taskgraph.ReservationPrepared {
		_ = pg.store.UpdateReservationState(ctx, reservation.ReservationID, taskgraph.ReservationPrepared)
	}

	return PreparationReady, nil
}
