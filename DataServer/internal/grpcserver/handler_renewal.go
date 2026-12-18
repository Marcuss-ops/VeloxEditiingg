// Package grpcserver / handler_renewal.go
//
// TaskLeaseRenewal handler, sliced out of handler_jobs.go so each
// task-lifecycle message type owns a file.
package grpcserver

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"velox-server/internal/jobs"
	"velox-server/internal/logging"
	"velox-server/internal/taskattempts"
	"velox-server/internal/taskgraph"
	"velox-server/internal/telemetry"
	pb "velox-shared/controltransport/pb"
)

const (
	defaultPreparationNoProgressTimeout = 120 * time.Second
	defaultPreparationMaxDuration       = 60 * time.Minute
)

// preparationLeaseFailure returns a terminal reason only for expired
// preparation work. Progress timestamps come from the worker runtime
// projection; a missing projection does not turn a live, newly accepted lease
// into a false stall.
func preparationLeaseFailure(now, startedAt, lastProgressAt time.Time, phase string, noProgressTimeout, maxDuration time.Duration) (string, bool) {
	if startedAt.IsZero() {
		return "", false
	}
	phase = strings.ToLower(strings.TrimSpace(phase))
	if phase != "prefetching" && phase != "waiting_runtime_assets" && phase != "verifying_assets" {
		return "", false
	}
	if maxDuration <= 0 {
		maxDuration = defaultPreparationMaxDuration
	}
	if noProgressTimeout <= 0 {
		noProgressTimeout = defaultPreparationNoProgressTimeout
	}
	if now.Sub(startedAt) >= maxDuration {
		return "PREPARATION_MAX_DURATION", true
	}
	if lastProgressAt.IsZero() {
		lastProgressAt = startedAt
	}
	if now.Sub(lastProgressAt) >= noProgressTimeout {
		return "PREPARATION_NO_PROGRESS", true
	}
	return "", false
}

// handleTaskRenewal processes a typed TaskLeaseRenewal via gRPC stream.
// fix/identity-tuple-mandatory: the worker sends the full 6-field
// identity tuple on every renewal. We validate all fields are present
// then issue the CAS-backed RenewLease against the live DB revision.
func (h *Handler) handleTaskRenewal(workerID string, tr *pb.TaskLeaseRenewal, sess *workerSession) {
	if tr == nil || h.taskRepo == nil || sess == nil || sess.workerID != workerID {
		return
	}
	taskID := tr.GetTaskId()
	jobID := tr.GetJobId()
	attemptID := tr.GetAttemptId()
	leaseID := tr.GetLeaseId()
	attemptNumber := tr.GetAttemptNumber()
	renewalRevision := tr.GetRevision()

	// Inherit the stream trace context so this latency-critical renewal
	// correlates with the worker's trace (mirrors the ingest_result span
	// in handler_result.go).
	ctx := context.Background()
	if sess != nil && sess.ctx != nil {
		ctx = sess.ctx
	}
	ctx, span := telemetry.StartSpan(ctx, "task_lease_renewal",
		attribute.String("velox.task_id", taskID),
		attribute.String("velox.worker_id", workerID),
		attribute.String("velox.lease_id", leaseID),
	)
	defer span.End()

	t, err := h.taskRepo.Get(ctx, taskID)
	if err != nil || t == nil {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCLeaseRenewalRefused, "[GRPC] TaskLeaseRenewal task %s not found: %v", taskID, err)
		return
	}
	// A cancelled parent is a terminal fence for its active task.  Do this
	// before accepting another renewal: otherwise an operator cancellation
	// can leave the worker BUSY until the lease TTL expires, and the worker can
	// keep extending that TTL indefinitely.  The task repository owns the
	// atomic Task + TaskAttempt transition and clears the lease tuple.
	if h.jobsRepo != nil {
		job, jobErr := h.jobsRepo.Get(ctx, t.JobID)
		if jobErr != nil {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCLeaseRenewalFailed, "[GRPC] TaskLeaseRenewal parent lookup failed for task %s: %v", taskID, jobErr)
			return
		}
		if job != nil && job.Status == jobs.StatusCancelled {
			if err := h.taskRepo.TransitionTaskToTerminalAtomic(
				ctx,
				taskID,
				workerID,
				leaseID,
				taskgraph.StatusCancelled,
				taskattempts.AttemptStatusCancelled,
				"TASK_CANCELLED",
				"parent job was cancelled",
			); err != nil {
				logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCLeaseRenewalFailed, "[GRPC] TaskLeaseRenewal cancellation convergence failed for task %s: %v", taskID, err)
			} else {
				logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCLeaseRenewal, "[GRPC] TaskLeaseRenewal revoked cancelled parent task %s for worker %s", taskID, workerID)
			}
			return
		}
	}
	if t.Status != taskgraph.StatusLeased && t.Status != taskgraph.StatusRunning {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCLeaseRenewalRefused, "[GRPC] TaskLeaseRenewal from worker %s refused — task %s is not leasable (status=%s)", workerID, taskID, t.Status)
		return
	}
	wireIdentity := taskIdentityFromWire(taskID, jobID, attemptID, leaseID, int(attemptNumber), int(renewalRevision), workerID)
	if err := validateTaskIdentity(wireIdentity, taskIdentityFromTask(t)); err != nil {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCLeaseRenewalRefused, "[GRPC] TaskLeaseRenewal from worker %s refused — identity validation failed for task %s: %v", workerID, taskID, err)
		return
	}

	// Fence renewal to the authenticated stream session and hold the
	// registry read lock through the repository CAS. This prevents an old
	// stream from renewing a task after a same-worker reconnect.
	h.mu.RLock()
	defer h.mu.RUnlock()
	if !h.isCurrentSessionLocked(workerID, sess) {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCLeaseRenewalRefused, "[GRPC] TaskLeaseRenewal from worker %s refused — session was replaced before CAS for task %s", workerID, taskID)
		return
	}

	if h.dbStore != nil {
		runtime, runtimeErr := h.dbStore.GetWorkerTaskRuntimeByTask(ctx, taskID, t.JobID)
		if runtimeErr != nil {
			logGRPCf(ctx, logging.LevelError, logging.CodeGRPCLeaseRenewalFailed, "[GRPC] TaskLeaseRenewal progress lookup failed for task %s: %v", taskID, runtimeErr)
			return
		}
		if runtime != nil && runtime.AttemptID == attemptID && runtime.LeaseID == leaseID && runtime.WorkerID == workerID {
			startedAt := time.Time{}
			if t.StartedAt != nil {
				startedAt = *t.StartedAt
			} else if parsed, parseErr := time.Parse(time.RFC3339Nano, runtime.StartedAt); parseErr == nil {
				startedAt = parsed
			}
			lastProgressAt, _ := time.Parse(time.RFC3339Nano, runtime.LastProgressAt)
			if code, expired := preparationLeaseFailure(time.Now().UTC(), startedAt, lastProgressAt, runtime.ProgressPhase, h.config.PreparationNoProgressTimeout, h.config.PreparationMaxDuration); expired {
				logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCLeaseRenewalRefused, "[GRPC] TaskLeaseRenewal expired task %s: %s", taskID, code)
				if h.cmdMgr == nil {
					logGRPCf(ctx, logging.LevelError, logging.CodeGRPCLeaseRenewalFailed, "[GRPC] cannot cancel expired preparation job %s: command manager is not configured", t.JobID)
				} else if _, cancelErr := h.cmdMgr.PushCommandWithIdempotencyKey(workerID, "cancel_job", "preparation-expiry:"+taskID+":"+leaseID, map[string]interface{}{"job_id": t.JobID, "reason": code}); cancelErr != nil {
					logGRPCf(ctx, logging.LevelError, logging.CodeGRPCLeaseRenewalFailed, "[GRPC] failed to cancel expired preparation job %s on worker %s: %v", t.JobID, workerID, cancelErr)
				}
				// Do not close the Task/Attempt here. The worker's cancellation
				// result must pass through the normal ingestion transaction so
				// retry policy and parent Job state converge together. If the
				// Worker is unreachable, the unrenewed lease is handled by the
				// existing stale-attempt reconciler.
				return
			}
		}
	}

	expiry := time.Now().UTC().Add(30 * time.Minute)
	if tr.GetRequestedExpiry() != nil {
		expiry = tr.GetRequestedExpiry().AsTime()
	}

	if err := h.taskRepo.RenewLease(ctx, taskID, workerID, leaseID, expiry, int(renewalRevision)); err != nil {
		logGRPCf(ctx, logging.LevelError, logging.CodeGRPCLeaseRenewalFailed, "[GRPC] TaskLeaseRenewal failed for %s (worker %s lease %s): %v", taskID, workerID, leaseID, err)
		return
	}
	logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCLeaseRenewal, "[GRPC] TaskLeaseRenewal extended task %s for worker %s lease=%s", taskID, workerID, leaseID)
}
