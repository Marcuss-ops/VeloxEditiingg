// Package pipeline contains response shapers for the remote pipeline-run API.
package pipeline

import (
	"context"

	"github.com/gin-gonic/gin"

	"velox-server/internal/deliverystore"
	"velox-server/internal/forwardingcontract"
	"velox-server/internal/pipelineruns"
	"velox-server/internal/repository"
)

// buildPipelineRunProjection builds the full status projection from a
// pipeline_runs row. When the row has a velox_job_id, it enriches the
// response with worker/artifact/delivery state from the job layer.
func (h *Handlers) buildPipelineRunProjection(ctx context.Context, pr *pipelineruns.PipelineRun, clientID string) gin.H {
	response := gin.H{
		"id":              pr.ID,
		"request_id":      pr.RequestID,
		"idempotency_key": pr.IdempotencyKey,
		"status":          string(pr.Status),
		"current_stage":   pr.CurrentStage,
		"remote_provider": pr.RemoteProvider,
		"remote_job_id":   pr.RemoteJobID,
		"forwarding_id":   pr.ForwardingID,
		"velox_job_id":    pr.VeloxJobID,
		"artifact_id":     pr.ArtifactID,
		"delivery_id":     pr.DeliveryID,
		"created_at":      pr.CreatedAt,
		"updated_at":      pr.UpdatedAt,
	}
	if !pr.CompletedAt.IsZero() {
		response["completed_at"] = pr.CompletedAt
	}
	if pr.ErrorCode != "" {
		response["error_code"] = pr.ErrorCode
		response["error_message"] = pr.ErrorMessage
		response["failed_stage"] = pr.FailedStage
	}

	// Enrich with worker/artifact/delivery when a velox_job_id is set.
	if pr.VeloxJobID == "" {
		return response
	}
	var job map[string]any
	var jobErr error
	var artifacts []repository.Artifact
	if clientID != "" {
		job, jobErr = h.store.GetJobForClient(ctx, pr.VeloxJobID, clientID)
		artifacts, _ = h.store.GetArtifactsByJobForClient(ctx, pr.VeloxJobID, clientID, 1)
	} else {
		job, jobErr = h.store.GetJob(ctx, pr.VeloxJobID)
		artifacts, _ = h.store.GetArtifactsByJob(pr.VeloxJobID, 1)
	}
	if jobErr == nil {
		response["worker"] = gin.H{"job_id": pr.VeloxJobID, "status": job["status"]}
		if len(artifacts) > 0 {
			a := artifacts[0]
			response["artifact"] = gin.H{"artifact_id": a.ID, "status": a.Status, "sha256": a.SHA256, "storage_url": a.StorageURL}
			var deliveries []deliverystore.JobDelivery
			if clientID != "" {
				deliveries, _ = h.store.ListJobDeliveriesByJobForClient(ctx, pr.VeloxJobID, clientID)
			} else {
				deliveries, _ = h.store.Delivery().ListJobDeliveriesByJob(pr.VeloxJobID)
			}
			if len(deliveries) > 0 {
				d := deliveries[0]
				response["delivery"] = gin.H{"delivery_id": d.DeliveryID, "provider": d.DestinationID, "status": d.Status, "remote_id": d.RemoteID, "remote_url": d.RemoteURL}
			}
		}
	}
	return response
}

func forwardingStatus(f *forwardingcontract.CreatorForwarding) string {
	switch f.Status {
	case string(forwardingcontract.CFStatusForwarded):
		return "WORKER_QUEUED"
	case string(forwardingcontract.CFStatusFailed), string(forwardingcontract.CFStatusBlocked):
		return "FAILED"
	case string(forwardingcontract.CFStatusCancelled):
		return "CANCELLED"
	default:
		return "REMOTE_QUEUED"
	}
}
