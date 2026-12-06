package pipeline

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/apiwire"
	"velox-server/internal/forwardingstore"
)

// GetSubmittedJobDeliveries returns the per-destination delivery lifecycle
// for a job submitted by the authenticated M2M client. The ownership lookup
// intentionally precedes the delivery query so unknown and cross-client job
// IDs produce the same 404 response, including before any delivery rows exist.
func (h *Handlers) GetSubmittedJobDeliveries() gin.HandlerFunc {
	return func(c *gin.Context) {
		jobID := strings.TrimSpace(c.Param("id"))
		if jobID == "" {
			c.JSON(http.StatusBadRequest, gin.H{
				"ok":      false,
				"error":   "job_id_required",
				"message": "URL path /api/v1/jobs/:id/deliveries requires non-empty :id",
			})
			return
		}
		clientID := strings.TrimSpace(ClientIDFromContext(c))
		if clientID == "" {
			c.JSON(http.StatusNotFound, gin.H{
				"ok":      false,
				"error":   "job_not_found",
				"message": "job_id does not match any known creator forwarding",
			})
			return
		}
		if h == nil || h.store == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{
				"ok":      false,
				"error":   "service_unavailable",
				"message": "job delivery status is not configured",
			})
			return
		}

		ctx, cancel := context.WithTimeout(c.Request.Context(), 500*time.Millisecond)
		defer cancel()
		_, err := h.store.Forwarding().GetCreatorForwardingByTargetJobID(ctx, jobID, clientID)
		if errors.Is(err, forwardingstore.ErrCreatorForwardingNoRow) {
			c.JSON(http.StatusNotFound, gin.H{
				"ok":      false,
				"error":   "job_not_found",
				"message": "job_id does not match any known creator forwarding",
			})
			return
		}
		if err != nil {
			logM2MPollEnrichmentFailure("delivery_ownership", jobID, err)
			c.JSON(http.StatusInternalServerError, gin.H{
				"ok":      false,
				"error":   "store_failure",
				"message": "unable to verify job ownership",
			})
			return
		}

		rows, err := h.store.ListJobDeliveriesByJobForClient(ctx, jobID, clientID)
		if err != nil {
			logM2MPollEnrichmentFailure("deliveries", jobID, err)
			c.JSON(http.StatusInternalServerError, gin.H{
				"ok":      false,
				"error":   "store_failure",
				"message": "unable to load job deliveries",
			})
			return
		}

		deliveries := make([]apiwire.JobDeliveryStatus, 0, len(rows))
		for _, row := range rows {
			deliveries = append(deliveries, apiwire.JobDeliveryStatus{
				DeliveryID:       row.DeliveryID,
				ArtifactID:       row.ArtifactID,
				PublicationID:    row.PublicationID,
				DestinationID:    row.DestinationID,
				Status:           string(row.Status),
				Attempt:          row.AttemptCount,
				MaxAttempts:      row.MaxAttempts,
				NextRetryAt:      row.NextAttemptAt,
				LastErrorCode:    row.LastError,
				LastErrorMessage: row.LastErrorMessage,
				PlatformMediaID:  row.RemoteID,
				PlatformURL:      row.RemoteURL,
				CompletedAt:      row.CompletedAt,
			})
		}

		c.JSON(http.StatusOK, apiwire.JobDeliveriesResponse{
			OK:         true,
			JobID:      jobID,
			Deliveries: deliveries,
		})
	}
}
