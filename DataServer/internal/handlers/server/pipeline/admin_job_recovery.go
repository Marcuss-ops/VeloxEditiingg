package pipeline

import (
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"velox-server/internal/store"
)

type adminJobRecoveryRequest struct {
	RequestID        string `json:"request_id"`
	ExpectedRevision *int   `json:"expected_revision"`
	Reason           string `json:"reason"`
}

// AdminJobRecovery retries only the persisted final assembly task after the
// store validates job/task state, dependencies, assets, and the compiled plan.
// POST /api/v1/admin/jobs/:job_id/reconcile
func (h *Handlers) AdminJobRecovery() gin.HandlerFunc {
	return func(c *gin.Context) {
		jobID := strings.TrimSpace(c.Param("job_id"))
		if jobID == "" {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "job_id_required"})
			return
		}
		if h == nil || h.store == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "job_recovery_unavailable"})
			return
		}
		var body adminJobRecoveryRequest
		if err := c.ShouldBindJSON(&body); err != nil || strings.TrimSpace(body.RequestID) == "" || strings.TrimSpace(body.Reason) == "" || body.ExpectedRevision == nil || *body.ExpectedRevision < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "request_id_reason_and_expected_revision_required"})
			return
		}
		result, err := h.store.ReconcileFailedAssemblyJob(c.Request.Context(), store.AdminAssemblyRecoveryRequest{
			JobID: jobID, RequestID: body.RequestID, ExpectedRevision: *body.ExpectedRevision,
			ActorID: "admin", Reason: body.Reason,
		})
		if err != nil {
			switch {
			case errors.Is(err, store.ErrAdminAssemblyRecoveryNotEligible):
				c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_not_eligible_for_assembly_recovery", "job_id": jobID})
			case errors.Is(err, store.ErrAdminAssemblyRecoveryConflict):
				c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "request_id_already_used"})
			default:
				c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "job_recovery_failed"})
			}
			return
		}
		status := http.StatusAccepted
		if result.Replayed {
			status = http.StatusOK
		}
		c.JSON(status, gin.H{"ok": true, "recovery": result})
	}
}
