package pipeline

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/store"
	"velox-server/internal/taskgraph"
	"velox-shared/contract"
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
		job, readErr := h.store.GetJob(c.Request.Context(), jobID)
		if readErr != nil || job == nil {
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_not_eligible_for_assembly_recovery", "job_id": jobID})
			return
		}
		request, ok := job["request_json"].(map[string]any)
		planJSON, hasPlan := request["compiled_render_plan_json"].(string)
		if !ok || !hasPlan || strings.TrimSpace(planJSON) == "" {
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_not_eligible_for_assembly_recovery", "job_id": jobID})
			return
		}
		var runtimeAssets []map[string]interface{}
		if h.jobs.TaskReader != nil {
			if task, taskErr := h.jobs.TaskReader.GetByJobID(c.Request.Context(), jobID); taskErr == nil && task != nil {
				if specs, ok := h.jobs.TaskReader.(taskgraph.TaskSpecStore); ok {
					if payload, payloadErr := specs.GetTaskSpecPayload(c.Request.Context(), task.ID); payloadErr == nil {
						var bindingErr error
						runtimeAssets, bindingErr = runtimeBindingsFromPayload(payload)
						if bindingErr != nil {
							c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_recovery_assets_not_verified", "job_id": jobID})
							return
						}
						if finalizeRequest, ok := payload[runtimeFinalizeRequestKey].(map[string]interface{}); ok {
							requestAssets, requestErr := runtimeBindingsFromPayload(finalizeRequest)
							if requestErr != nil {
								c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_recovery_assets_not_verified", "job_id": jobID})
								return
							}
							runtimeAssets = append(runtimeAssets, requestAssets...)
						}
					}
				}
			}
		}
		if errs := ValidateRuntimeAssetSourceURLs(runtimeAssets, h.cfg); len(errs) > 0 {
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_recovery_assets_not_verified", "job_id": jobID})
			return
		}
		var plan contract.CompiledRenderPlanV2
		if err := json.Unmarshal([]byte(planJSON), &plan); err != nil {
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_recovery_assets_not_verified", "job_id": jobID})
			return
		}
		if reference, bound := runtimeFinalAudioSourceReference(plan.FinalAudio, runtimeAssets); bound {
			if h.assetService == nil {
				c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_recovery_assets_not_verified", "job_id": jobID})
				return
			}
			if _, err := h.assetService.RegisterRuntimeFinalAudioForJob(c.Request.Context(), jobID, reference, plan.FinalAudio); err != nil {
				c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_recovery_assets_not_verified", "job_id": jobID})
				return
			}
		}
		if err := validateFinalizedPlanAdmission(c.Request.Context(), h.assetAdmissionChecker, h.assetService, planJSON, runtimeAssets); err != nil {
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_recovery_assets_not_verified", "job_id": jobID})
			return
		}
		if h.assetService == nil {
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_recovery_assets_not_verified", "job_id": jobID})
			return
		}
		finalizedPlanJSON, err := h.assetService.EnrichPlanWithSourceCertificates(c.Request.Context(), planJSON, runtimeAssets)
		if err != nil {
			log.Printf("[ADMIN_JOB_RECOVERY] job_id=%s source certificate enrichment failed: %q", jobID, err.Error())
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_recovery_assets_not_verified", "job_id": jobID})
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
			PreparePlan: func(plan *contract.CompiledRenderPlanV2) error {
				return json.Unmarshal([]byte(finalizedPlanJSON), plan)
			},
			IssuePlanReceipt: func(plan *contract.CompiledRenderPlanV2) (*contract.CertifiedPlanReceiptV1, error) {
				now := time.Now().UTC()
				receipt, receiptErr := h.issuePlanReceipt(plan, now.Add(5*time.Minute))
				if receiptErr != nil {
					return nil, receiptErr
				}
				if receiptErr = h.verifyPlanReceipt(receipt, plan, now); receiptErr != nil {
					return nil, receiptErr
				}
				return receipt, nil
			},
		})
		if err != nil {
			log.Printf("[ADMIN_JOB_RECOVERY] job_id=%s request_id=%s failed: %q", jobID, strings.TrimSpace(body.RequestID), err.Error())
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
