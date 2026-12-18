package pipeline

import (
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/workers"
	"velox-shared/contract"
	"velox-shared/controltransport"
)

// FinalJobOverlayProjectionCapability is the M2M contract consumed by the
// Producer before it sends a base-only PREPARE and appends overlays at FINALIZE.
const FinalJobOverlayProjectionCapability = "overlay_projection_finalize"

// Capabilities exposes the worker-backed runtime features needed by M2M
// submitters. It uses the same live registry snapshot as task placement and
// is protected by the jobs.submit M2M middleware in RegisterRoutes.
func (h *Handlers) Capabilities() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || h.workerRegistry == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "worker_capabilities_unavailable"})
			return
		}
		certificationAvailable := false
		overlayProjectionAvailable := false
		overlayProjectionWired := h.finalJobOverlayProjectionWired()
		for _, worker := range h.workerRegistry.ListLiveCapabilitySnapshot(time.Now().UTC()) {
			if hasVideoSourceCertification(worker) {
				certificationAvailable = true
			}
			if overlayProjectionWired && hasFinalJobOverlayProjectionWorker(worker) {
				overlayProjectionAvailable = true
			}
		}
		capabilities := []string{}
		if certificationAvailable {
			capabilities = append(capabilities, controltransport.CapabilityVideoSourceCertificationV1)
		}
		if overlayProjectionAvailable {
			capabilities = append(capabilities, FinalJobOverlayProjectionCapability)
		}
		c.JSON(http.StatusOK, gin.H{"capabilities": capabilities})
	}
}

func (h *Handlers) finalJobOverlayProjectionWired() bool {
	return h != nil && h.store != nil && h.enqueuer != nil && h.jobs.TaskReader != nil
}

func hasFinalJobOverlayProjectionWorker(worker workers.Worker) bool {
	return worker.SessionActive &&
		strings.EqualFold(worker.ConnectionStatus, workers.StatusConnected) &&
		worker.ExecutorRegistrySnapshot().Has(contract.VideoAssemblyCopyExecutorID, 1)
}

func hasVideoSourceCertification(worker workers.Worker) bool {
	return worker.SessionActive &&
		strings.EqualFold(worker.ConnectionStatus, workers.StatusConnected) &&
		worker.ExecutorRegistrySnapshot().Has(contract.VideoSourceCertificationExecutorID, contract.VideoSourceCertificationVersion)
}
