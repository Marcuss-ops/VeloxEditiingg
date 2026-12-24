package pipeline

import (
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/routesurface"
	"velox-server/internal/workers"
	"velox-shared/contract"
	"velox-shared/controltransport"
)

const capabilityDiscoverySchemaVersion = 2
const CertifiedPlanReceiptCapability = "video.plan.receipt.v1"

type capabilityWorkerInfo struct {
	WorkerID                 string    `json:"worker_id"`
	WorkerName               string    `json:"worker_name,omitempty"`
	SoftwareVersion          string    `json:"software_version,omitempty"`
	ProtocolVersion          string    `json:"protocol_version,omitempty"`
	LastHeartbeat            time.Time `json:"last_heartbeat"`
	HeartbeatExpiry          time.Time `json:"heartbeat_expires_at"`
	CertificateSchemaVersion int       `json:"certificate_schema_version,omitempty"`
	Formats                  []string  `json:"formats,omitempty"`
}

type capabilityStatus struct {
	Name    string                 `json:"name"`
	Status  string                 `json:"status"`
	Workers []capabilityWorkerInfo `json:"workers"`
}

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
		certificationWorkers := make([]capabilityWorkerInfo, 0)
		assemblyWorkers := make([]capabilityWorkerInfo, 0)
		for _, worker := range h.workerRegistry.ListLiveCapabilitySnapshot(time.Now().UTC()) {
			if hasVideoSourceCertification(worker) {
				certificationAvailable = true
				certificationWorkers = append(certificationWorkers, capabilityWorker(worker, true))
			}
			if overlayProjectionWired && hasFinalJobOverlayProjectionWorker(worker) {
				overlayProjectionAvailable = true
			}
			if hasFinalJobOverlayProjectionWorker(worker) {
				assemblyWorkers = append(assemblyWorkers, capabilityWorker(worker, false))
			}
		}
		capabilities := []string{}
		if certificationAvailable {
			capabilities = append(capabilities, controltransport.CapabilityVideoSourceCertificationV1)
		}
		if overlayProjectionAvailable {
			capabilities = append(capabilities, FinalJobOverlayProjectionCapability)
		}
		receiptStatus := "unavailable"
		if h.planReceiptSigner != nil {
			receiptStatus = "ready"
			capabilities = append(capabilities, CertifiedPlanReceiptCapability)
		}
		var surface routesurface.Surface
		if h.routeSurface != nil {
			surface = h.routeSurface()
			capabilities = append(capabilities, surface.Capabilities...)
		}
		c.JSON(http.StatusOK, gin.H{
			"protocol_version": capabilityDiscoverySchemaVersion,
			"routes_hash":      surface.Hash,
			"capabilities":     capabilities,
			"capability_inventory": []capabilityStatus{
				{Name: controltransport.CapabilityVideoSourceCertificationV1, Status: readyOrUnavailable(len(certificationWorkers)), Workers: certificationWorkers},
				{Name: contract.VideoAssemblyCopyExecutorID, Status: readyOrUnavailable(len(assemblyWorkers)), Workers: assemblyWorkers},
				{Name: CertifiedPlanReceiptCapability, Status: receiptStatus, Workers: []capabilityWorkerInfo{}},
			},
		})
	}
}

func readyOrUnavailable(count int) string {
	if count > 0 {
		return "ready"
	}
	return "unavailable"
}

func capabilityWorker(worker workers.Worker, certification bool) capabilityWorkerInfo {
	lastHeartbeat, _ := time.Parse(time.RFC3339Nano, strings.TrimSpace(worker.LastHB))
	info := capabilityWorkerInfo{
		WorkerID: string(worker.WorkerID), WorkerName: worker.WorkerName,
		SoftwareVersion: worker.CodeVersion, ProtocolVersion: worker.ProtocolVersion,
		LastHeartbeat: lastHeartbeat.UTC(), HeartbeatExpiry: lastHeartbeat.Add(workers.ConnectionStaleThreshold).UTC(),
		Formats: []string{"mp4", "h264"},
	}
	if certification {
		info.CertificateSchemaVersion = 1
	}
	return info
}

func (h *Handlers) finalJobOverlayProjectionWired() bool {
	return h != nil && h.store != nil && h.enqueuer != nil && h.jobs.TaskReader != nil
}

func hasFinalJobOverlayProjectionWorker(worker workers.Worker) bool {
	return hasVideoAssemblyCopyWorker(worker)
}

func hasVideoAssemblyCopyWorker(worker workers.Worker) bool {
	return worker.SessionActive &&
		strings.EqualFold(worker.ConnectionStatus, workers.StatusConnected) &&
		worker.ExecutorRegistrySnapshot().Has(contract.VideoAssemblyCopyExecutorID, 1)
}

func hasVideoSourceCertification(worker workers.Worker) bool {
	return worker.SessionActive &&
		strings.EqualFold(worker.ConnectionStatus, workers.StatusConnected) &&
		worker.ExecutorRegistrySnapshot().Has(contract.VideoSourceCertificationExecutorID, contract.VideoSourceCertificationVersion)
}
