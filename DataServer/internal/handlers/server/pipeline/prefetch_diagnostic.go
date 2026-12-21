package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/jobs"
	"velox-server/internal/store"
)

// PrefetchDiagnostic answers the MST-12 question the terminal API could not:
// which asset, and which prefetch phase, is keeping the job from dispatching.
// It reads the three surfaces the dispatcher itself uses — the job row, the
// prefetch.* journal, and worker_asset_downloads — and never mutates state.
//
// GET /api/v1/jobs/:id/prefetch
func (h *Handlers) PrefetchDiagnostic() gin.HandlerFunc {
	return func(c *gin.Context) {
		jobID := strings.TrimSpace(c.Param("job_id"))
		if jobID == "" {
			jobID = strings.TrimSpace(c.Param("id"))
		}
		if jobID == "" {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "job_id_required"})
			return
		}
		if h == nil || h.store == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "prefetch_diagnostic_unavailable"})
			return
		}
		job, err := h.loadPrefetchJob(c.Request.Context(), jobID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "prefetch_diagnostic_store_failure"})
			return
		}
		if job == nil {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "job_not_found", "job_id": jobID})
			return
		}

		events, err := h.store.ListJobEvents(jobID, 500)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "prefetch_diagnostic_store_failure"})
			return
		}
		chronological := make([]store.JobEvent, len(events))
		for i := range events {
			chronological[len(events)-1-i] = events[i]
		}
		dispatchStatus, futurePlan := prefetchStateFromEvents(chronological)
		issue := prefetchIssueFromEvents(events)

		downloads, err := h.loadPrefetchDownloads(c.Request.Context(), jobID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "prefetch_diagnostic_store_failure"})
			return
		}
		eventFailures := prefetchAssetFailures(events)
		items := buildPrefetchAssets(job.assets, downloads, events)
		ready, queued, downloading, failed, notScheduled := prefetchCounts(items)
		progressRows, err := h.store.ListAssetDownloadProgressForJob(c.Request.Context(), jobID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "prefetch_diagnostic_store_failure"})
			return
		}
		progressReady, progressFailed, progressHashVerified := 0, 0, 0
		for _, row := range progressRows {
			switch strings.ToUpper(strings.TrimSpace(row.State)) {
			case "READY", "CACHE_HIT":
				progressReady++
			case "FAILED":
				progressFailed++
			}
			if row.HashVerified {
				progressHashVerified++
			}
		}
		assetEvidence, err := h.store.PrefetchAssetEvidence(c.Request.Context(), jobID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "prefetch_diagnostic_store_failure"})
			return
		}

		planAssets, planFailed, planFailures := buildPrefetchPlanFailures(job.assets, downloads, eventFailures)
		blocking := buildPrefetchBlocking(items)
		diagnosis := prefetchDiagnosis(job, planFailed, planFailures, failed, items, downloading, dispatchStatus)

		c.JSON(http.StatusOK, gin.H{
			"ok":                     true,
			"job_id":                 jobID,
			"status":                 job.status,
			"dispatch_status":        dispatchStatus,
			"future_asset_plan":      futurePlan,
			"runtime_assets_pending": job.runtimeAssetsPending,
			"created_at":             job.createdAt,
			"started_at":             job.startedAt,
			"assigned_at":            job.assignedAt,
			"worker_name":            job.workerName,
			"queue_seconds":          job.queueSeconds(),
			"diagnosis":              diagnosis,
			"issue":                  issue,
			"assets": gin.H{
				"total":         len(items),
				"ready":         ready,
				"queued":        queued,
				"downloading":   downloading,
				"failed":        failed,
				"not_scheduled": notScheduled,
			},
			"plan_assets":    planAssets,
			"plan_failed":    planFailed,
			"plan_failures":  planFailures,
			"asset_evidence": assetEvidence,
			"manifests": gin.H{
				"job_input": gin.H{
					"source":      "jobs.request_json.runtime_assets",
					"asset_count": len(job.assets),
				},
				"task_spec": job.task,
				"plan_download_records": gin.H{
					"source":      "job_asset_refs + worker_asset_downloads outside the job input aliases",
					"asset_count": planAssets,
					"failed":      planFailed,
				},
				"worker_download_progress": gin.H{
					"source":             "job_asset_refs joined to worker_asset_downloads",
					"record_count":       len(progressRows),
					"ready_or_cache_hit": progressReady,
					"failed":             progressFailed,
					"hash_verified":      progressHashVerified,
				},
			},
			"blocking": blocking,
			"items":    items,
		})
	}
}

func buildPrefetchPlanFailures(assets []prefetchPayloadAsset, downloads map[string]prefetchDownload, eventFailures map[string]prefetchAssetFailure) (int, int, []prefetchPlanFailure) {
	// The FutureAssetPlan can address artifacts produced by the job itself.
	// These are not in the declared input list, so surface their failures here.
	declared := make(map[string]struct{}, len(assets)*2)
	for _, asset := range assets {
		for _, key := range []string{asset.AssetID, asset.AssetKey} {
			if key = strings.TrimSpace(key); key != "" {
				declared[key] = struct{}{}
			}
		}
	}
	planFailures := make([]prefetchPlanFailure, 0, 10)
	planAssets, planFailed := 0, 0
	planDownloadIDs := make(map[string]struct{}, len(downloads))
	planFailedIDs := make(map[string]struct{}, len(downloads))
	for id, download := range downloads {
		if _, ok := declared[id]; ok {
			continue
		}
		planAssets++
		planDownloadIDs[id] = struct{}{}
		if download.state != "FAILED" {
			continue
		}
		planFailed++
		planFailedIDs[id] = struct{}{}
		if len(planFailures) == cap(planFailures) {
			continue
		}
		planFailures = append(planFailures, prefetchPlanFailure{
			AssetID: id, State: download.state,
			Error:     firstNonEmpty(download.errorDetail, download.errorCode),
			ErrorCode: download.errorCode, ErrorDetail: download.errorDetail,
			WorkerID: download.workerID, UpdatedAt: download.updatedAt,
			HTTPStatus: download.httpStatus, ContentRange: download.contentRange,
		})
	}
	for id, failure := range eventFailures {
		if _, ok := declared[id]; ok {
			continue
		}
		if _, ok := planFailedIDs[id]; ok {
			continue
		}
		if _, ok := planDownloadIDs[id]; !ok {
			planAssets++
		}
		planFailed++
		if len(planFailures) < cap(planFailures) {
			planFailures = append(planFailures, prefetchPlanFailure{
				AssetID: id, SHA256: failure.sha256, SourceURI: failure.sourceURI, State: "FAILED",
				Error:     firstNonEmpty(failure.error, failure.errorDetail, failure.errorCode),
				ErrorCode: failure.errorCode, ErrorDetail: failure.errorDetail,
				UpdatedAt: failure.updatedAt, HTTPStatus: failure.httpStatus,
			})
		}
	}
	sort.SliceStable(planFailures, func(i, j int) bool {
		return planFailures[i].AssetID < planFailures[j].AssetID
	})
	return planAssets, planFailed, planFailures
}

func buildPrefetchBlocking(items []prefetchAssetView) []string {
	blocking := make([]string, 0, 10)
	for _, item := range items {
		if item.State == "READY" || item.State == "CACHE_HIT" {
			continue
		}
		reason := firstNonEmpty(item.ErrorDetail, item.ErrorCode, "no prefetch event and no worker download row")
		blocking = append(blocking, item.AssetID+": "+item.State+" ("+reason+")")
		if len(blocking) == cap(blocking) {
			break
		}
	}
	return blocking
}

func prefetchDiagnosis(job *prefetchJob, planFailed int, planFailures []prefetchPlanFailure, failed int, items []prefetchAssetView, downloading int, dispatchStatus string) string {
	diagnosis := "prefetch non schedulato: nessun worker ha rivendicato gli asset"
	switch {
	case terminalJobStatus(job.status):
		diagnosis = "job terminale: " + job.status
	case planFailed > 0:
		diagnosis = fmt.Sprintf("prefetch fallito su %d asset del piano non materializzati", planFailed)
		if reason := firstNonEmpty(planFailures[0].ErrorDetail, planFailures[0].ErrorCode); reason != "" {
			diagnosis += ": " + reason
		}
	case failed > 0:
		diagnosis = fmt.Sprintf("prefetch fallito su %d/%d asset", failed, len(items))
		for _, item := range items {
			if item.State == "FAILED" {
				if reason := firstNonEmpty(item.ErrorDetail, item.ErrorCode); reason != "" {
					diagnosis += ": " + reason
				}
				break
			}
		}
	case job.workerName != "" && downloading > 0:
		diagnosis = "prefetch in corso sul worker assegnato"
	case job.workerName != "":
		diagnosis = "worker assegnato: prefetch in coda o in attesa di asset"
	case dispatchStatus != "":
		diagnosis = "nessun worker assegnato; stato journal: " + dispatchStatus
	}
	return diagnosis
}

type prefetchJob struct {
	status               string
	createdAt            string
	startedAt            string
	assignedAt           string
	workerName           string
	runtimeAssetsPending bool
	assets               []prefetchPayloadAsset
	task                 *store.PrefetchDiagnosticTask
}

type prefetchPayloadAsset = store.PrefetchDiagnosticAsset

type prefetchDownload struct {
	state           string
	attempt         int
	bytesDownloaded int64
	bytesTotal      int64
	errorCode       string
	errorDetail     string
	workerID        string
	updatedAt       string
	httpStatus      int
	contentRange    string
}

// prefetchPlanFailure is a resolved download for an artifact the plan asked for
// but the payload never declared (typically an output of a previous stage).
type prefetchPlanFailure struct {
	Error        string `json:"error,omitempty"`
	AssetID      string `json:"asset_id"`
	SHA256       string `json:"sha256"`
	SourceURI    string `json:"source_uri"`
	State        string `json:"prefetch_state"`
	ErrorCode    string `json:"error_code,omitempty"`
	ErrorDetail  string `json:"error_detail,omitempty"`
	WorkerID     string `json:"worker_id,omitempty"`
	UpdatedAt    string `json:"updated_at,omitempty"`
	HTTPStatus   int    `json:"http_status"`
	ContentRange string `json:"content_range,omitempty"`
}

type prefetchAssetView struct {
	AssetID         string `json:"asset_id"`
	SHA256          string `json:"sha256"`
	SourceURI       string `json:"source_uri"`
	Kind            string `json:"kind,omitempty"`
	Role            string `json:"role,omitempty"`
	SizeBytes       int64  `json:"size_bytes,omitempty"`
	DurationMS      int64  `json:"duration_ms,omitempty"`
	State           string `json:"prefetch_state"`
	Attempt         int    `json:"attempt,omitempty"`
	BytesDownloaded int64  `json:"bytes_downloaded,omitempty"`
	BytesTotal      int64  `json:"bytes_total,omitempty"`
	ErrorCode       string `json:"error_code,omitempty"`
	ErrorDetail     string `json:"error_detail,omitempty"`
	Error           string `json:"error,omitempty"`
	WorkerID        string `json:"worker_id,omitempty"`
	UpdatedAt       string `json:"updated_at,omitempty"`
	HTTPStatus      int    `json:"http_status"`
	ContentRange    string `json:"content_range,omitempty"`
}

func (h *Handlers) loadPrefetchJob(ctx context.Context, jobID string) (*prefetchJob, error) {
	projection, err := h.store.GetPrefetchDiagnosticJob(ctx, jobID)
	if err != nil {
		return nil, err
	}
	if projection == nil {
		return nil, nil
	}
	return &prefetchJob{
		status: projection.Status, createdAt: projection.CreatedAt,
		startedAt: projection.StartedAt, assignedAt: projection.AssignedAt,
		workerName: projection.WorkerName, runtimeAssetsPending: projection.RuntimeAssetsPending,
		assets: projection.Assets, task: projection.Task,
	}, nil
}

func (h *Handlers) loadPrefetchDownloads(ctx context.Context, jobID string) (map[string]prefetchDownload, error) {
	out := map[string]prefetchDownload{}
	// The prefetch manifest addresses assets by content hash while the payload
	// declares provider ids; asset_identity_catalog is the only join between
	// the two. Indexing every alias keeps a failed download attributed to the
	// asset the operator actually submitted.
	records, err := h.store.ListPrefetchDownloadRecords(ctx, jobID)
	if err != nil {
		return nil, err
	}
	for _, record := range records {
		download := prefetchDownload{
			state:           strings.ToUpper(strings.TrimSpace(record.State)),
			attempt:         record.Attempt,
			bytesDownloaded: record.BytesDownloaded,
			bytesTotal:      record.BytesTotal,
			errorCode:       record.ErrorCode,
			errorDetail:     record.ErrorDetail,
			workerID:        record.WorkerID,
			updatedAt:       record.UpdatedAt,
			httpStatus:      record.HTTPStatus,
			contentRange:    record.ContentRange,
		}
		for _, key := range []string{
			record.AssetID,
			record.SourceAssetID,
			strings.TrimPrefix(record.AssetID, "sha256:"),
		} {
			key = strings.TrimSpace(key)
			if key == "" {
				continue
			}
			if _, seen := out[key]; seen {
				continue // newest first
			}
			out[key] = download
		}
	}
	return out, nil
}

// buildPrefetchAssets merges the declared payload, the durable download rows and
// the prefetch journal. An asset with no evidence anywhere is NOT_SCHEDULED:
// that is the state the old terminal API could not distinguish from progress.
func buildPrefetchAssets(assets []prefetchPayloadAsset, downloads map[string]prefetchDownload, events []store.JobEvent) []prefetchAssetView {
	eventState := prefetchAssetStates(events)
	eventFailures := prefetchAssetFailures(events)
	items := make([]prefetchAssetView, 0, len(assets))
	for _, asset := range assets {
		id := firstNonEmpty(asset.AssetID, asset.AssetKey)
		item := prefetchAssetView{
			AssetID:    id,
			SHA256:     asset.SHA256,
			SourceURI:  asset.SourceURI,
			Kind:       asset.Kind,
			Role:       asset.Role,
			SizeBytes:  asset.SizeBytes,
			DurationMS: asset.DurationMS,
			State:      "NOT_SCHEDULED",
		}
		if download, ok := downloads[id]; ok {
			item.State = download.state
			item.Attempt = download.attempt
			item.BytesDownloaded = download.bytesDownloaded
			item.BytesTotal = download.bytesTotal
			item.ErrorCode = download.errorCode
			item.ErrorDetail = download.errorDetail
			item.Error = firstNonEmpty(download.errorDetail, download.errorCode)
			item.WorkerID = download.workerID
			item.UpdatedAt = download.updatedAt
			item.HTTPStatus = download.httpStatus
			item.ContentRange = download.contentRange
		}
		if state, ok := eventState[id]; ok && item.State == "NOT_SCHEDULED" {
			item.State = state
		}
		if failure, ok := eventFailures[id]; ok {
			item.State = "FAILED"
			item.ErrorCode = firstNonEmpty(failure.errorCode, item.ErrorCode)
			item.ErrorDetail = firstNonEmpty(failure.errorDetail, item.ErrorDetail)
			item.Error = firstNonEmpty(failure.error, item.Error, item.ErrorDetail, item.ErrorCode)
			if failure.httpStatus > 0 {
				item.HTTPStatus = failure.httpStatus
			}
			if failure.updatedAt != "" {
				item.UpdatedAt = failure.updatedAt
			}
		}
		if item.State == "" {
			item.State = "UNKNOWN"
		}
		items = append(items, item)
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].State == items[j].State {
			return items[i].AssetID < items[j].AssetID
		}
		return items[i].State < items[j].State
	})
	return items
}

func prefetchAssetStates(events []store.JobEvent) map[string]string {
	out := map[string]string{}
	// events is newest first: walk backwards so the newest prefetch event wins.
	for i := len(events) - 1; i >= 0; i-- {
		event := events[i]
		if !strings.HasPrefix(event.Event, "prefetch.") {
			continue
		}
		raw, ok := prefetchEventPayload(event.RawJSON)
		if !ok {
			continue
		}
		key := firstNonEmpty(prefetchStringField(raw, "asset_id"), prefetchStringField(raw, "asset_key"))
		if key == "" {
			continue
		}
		switch event.Event {
		case "prefetch.asset_ready":
			// Older workers mislabeled a failed resolution as asset_ready and
			// carried the failure only in error_reason. Keep those events
			// truthful while workers roll forward to the asset_failed event.
			if strings.TrimSpace(prefetchStringField(raw, "error_reason")) != "" {
				out[key] = "FAILED"
			} else {
				out[key] = "READY"
			}
		case "prefetch.asset_failed", "prefetch.prefetch_failed", "prefetch.prefetch_error":
			out[key] = "FAILED"
		case "prefetch.prefetch_preparation_waiting":
			out[key] = "WAITING"
		}
	}
	return out
}

type prefetchAssetFailure struct {
	error       string
	errorCode   string
	errorDetail string
	updatedAt   string
	httpStatus  int
	sha256      string
	sourceURI   string
}

func prefetchAssetFailures(events []store.JobEvent) map[string]prefetchAssetFailure {
	out := map[string]prefetchAssetFailure{}
	// Events are newest first; oldest-to-newest makes the latest terminal
	// watchdog/failure evidence win for each asset alias.
	for i := len(events) - 1; i >= 0; i-- {
		event := events[i]
		if event.Event != "prefetch.asset_failed" {
			continue
		}
		raw, ok := prefetchEventPayload(event.RawJSON)
		if !ok {
			continue
		}
		failure := prefetchAssetFailure{
			error: prefetchStringField(raw, "error"), errorCode: prefetchStringField(raw, "error_code"),
			errorDetail: prefetchStringField(raw, "error_detail"), updatedAt: prefetchStringField(raw, "timestamp"),
			sha256: prefetchStringField(raw, "sha256"), sourceURI: prefetchStringField(raw, "source_uri"),
		}
		if status, ok := raw["http_status"].(float64); ok {
			failure.httpStatus = int(status)
		}
		for _, key := range []string{prefetchStringField(raw, "asset_id"), prefetchStringField(raw, "asset_key")} {
			if key = strings.TrimSpace(key); key != "" {
				out[key] = failure
			}
		}
	}
	return out
}

func prefetchEventPayload(rawJSON string) (map[string]any, bool) {
	var raw map[string]any
	if json.Unmarshal([]byte(rawJSON), &raw) != nil {
		return nil, false
	}
	if payload, ok := raw["payload"].(map[string]any); ok {
		return payload, true
	}
	return raw, true
}

func prefetchCounts(items []prefetchAssetView) (ready, queued, downloading, failed, notScheduled int) {
	for _, item := range items {
		switch item.State {
		case "READY", "CACHE_HIT":
			ready++
		case "QUEUED", "CACHE_CHECK", "RETRY_WAIT", "WAITING":
			queued++
		case "DOWNLOADING":
			downloading++
		case "FAILED", "CANCELLED":
			failed++
		default:
			notScheduled++
		}
	}
	return
}

func (j *prefetchJob) queueSeconds() int64 {
	created, err := time.Parse(time.RFC3339, j.createdAt)
	if err != nil {
		return 0
	}
	end := time.Now()
	if j.startedAt != "" {
		if started, err := time.Parse(time.RFC3339, j.startedAt); err == nil {
			end = started
		}
	}
	return int64(end.Sub(created).Seconds())
}

func terminalJobStatus(status string) bool {
	status = strings.ToUpper(strings.TrimSpace(status))
	if jobs.JobStatus(status).IsTerminal() {
		return true
	}
	// Historical rows and old API projections used these two spellings.
	// Keep their compatibility at this storage boundary; the current domain
	// status owner remains jobs.JobStatus.
	return status == "CANCELED" || status == "REJECTED"
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func prefetchStringField(raw map[string]any, key string) string {
	value, _ := raw[key].(string)
	return value
}
