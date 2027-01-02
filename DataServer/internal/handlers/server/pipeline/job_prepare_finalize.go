package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/creatorflow"
	"velox-server/internal/store"
	"velox-server/internal/taskgraph"
	"velox-shared/contract"
)

// FinalizeJobRequest carries runtime asset bindings for a producer-compiled
// V2 plan. Timeline compilation belongs to the producer.
type FinalizeJobRequest struct {
	IdempotencyKey string                   `json:"idempotency_key"`
	PrepareID      string                   `json:"prepare_id,omitempty"`
	RuntimeAssets  []map[string]interface{} `json:"runtime_assets,omitempty"`
	RuntimePayload map[string]interface{}   `json:"runtime_payload,omitempty"`
}

// PrepareJob handles the first stage of the two-stage intake. It uses the
// canonical submission core, so delivery validation, asset normalization and
// job idempotency remain identical to POST /api/v1/jobs.
func (h *Handlers) PrepareJob() gin.HandlerFunc {
	return func(c *gin.Context) {
		handlerStarted := time.Now()
		decodeStarted := time.Now()
		collector := &intakePhaseCollector{}
		ctx := context.WithValue(c.Request.Context(), intakePhaseCollectorKey{}, collector)
		var req SubmitJobRequest
		if err := decodeStrictJSON(c.Request.Body, &req); err != nil {
			pipelineLog("API_V1_JOBS_PREPARE_STAGE stage=decode duration_ms=%d error=invalid_json", time.Since(decodeStarted).Milliseconds())
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_json", "message": "request body must be valid JSON without unknown fields: " + err.Error()})
			return
		}
		req.IdempotencyKey = strings.TrimSpace(req.IdempotencyKey)
		receipt, receiptErr := newRuntimePrepareReceipt(req, time.Now().UTC())
		if receiptErr != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "prepare_receipt_failed", "message": receiptErr.Error()})
			return
		}
		decodeMS := time.Since(decodeStarted).Milliseconds()
		pipelineLog("API_V1_JOBS_PREPARE_STAGE stage=decode duration_ms=%d idem_hash=%s", decodeMS, logHashShort(req.IdempotencyKey))
		assetsComplete := runtimeAssetsCompleteForPrepare(req)
		assets, bindingErr := appendRuntimeAssetBindings(append([]map[string]interface{}(nil), req.RuntimeAssets...), req.RuntimePayload["runtime_assets"])
		needsWorkerPreparation := bindingErr == nil && requiresAsyncStockPreparation(req.CompiledRenderPlanJSON, assets)
		req.RuntimeAssetsPending = !assetsComplete || needsWorkerPreparation
		submitStarted := time.Now()
		out := h.submitJobCore(ctx, req, intakeIdentity{
			ClientID:     ClientIDFromContext(c),
			IntakeSource: creatorflow.IntakeSourceCanonical,
			Phase:        "PREPARE",
			Quota:        KeyFromContext(c),
		})
		jobID, _ := out.Body["job_id"].(string)
		taskID, _ := out.Body["task_id"].(string)
		errorCode, _ := out.Body["error"].(string)
		pipelineLog("API_V1_JOBS_PREPARE_STAGE stage=submit_core duration_ms=%d total_ms=%d status=%d job_id=%s error=%s idem_hash=%s",
			time.Since(submitStarted).Milliseconds(), time.Since(handlerStarted).Milliseconds(), out.Status,
			jobID, errorCode, logHashShort(req.IdempotencyKey))
		outcome := "ok"
		if out.Status >= http.StatusMultipleChoices {
			outcome = "failed"
		}
		stages := append([]intakePhaseTiming(nil), collector.stages...)
		stages = append(stages, intakePhaseTiming{phase: "decode", durationMS: decodeMS, outcome: "ok"}, intakePhaseTiming{phase: "master_intake", durationMS: time.Since(submitStarted).Milliseconds(), outcome: outcome})
		persistIntakePhaseTimings(ctx, h.store, h.jobPhaseTimingRecorder, jobID, taskID, req.CompiledRenderPlanSHA256, stages)
		if out.Status < http.StatusMultipleChoices {
			jobID, _ := out.Body["job_id"].(string)
			if jobID == "" {
				c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "prepare_receipt_job_missing", "message": "accepted PREPARE did not return a job_id"})
				return
			}
			// Serialize PREPARE receipt registration with FINALIZE so the job's
			// durable preparation identity is visible before a finalizer can
			// attach runtime assets. Duplicate PREPARE requests return the first
			// persisted receipt, including its original expiry.
			h.finalizeMu.Lock()
			storedReceipt, persistErr := h.persistRuntimePrepareReceipt(ctx, jobID, receipt)
			h.finalizeMu.Unlock()
			if persistErr != nil {
				status, code := http.StatusInternalServerError, "prepare_receipt_persist_failed"
				if errors.Is(persistErr, errPrepareReceiptConflict) {
					status, code = http.StatusConflict, "prepare_idempotency_conflict"
				}
				pipelineLog("API_V1_JOBS_PREPARE_RECEIPT outcome=rejected job_id=%s prepare_id=%s envelope_sha256=%s error=%s",
					jobID, receipt.PrepareID, receipt.EnvelopeSHA256, code)
				c.JSON(status, gin.H{"ok": false, "job_id": jobID, "error": code, "message": persistErr.Error()})
				return
			}
			out.Body["prepare_receipt"] = storedReceipt
			pipelineLog("API_V1_JOBS_PREPARE_RECEIPT outcome=recorded job_id=%s prepare_id=%s expires_at=%s envelope_sha256=%s",
				jobID, storedReceipt.PrepareID, storedReceipt.ExpiresAt.Format(time.RFC3339Nano), storedReceipt.EnvelopeSHA256)
			out.Body["phase"] = "PREPARE"
			if req.RuntimeAssetsPending {
				if assetsComplete && needsWorkerPreparation {
					out.Body["dispatch_status"] = "stock_preparation_requires_finalize"
				} else {
					out.Body["dispatch_status"] = "waiting_runtime_assets"
				}
			} else {
				out.Body["dispatch_status"] = "prefetch_queued"
			}
		}
		writeIntakeResponse(c, out)
	}
}

func runtimeAssetsCompleteForPrepare(req SubmitJobRequest) bool {
	complete := len(req.RuntimeAssets) > 0
	if runtimePayloadHasNonEmptyAssets(req.RuntimePayload) {
		complete = true
	}
	if req.RuntimeAssetsComplete != nil {
		complete = *req.RuntimeAssetsComplete
	}
	// For a compiled V2 plan, a non-empty asset list is not proof that the
	// plan is ready to dispatch. Producers commonly know overlays/audio before
	// stock bindings arrive; treating that partial list as complete pins the
	// immutable task executor to copy before FINALIZE can reveal Drive stock.
	// Require every plan asset and final audio binding (or at least one
	// resolved member for a StockPool plan) before allowing single-stage PRE.
	if strings.TrimSpace(req.CompiledRenderPlanJSON) != "" {
		if req.RuntimeAssetsComplete != nil && !*req.RuntimeAssetsComplete {
			return false
		}
		return compiledPlanRuntimeAssetsComplete(req)
	}
	return complete
}

func compiledPlanRuntimeAssetsComplete(req SubmitJobRequest) bool {
	var plan contract.CompiledRenderPlanV2
	if err := json.Unmarshal([]byte(req.CompiledRenderPlanJSON), &plan); err != nil {
		return false
	}
	assets := append([]map[string]interface{}(nil), req.RuntimeAssets...)
	if raw, ok := req.RuntimePayload["runtime_assets"]; ok {
		encoded, marshalErr := json.Marshal(raw)
		if marshalErr != nil {
			return false
		}
		var payloadAssets []map[string]interface{}
		if json.Unmarshal(encoded, &payloadAssets) != nil {
			return false
		}
		assets = append(assets, payloadAssets...)
	}
	bound := make(map[string]struct{}, len(assets)*2)
	stockPoolMembers := 0
	for _, asset := range assets {
		for _, key := range []string{"asset_id", "asset_key", "drive_file_id"} {
			if value, ok := asset[key].(string); ok && strings.TrimSpace(value) != "" {
				bound[strings.TrimSpace(value)] = struct{}{}
			}
		}
		driveFileID, _ := asset["drive_file_id"].(string)
		if member, _ := asset["stock_pool_member"].(bool); member && strings.TrimSpace(driveFileID) != "" {
			stockPoolMembers++
		}
	}
	if plan.StockPool != nil && stockPoolMembers == 0 {
		return false
	}
	for _, asset := range plan.Assets {
		_, assetIDBound := bound[asset.AssetID]
		_, assetKeyBound := bound[asset.AssetKey]
		_, driveIDBound := bound[asset.DriveFileID]
		if !assetIDBound && !assetKeyBound && !driveIDBound {
			return false
		}
	}
	if plan.FinalAudio.AssetID != "" {
		if _, ok := bound[plan.FinalAudio.AssetID]; !ok {
			return false
		}
	}
	return len(assets) > 0
}

func runtimePayloadHasNonEmptyAssets(payload map[string]interface{}) bool {
	value, ok := payload["runtime_assets"]
	if !ok || value == nil {
		return false
	}
	switch assets := value.(type) {
	case []interface{}:
		return len(assets) > 0
	case []map[string]interface{}:
		return len(assets) > 0
	default:
		return false
	}
}

// FinalizeJob applies runtime assets to the already persisted task and then
// re-drives FutureAssetPlan on the reservation owner. It never calls Enqueue.
func (h *Handlers) FinalizeJob() gin.HandlerFunc {
	return func(c *gin.Context) {
		started := time.Now()
		jobID := strings.TrimSpace(c.Param("id"))
		outcome := "rejected"
		var receipt *RuntimePrepareReceipt
		var missingAssets []taskgraph.RuntimeMissingAsset
		var req FinalizeJobRequest
		defer func() {
			missingIDs := runtimeMissingAssetIDs(missingAssets)
			prepareID, expiresAt, envelopeDigest := "", "", ""
			if receipt != nil {
				prepareID = receipt.PrepareID
				expiresAt = receipt.ExpiresAt.Format(time.RFC3339Nano)
				envelopeDigest = receipt.EnvelopeSHA256
			}
			pipelineLog("API_V1_JOBS_FINALIZE_RESULT outcome=%s response_status=%d response_loss_possible=%t job_id=%s prepare_id=%s prepare_expires_at=%s prepare_envelope_sha256=%s idem_hash=%s missing_asset_ids=%s duration_ms=%d",
				outcome, c.Writer.Status(), outcome == "accepted_replay", jobID, prepareID, expiresAt,
				envelopeDigest, logHashShort(req.IdempotencyKey), strings.Join(missingIDs, ","), time.Since(started).Milliseconds())
		}()
		if err := decodeStrictJSON(c.Request.Body, &req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_json", "message": "request body must be valid JSON without unknown fields: " + err.Error()})
			return
		}
		req.IdempotencyKey = strings.TrimSpace(req.IdempotencyKey)
		if vErr, bad := ValidateIdempotencyKey(req.IdempotencyKey); bad {
			status, body := idempotencyKeyErrorEnvelope(vErr)
			c.JSON(status, body)
			return
		}
		if errs := ValidateRuntimeAssetSourceURLs(req.RuntimeAssets, h.cfg); len(errs) > 0 {
			status, body := ssrfValidationErrorEnvelope(errs)
			c.JSON(status, body)
			return
		}
		if jobID == "" {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "job_id_required", "message": "URL path /api/v1/jobs/:id/finalize requires non-empty :id"})
			return
		}

		taskReader := h.jobs.TaskReader
		if taskReader == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "task_store_unavailable", "message": "two-stage task updates are not wired"})
			return
		}
		task, err := taskReader.GetByJobID(c.Request.Context(), jobID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "store_failure", "message": err.Error()})
			return
		}
		if task == nil {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "job_not_found", "message": "job_id does not match any task"})
			return
		}
		if task.JobID != jobID {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "job_not_found", "message": "job_id does not match any task"})
			return
		}
		specStore, ok := taskReader.(taskgraph.TaskSpecStore)
		if !ok {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "task_store_unavailable", "message": "task spec runtime updates are not wired"})
			return
		}
		h.finalizeMu.Lock()
		defer h.finalizeMu.Unlock()
		current, err := specStore.GetTaskSpecPayload(c.Request.Context(), task.ID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "store_failure", "message": err.Error()})
			return
		}
		prepareReceipt, receiptErr := runtimePrepareReceiptFromPayload(current)
		if receiptErr != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "prepare_receipt_invalid", "message": receiptErr.Error()})
			return
		}
		receipt = prepareReceipt
		missingAssets = runtimeMissingAssetsFromPayload(current)
		if req.PrepareID != "" && (prepareReceipt == nil || req.PrepareID != prepareReceipt.PrepareID) {
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "prepare_reference_mismatch", "message": "prepare_id does not match the durable PREPARE receipt"})
			return
		}
		if prepareReceipt != nil {
			req.PrepareID = prepareReceipt.PrepareID
		}
		if task.Status != taskgraph.StatusPending && task.Status != taskgraph.StatusReady {
			previous, _ := current["runtime_finalize_idempotency_key"].(string)
			state, _ := current[runtimeFinalizeStatusKey].(string)
			if previous == req.IdempotencyKey && state == runtimeFinalizeFailed {
				respondFinalizeFailure(c, jobID, current)
				return
			}
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_already_leased", "message": "runtime assets must be finalized before the task is leased"})
			return
		}
		planJSON, _ := current[contract.PayloadKeyCompiledRenderPlanJSON].(string)
		if previous, _ := current["runtime_finalize_idempotency_key"].(string); previous != "" && previous != req.IdempotencyKey {
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "finalize_idempotency_conflict", "message": "job was already finalized with a different idempotency_key"})
			return
		}
		if previous, _ := current["runtime_finalize_idempotency_key"].(string); previous == req.IdempotencyKey && current["runtime_assets_pending"] == false {
			// The payload merge may have committed just before a process crash
			// prevented the original planner notification. Replays must re-drive
			// the refresh so the durable prefetch plan cannot remain stale.
			if h.enqueuer != nil {
				h.enqueuer.NotifyTaskUpdated(c.Request.Context(), jobID)
			}
			outcome = "applied_replay"
			c.JSON(http.StatusAccepted, gin.H{"ok": true, "job_id": jobID, "phase": "FINALIZE", "dispatch_status": "prefetch_refresh_queued", "prepare_id": req.PrepareID, "idempotent": true})
			return
		}
		if previous, _ := current["runtime_finalize_idempotency_key"].(string); previous == req.IdempotencyKey {
			state, _ := current[runtimeFinalizeStatusKey].(string)
			switch state {
			case runtimeFinalizeQueued, runtimeFinalizeRunning, runtimeFinalizeWaitingPreparation, runtimeFinalizeWaitingAssets, runtimeFinalizeRetryWait:
				outcome = "accepted_replay"
				c.JSON(http.StatusAccepted, gin.H{"ok": true, "job_id": jobID, "phase": "FINALIZE", "dispatch_status": "finalization_queued", "finalization_status": state, "prepare_id": req.PrepareID, "idempotent": true})
				return
			case runtimeFinalizeFailed:
				respondFinalizeFailure(c, jobID, current)
				return
			}
		}
		bindings := append([]map[string]interface{}(nil), req.RuntimeAssets...)
		var bindingErr error
		bindings, bindingErr = appendRuntimeAssetBindings(bindings, req.RuntimePayload["runtime_assets"])
		if bindingErr == nil {
			bindings, bindingErr = appendRuntimeAssetBindings(bindings, current["runtime_assets"])
		}
		if storedPayload, ok := current["runtime_payload"].(map[string]interface{}); ok && bindingErr == nil {
			bindings, bindingErr = appendRuntimeAssetBindings(bindings, storedPayload["runtime_assets"])
		}
		if bindingErr != nil {
			c.JSON(http.StatusUnprocessableEntity, gin.H{"ok": false, "error": "invalid_runtime_assets", "message": bindingErr.Error()})
			return
		}
		if errs := ValidateRuntimeAssetSourceURLs(bindings, h.cfg); len(errs) > 0 {
			status, body := ssrfValidationErrorEnvelope(errs)
			c.JSON(status, body)
			return
		}
		asyncFinalize := requiresAsyncStockPreparation(planJSON, bindings)
		if !asyncFinalize {
			if admissionErr := validateFinalizedPlanAdmission(c.Request.Context(), h.assetAdmissionChecker, h.assetService, planJSON, bindings); admissionErr != nil {
				var pending *pendingAssetAdmissionError
				if errors.As(admissionErr, &pending) {
					asyncFinalize = true
					missingAssets = pending.Missing
				} else if errors.Is(admissionErr, ErrFinalizeAdmissionTerminal) {
					if h.store != nil {
						_ = h.store.RecordJobPhaseBoundary(c.Request.Context(), jobID, task.ID, store.JobPhaseBoundary{
							EventKey: phaseBoundaryKey("finalize_rejected", jobID, req.IdempotencyKey),
							Phase:    "finalize_rejected", Outcome: "asset_admission_rejected", PlanSHA256: contract.HashCompiledPlanV2([]byte(planJSON)),
							MissingAssets: len(missingAssets),
						})
					}
					c.JSON(http.StatusConflict, gin.H{"ok": false, "error_code": FinalizeCommitRejectedCode, "error": "finalize_commit_rejected", "message": admissionErr.Error()})
					return
				} else {
					c.JSON(http.StatusUnprocessableEntity, gin.H{"ok": false, "error": "invalid_assets", "message": admissionErr.Error()})
					return
				}
			}
		}
		if asyncFinalize {
			if h.enqueuer == nil || requiresAsyncStockPreparation(planJSON, bindings) && h.assetService == nil {
				c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "finalization_unavailable", "message": "durable runtime finalization is not configured"})
				return
			}
			request := map[string]interface{}{
				"idempotency_key": req.IdempotencyKey,
				"prepare_id":      req.PrepareID,
				"runtime_assets":  req.RuntimeAssets,
				"runtime_payload": req.RuntimePayload,
			}
			patch := map[string]interface{}{
				runtimeFinalizeRequestKey:          request,
				runtimeFinalizeStatusKey:           runtimeFinalizeQueued,
				runtimeFinalizeErrorKey:            nil,
				"runtime_finalize_idempotency_key": req.IdempotencyKey,
				"runtime_assets_pending":           true,
			}
			if _, err := mergeTaskSpecWithPhaseBoundaries(c.Request.Context(), specStore, task.ID, patch, store.JobPhaseBoundary{
				EventKey: phaseBoundaryKey("finalize_accepted", jobID, req.IdempotencyKey),
				Phase:    "finalize_accepted", Outcome: "accepted", PlanSHA256: contract.HashCompiledPlanV2([]byte(planJSON)),
				MissingAssets: len(missingAssets),
			}); err != nil {
				status, code := http.StatusInternalServerError, "runtime_payload_update_failed"
				if errors.Is(err, store.ErrFinalizeKeyReused) {
					status, code = http.StatusConflict, "idempotency_key_reused"
				}
				c.JSON(status, gin.H{"ok": false, "error": code, "message": err.Error()})
				return
			}
			outcome = "accepted"
			c.JSON(http.StatusAccepted, gin.H{"ok": true, "job_id": jobID, "phase": "FINALIZE", "dispatch_status": "finalization_queued", "finalization_status": runtimeFinalizeQueued, "idempotency_key": req.IdempotencyKey, "prepare_id": req.PrepareID})
			return
		}
		patch, err := buildRuntimeFinalizePatch(c.Request.Context(), jobID, planJSON, req, current, nil)
		if err != nil {
			c.JSON(http.StatusUnprocessableEntity, gin.H{"ok": false, "error": "invalid_runtime_assets", "message": err.Error()})
			return
		}
		if err := issuePlanReceiptIntoPayload(h.planReceiptSigner, patch, planJSON); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error_code": "PLAN_RECEIPT_SIGNING_UNAVAILABLE", "message": err.Error()})
			return
		}
		if _, err := mergeTaskSpecWithPhaseBoundaries(c.Request.Context(), specStore, task.ID, patch,
			store.JobPhaseBoundary{
				EventKey: phaseBoundaryKey("finalize_committed", jobID, req.IdempotencyKey),
				Phase:    "finalize_committed", Outcome: "applied", PlanSHA256: contract.HashCompiledPlanV2([]byte(planJSON)),
			},
			store.JobPhaseBoundary{
				EventKey: phaseBoundaryKey("admission_ready", jobID, req.IdempotencyKey),
				Phase:    "admission_ready", Outcome: "ready", PlanSHA256: contract.HashCompiledPlanV2([]byte(planJSON)),
			},
		); err != nil {
			status := http.StatusConflict
			code := "runtime_payload_update_failed"
			if errors.Is(err, store.ErrFinalizeKeyReused) {
				status, code = http.StatusConflict, "idempotency_key_reused"
			}
			if strings.Contains(err.Error(), "not initialized") || strings.Contains(err.Error(), "not found") {
				status = http.StatusInternalServerError
			}
			c.JSON(status, gin.H{"ok": false, "error": code, "message": err.Error()})
			return
		}
		if h.enqueuer != nil {
			h.enqueuer.NotifyTaskUpdated(c.Request.Context(), jobID)
		}
		outcome = "applied"
		c.JSON(http.StatusAccepted, gin.H{
			"ok": true, "job_id": jobID, "phase": "FINALIZE",
			"dispatch_status":   "prefetch_refresh_queued",
			"future_asset_plan": "refresh",
			"idempotency_key":   req.IdempotencyKey,
			"prepare_id":        req.PrepareID,
		})
	}
}

func respondFinalizeFailure(c *gin.Context, jobID string, current map[string]interface{}) {
	message, _ := current[runtimeFinalizeErrorKey].(string)
	code, _ := current["runtime_finalize_error_code"].(string)
	if code == "" {
		code = "RUNTIME_FINALIZE_FAILED"
	}
	c.JSON(http.StatusConflict, gin.H{"ok": false, "job_id": jobID, "error": "runtime_finalize_failed", "failure_code": code, "message": message, "finalization_status": runtimeFinalizeFailed, "idempotent": true})
}

func writeIntakeResponse(c *gin.Context, out intakeResponse) {
	for key, values := range out.Header {
		for _, value := range values {
			c.Header(key, value)
		}
	}
	if out.Location != "" {
		c.Header("Location", out.Location)
	}
	if out.Usage != nil {
		SetUsageStats(c, out.Usage.Scenes, out.Usage.TotalDurationSeconds)
	}
	c.JSON(out.Status, out.Body)
}
