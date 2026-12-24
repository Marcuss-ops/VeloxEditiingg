// Package pipeline — enqueue_persistence.go owns:
//   - GetSubmittedJob: GET /api/v1/jobs/{job_id} polling
//     entrypoint that the resolver forwards to once a job is
//     accepted. Prefers jobs.Status; falls back to
//     forwarding.Status when jobs.Reader hasn't materialized
//     yet (pre-FORWARDING race). A miss → 404 job_not_found;
//     a store error → 500 store_failure.
//
// SINGLE-WRITER INVARIANT: this file MUST NOT introduce NEW
// INSERTs into jobs / tasks / task_specs. Persistence writes
// flow through h.resolveCompletedPayload → enqueue → store
// (see scripts/ci/check-single-writer.sh). GetSubmittedJob is
// read-only.
package pipeline

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/forwardingstore"
	"velox-server/internal/store"
	"velox-server/internal/taskgraph"
	"velox-shared/assetref"
)

// The endpoint is M2M-only and fails closed: a missing middleware client
// identity is indistinguishable from an unknown job.
//
// Edge cases:
//   - Unknown :id → 404 job_not_found.
//   - Pre-FORWARDED target_job_id not populated → primary lookup
//     misses → 404 (callers should retry with exponential backoff).
//
//nolint:funlen // This ownership-scoped read model composes the complete public job receipt.
func (h *Handlers) GetSubmittedJob() gin.HandlerFunc {
	return func(c *gin.Context) {
		jobID := strings.TrimSpace(c.Param("id"))
		if jobID == "" {
			c.JSON(http.StatusBadRequest, gin.H{
				"ok":      false,
				"error":   "job_id_required",
				"message": "URL path /api/v1/jobs/:id requires non-empty :id",
			})
			return
		}
		ctx := c.Request.Context()
		clientID := strings.TrimSpace(ClientIDFromContext(c))
		if clientID == "" {
			// /api/v1/jobs/:id is M2M-only. A missing middleware identity
			// must fail closed rather than silently reverting to an unscoped
			// lookup.
			c.JSON(http.StatusNotFound, gin.H{
				"ok":      false,
				"error":   "job_not_found",
				"message": "job_id does not match any known creator forwarding",
			})
			return
		}
		wait, waitErr := parseSubmittedJobWait(c.Query("wait"))
		if waitErr != nil {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_wait", "message": waitErr.Error()})
			return
		}
		if wait > 0 {
			if err := h.waitForSubmittedJobStatusChange(ctx, jobID, clientID, wait); err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return
				}
				if strings.Contains(err.Error(), "too many concurrent") {
					c.Header("Retry-After", "1")
					c.JSON(http.StatusTooManyRequests, gin.H{"ok": false, "error": "status_waiter_limit", "message": "too many concurrent status waiters"})
					return
				}
				if errors.Is(err, forwardingstore.ErrCreatorForwardingNoRow) {
					c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "job_not_found", "message": "job_id does not match any known creator forwarding"})
					return
				}
				c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "store_failure", "message": err.Error()})
				return
			}
		}
		// M2M polling has a strict sub-second budget. Bound all DB projections
		// under one shared deadline after any long-poll wait has completed.
		ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
		forwarding, err := h.store.Forwarding().GetCreatorForwardingByTargetJobID(ctx, jobID, clientID)
		if err != nil {
			if errors.Is(err, forwardingstore.ErrCreatorForwardingNoRow) {
				c.JSON(http.StatusNotFound, gin.H{
					"ok":      false,
					"error":   "job_not_found",
					"message": "job_id does not match any known creator forwarding",
				})
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{
				"ok":      false,
				"error":   "store_failure",
				"message": err.Error(),
			})
			return
		}
		// Prefer jobs.Status (canonical render state). Fall back to
		// forwarding.Status only when the jobs row has not materialized.
		// Tripping the fallback
		// produces PENDING / POLLING / etc. — these can be more
		// granular than the public jobs.Status enum, but the 4-field
		// contract here passes them through verbatim; clients
		// implementing strict status matching should consult the
		// openapi.yaml schema enum, not the raw forwarding status.
		// Enrichment is strictly client-scoped: clientID is guaranteed
		// non-empty here (the handler fails closed above), so every read
		// goes through the ownership-scoped repository surface. There is
		// deliberately no unscoped fallback path.
		status := string(forwarding.Status)
		var createdAt, completedAt, jobErrorMessage string
		var jobErrorCode, cancelReason, cancelSource, cancelledAt string
		if h.store != nil {
			job, gErr := h.store.GetJobForClient(ctx, jobID, clientID)
			if gErr == nil && job == nil {
				gErr = errors.New("job lookup returned no result")
			}
			if gErr != nil && !store.IsNoRows(gErr) {
				c.JSON(http.StatusInternalServerError, gin.H{
					"ok":      false,
					"error":   "store_failure",
					"message": gErr.Error(),
				})
				return
			}
			if gErr == nil && job != nil {
				if s, ok := job["status"].(string); ok {
					status = s
				}
				if s, ok := job["created_at"].(string); ok {
					createdAt = s
				}
				if s, ok := job["completed_at"].(string); ok {
					completedAt = s
				}
				if s, ok := job["error_message"].(string); ok {
					jobErrorMessage = s
				}
				if s, ok := job["error_code"].(string); ok {
					jobErrorCode = s
				}
				if s, ok := job["cancel_reason"].(string); ok {
					cancelReason = s
				}
				if s, ok := job["cancel_source"].(string); ok {
					cancelSource = s
				}
				if s, ok := job["cancelled_at"].(string); ok {
					cancelledAt = s
				}
			}
		}

		// Enrich with artifact info (best-effort; nil store tolerated).
		var artifactURL, artifactSHA256 string
		var artifactSizeBytes int64
		var driveReceipt gin.H
		if h.store != nil {
			a, aErr := h.store.GetPrimaryReadyArtifactForClient(ctx, jobID, clientID)
			if aErr != nil && !store.IsNoRows(aErr) {
				logM2MPollEnrichmentFailure("artifact", jobID, aErr)
			}
			if aErr == nil {
				if a != nil {
					artifactSHA256 = a.SHA256
					if h.cfg != nil {
						base := strings.TrimRight(string(h.cfg.ControlPlane.RESTPublic), "/")
						if base != "" {
							artifactURL = base + "/api/v1/jobs/" + url.PathEscape(jobID) + "/artifact"
						}
					}
					if artifactURL == "" {
						artifactURL = a.StorageURL
					}
					artifactSizeBytes = a.SizeBytes
					driveReceipt = driveDeliveryReceipt(ctx, h.store, jobID, clientID, a.ID, artifactSHA256, artifactSizeBytes)
					if driveReceipt != nil && driveReceipt["delivery_status"] == "SUCCEEDED" && driveReceipt["artifact_url"] != "" {
						// A Drive URL replaces the Master artifact URL only after the
						// matching delivery is SUCCEEDED and has a remote file identity.
						artifactURL = driveReceipt["artifact_url"].(string)
					}
				}
			}
		}

		// Enrich with task-attempt identity (worker_id, task_id,
		// attempt_id, lease_id) and, when terminal, the failure identity
		// (attempt status + worker-reported error_code/error_message).
		// Best-effort — the attempt row may not exist yet when the job is
		// PENDING. Surfacing the failure reason here lets M2M producers
		// diagnose a FAILED job without operator shell access to the
		// master (the error is already persisted on task_attempts by
		// CompleteFinal; this only exposes the same fact to the owner).
		var workerID, taskID, attemptID, leaseID string
		var workerRuntime gin.H
		var leaseAt string
		var attemptStatus, attemptErrorCode, attemptErrorMessage string
		var workerTiming gin.H
		var attemptSnapshot *store.TaskAttemptSnapshot
		if h.store != nil {
			snap, sErr := h.store.GetLatestTaskAttemptForJobForClient(ctx, jobID, clientID)
			if sErr != nil && !store.IsNoRows(sErr) {
				logM2MPollEnrichmentFailure("attempt", jobID, sErr)
			}
			if sErr == nil && snap != nil {
				attemptSnapshot = snap
				workerID = snap.WorkerID
				taskID = snap.TaskID
				attemptID = snap.AttemptID
				leaseID = snap.LeaseID
				attemptStatus = snap.Status
				attemptErrorCode = snap.ErrorCode
				attemptErrorMessage = snap.ErrorMessage
				if jobErrorCode == "" {
					jobErrorCode = snap.ErrorCode
				}
				if jobErrorMessage == "" {
					jobErrorMessage = snap.ErrorMessage
				}
				leaseAt = snap.LeasedAt
				workerTiming = gin.H{
					"leased_at":   nullableJobTimestamp(snap.LeasedAt),
					"started_at":  nullableJobTimestamp(snap.StartedAt),
					"finished_at": nullableJobTimestamp(snap.FinishedAt),
					"download_ms": snap.DownloadMS,
					"decode_ms":   snap.DecodeMS,
					"compose_ms":  snap.ComposeMS,
					"encode_ms":   snap.EncodeMS,
					"mux_ms":      snap.MuxMS,
					"upload_ms":   snap.UploadMS,
					"frames":      snap.Frames,
					"encode_fps":  encodeFPS(snap.Frames, snap.EncodeMS),
				}
				if snap.Telemetry != nil {
					workerTiming["wall_clock_ms"] = snap.Telemetry.WallClockMS
					workerTiming["waterfall"] = snap.Telemetry.Waterfall
					workerTiming["asset_preparation"] = snap.Telemetry.AssetPreparation
					workerTiming["phases"] = snap.Telemetry.Phases
				}
				if snap.WorkerSnapshotID != "" || snap.WorkerGitSHA != "" || snap.WorkerVersion != "" || snap.EngineVersion != "" || snap.DockerImageDigest != "" {
					workerRuntime = gin.H{
						"snapshot_id":         snap.WorkerSnapshotID,
						"name":                snap.WorkerName,
						"git_sha":             snap.WorkerGitSHA,
						"worker_version":      snap.WorkerVersion,
						"bundle_version":      snap.BundleVersion,
						"bundle_hash":         snap.BundleHash,
						"engine_version":      snap.EngineVersion,
						"ffmpeg_version":      snap.FFmpegVersion,
						"docker_image_digest": snap.DockerImageDigest,
						"config_hash":         snap.ConfigHash,
						"protocol_version":    snap.ProtocolVersion,
					}
				}
			}
		}

		prefetchDispatchStatus, futureAssetPlan, prefetchIssue, prefetchEvents := h.prefetchReadModel(ctx, jobID, clientID)
		prefetchDispatchStatus, futureAssetPlan, prefetchIssue = terminalPrefetchProjection(status, jobErrorMessage, prefetchDispatchStatus, futureAssetPlan, prefetchIssue)

		created := forwarding.SourceProvider == ExternalAPISourceProvider
		statusURL := "/api/v1/jobs/" + jobID

		resp := gin.H{
			"ok":            true,
			"job_id":        jobID,
			"status":        status,
			"created":       created,
			"status_url":    statusURL,
			"worker_id":     workerID,
			"artifact_url":  artifactURL,
			"sha256":        artifactSHA256,
			"error":         jobErrorMessage,
			"error_code":    jobErrorCode,
			"cancel_reason": cancelReason,
			"cancel_source": cancelSource,
			"cancelled_by":  cancelledByFromSource(cancelSource),
			"cancelled_at":  nullableJobTimestamp(cancelledAt),
			"created_at":    nullableJobTimestamp(createdAt),
			// Public job.started_at is the lease acquisition time. The worker's
			// own execution start is separately reported in worker_timing.
			"started_at":   nullableJobTimestamp(leaseAt),
			"completed_at": nullableJobTimestamp(completedAt),
		}
		if h.store != nil && status == "SUCCEEDED" && artifactSHA256 != "" {
			media, mediaErr := h.store.GetVerifiedOutputMediaMetadataForJob(ctx, jobID, artifactSHA256)
			receipt := gin.H{"available": media != nil, "artifact_sha256": artifactSHA256}
			if mediaErr != nil {
				logM2MPollEnrichmentFailure("output_media_receipt", jobID, mediaErr)
				receipt["reason"] = "receipt_lookup_failed"
			} else if media == nil {
				receipt["reason"] = "ffprobe_metadata_not_reported_for_verified_artifact"
			} else {
				receipt["metadata"] = media
			}
			resp["output_media_receipt"] = receipt
		}
		if workerTiming != nil {
			resp["worker_timing"] = workerTiming
		}
		if workerRuntime != nil {
			resp["worker_runtime"] = workerRuntime
		}
		if artifactURL != "" {
			resp["artifact_size_bytes"] = artifactSizeBytes
		}
		if driveReceipt != nil {
			resp["delivery_status"] = driveReceipt["delivery_status"]
			if driveReceipt["delivery_status"] == "SUCCEEDED" && driveReceipt["artifact_url"] != "" {
				resp["drive_file_id"] = driveReceipt["drive_file_id"]
				resp["sha256"] = artifactSHA256
				resp["artifact_size_bytes"] = artifactSizeBytes
			}
		}
		if h.store != nil {
			if deliveries, dErr := projectJobDeliveries(ctx, h.store, jobID, clientID); dErr == nil {
				resp["deliveries"] = deliveries
			} else {
				logM2MPollEnrichmentFailure("deliveries", jobID, dErr)
			}
		}
		if taskID != "" {
			resp["task_id"] = taskID
		}
		if attemptID != "" {
			resp["attempt_id"] = attemptID
		}
		if leaseID != "" {
			resp["lease_id"] = leaseID
		}
		// Failure surfacing (new, additive): only when the job is FAILED and
		// the latest attempt carries a worker-reported error. Additive-only
		// keeps the existing 4-field contract and every current consumer
		// (run-flow.sh polling, verify smoke tests) byte-compatible on
		// success paths.
		if status == "FAILED" && attemptStatus != "" {
			resp["attempt_status"] = attemptStatus
			resp["failure_code"] = attemptErrorCode
			resp["failure_message"] = attemptErrorMessage
		} else if status == "FAILED" {
			// No attempt row (or error not yet persisted): still tell the
			// client the failure came from the job lifecycle, falling back to
			// the jobs.error_message written by Fail.
			if jobErrorMessage != "" {
				resp["failure_code"] = "JOB_FAILED"
				resp["failure_message"] = jobErrorMessage
			}
		}
		if prefetchDispatchStatus != "" {
			resp["dispatch_status"] = prefetchDispatchStatus
		}
		if futureAssetPlan != "" {
			resp["future_asset_plan"] = futureAssetPlan
		}
		if prefetchIssue != nil {
			resp["prefetch_issue"] = prefetchIssue
		}
		runtimeAssetsPending := false
		var runtimeTaskPayload map[string]interface{}
		if h.jobs.TaskReader != nil {
			if task, taskErr := h.jobs.TaskReader.GetByJobID(ctx, jobID); taskErr == nil && task != nil {
				if specs, ok := h.jobs.TaskReader.(taskgraph.TaskSpecStore); ok {
					if payload, payloadErr := specs.GetTaskSpecPayload(ctx, task.ID); payloadErr == nil {
						runtimeTaskPayload = payload
						if pending, ok := payload["runtime_assets_pending"].(bool); ok && pending {
							runtimeAssetsPending = true
							resp["runtime_assets_pending"] = true
							resp["future_asset_plan"] = "awaiting_runtime_assets"
							switch state, _ := payload[runtimeFinalizeStatusKey].(string); state {
							case runtimeFinalizeQueued:
								resp["dispatch_status"] = "finalization_queued"
							case runtimeFinalizeRunning:
								resp["dispatch_status"] = "finalization_running"
							case runtimeFinalizeRetryWait:
								resp["dispatch_status"] = "finalization_retry_wait"
							case runtimeFinalizeWaitingAssets:
								resp["dispatch_status"] = "waiting_assets"
								resp["missing_assets"] = payload["runtime_finalize_missing_assets"]
							case runtimeFinalizeFailed:
								resp["dispatch_status"] = "finalization_failed"
							default:
								resp["dispatch_status"] = "waiting_runtime_assets"
							}
							if state, ok := payload[runtimeFinalizeStatusKey].(string); ok && state != "" {
								resp["finalization_status"] = state
							}
							if message, ok := payload[runtimeFinalizeErrorKey].(string); ok && message != "" {
								resp["finalization_error"] = message
								if status == "FAILED" {
									resp["failure_message"] = message
								}
							}
							if code, ok := payload["runtime_finalize_error_code"].(string); ok && code != "" && status == "FAILED" {
								resp["failure_code"] = code
							}
						}
					}
				}
			}
		}
		finalizedAt := ""
		hasRuntimeFinalize := false
		if runtimeTaskPayload != nil {
			finalizedAt, _ = runtimeTaskPayload[runtimeFinalizeCompletedAtKey].(string)
			if key, ok := runtimeTaskPayload["runtime_finalize_idempotency_key"].(string); ok && strings.TrimSpace(key) != "" {
				hasRuntimeFinalize = true
			}
		}
		resp["finalized_at"] = nullableJobTimestamp(finalizedAt)
		resp["queue_ms"] = m2mQueueMS(createdAt, finalizedAt, leaseAt, hasRuntimeFinalize)
		if h.store != nil {
			assetProgress, progressErr := h.store.ListAssetDownloadProgressForJobForClient(ctx, jobID, clientID)
			if progressErr == nil {
				resp["queue_telemetry"] = buildQueueTelemetry(status, runtimeAssetsPending, runtimeTaskPayload, prefetchEvents, assetProgress, attemptSnapshot)
			}
		}
		stateSnapshot := ProjectStateSnapshot(status, runtimeAssetsPending, runtimeTaskPayload, prefetchDispatchStatus, prefetchEvents, time.Now().UTC())
		blockingReason := stateSnapshot.BlockingReason
		resp["blocking_reason"] = blockingReason
		resp["state_snapshot"] = stateSnapshot
		if stateSnapshot.PrimaryBlock != nil {
			resp["primary_block"] = stateSnapshot.PrimaryBlock
		}
		if stateSnapshot.FinalizerCause != nil {
			resp["finalizer_cause"] = stateSnapshot.FinalizerCause
			resp["finalize_cause"] = stateSnapshot.FinalizerCause
		}
		resp["prepared_assets"] = stateSnapshot.PreparedAssets
		resp["required_assets"] = stateSnapshot.RequiredAssets
		if stateSnapshot.PrefetchIssue != nil {
			resp["prefetch_issue"] = stateSnapshot.PrefetchIssue
		}
		if h.store != nil {
			if timings, timingErr := h.store.ListJobPhaseTimings(ctx, jobID, 100); timingErr == nil {
				resp["phase_timings"] = timings
			}
		}
		if blockingReason == "finalize_waiting_assets" {
			blockingAssets := make([]gin.H, 0, 10)
			if runtimeTaskPayload != nil {
				if missing, ok := runtimeTaskPayload["runtime_finalize_missing_assets"].([]interface{}); ok {
					for _, raw := range missing {
						if len(blockingAssets) < 10 {
							blockingAssets = append(blockingAssets, gin.H{"asset_id": raw, "state": "missing_evidence"})
						}
					}
				}
			}
			if len(blockingAssets) == 0 && h.store != nil {
				if evidence, evidenceErr := h.store.PrefetchAssetEvidence(ctx, jobID); evidenceErr == nil {
					for _, assetID := range evidence.MissingAssetIDs {
						blockingAssets = append(blockingAssets, gin.H{"asset_id": assetID, "state": "missing_evidence"})
					}
				}
			}
			if len(blockingAssets) > 0 {
				resp["blocking_assets"] = blockingAssets
			}
		}
		if phase, ok := c.Get("job_lookup_phase"); ok {
			resp["phase"] = phase
		}
		c.JSON(http.StatusOK, resp)
	}
}

func submittedJobBlockingReason(status string, runtimeAssetsPending bool, payload map[string]interface{}, dispatchStatus string) string {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "SUCCEEDED":
		return "succeeded"
	case "FAILED", "CANCELLED":
		return "failed"
	}
	if runtimeAssetsPending {
		key, _ := payload["runtime_finalize_idempotency_key"].(string)
		if strings.TrimSpace(key) == "" {
			return "awaiting_producer_finalize"
		}
		switch state, _ := payload[runtimeFinalizeStatusKey].(string); state {
		case runtimeFinalizeWaitingAssets:
			return "finalize_waiting_assets"
		case runtimeFinalizeRunning, runtimeFinalizeQueued, runtimeFinalizeRetryWait:
			return "worker_prefetch_in_progress"
		case runtimeFinalizeFailed:
			return "failed"
		default:
			return "finalize_queued"
		}
	}
	switch strings.ToLower(strings.TrimSpace(dispatchStatus)) {
	case "prefetch_queued":
		return "prefetch_queued"
	case "waiting_runtime_assets", "waiting_assets":
		return "waiting_runtime_assets"
	case "finalization_queued", "finalization_running", "finalization_retry_wait":
		return "finalize_queued"
	}
	if status == "READY" || status == "PENDING" || status == "RUNNING" {
		return "dispatch_pending"
	}
	return "dispatch_pending"
}

func logM2MPollEnrichmentFailure(field, jobID string, err error) {
	pipelineLog("M2M_POLL_ENRICHMENT_DEGRADED field=%s job_hash=%s err=%v",
		field, logHashShort(jobID), err)
}

// driveDeliveryReceipt projects the delivery state for the primary artifact.
// A Drive URL is consumable only after the matching delivery has completed
// successfully and returned a remote file identity. The Drive credential stays
// in the Master provider configuration and is never part of this receipt.
func driveDeliveryReceipt(ctx context.Context, db *store.SQLiteStore, jobID, clientID, artifactID, sha256 string, size int64) gin.H {
	if db == nil || artifactID == "" {
		return nil
	}
	deliveries, err := db.ListJobDeliveriesByJobForClient(ctx, jobID, clientID)
	if err != nil {
		logM2MPollEnrichmentFailure("delivery", jobID, err)
		return nil
	}
	var selected gin.H
	for _, delivery := range deliveries {
		if delivery.ArtifactID != artifactID {
			continue
		}
		destination, destErr := db.Delivery().GetDeliveryDestination(ctx, delivery.DestinationID)
		if destErr != nil || destination == nil || (strings.ToLower(destination.Provider) != "drive" && strings.ToLower(destination.Provider) != "google_drive") {
			continue
		}
		candidate := gin.H{"delivery_status": string(delivery.Status)}
		if string(delivery.Status) == "SUCCEEDED" && strings.TrimSpace(delivery.RemoteID) != "" && sha256 != "" && size > 0 {
			_, refErr := assetref.NewDeferredDrive(delivery.RemoteID)
			if refErr != nil {
				// A provider receipt with an invalid Drive identity cannot be
				// consumed by an M2M client as a published Drive artifact.
				selected = candidate
				continue
			}
			candidate["drive_file_id"] = delivery.RemoteID
			if remoteURL := strings.TrimSpace(delivery.RemoteURL); strings.HasPrefix(strings.ToLower(remoteURL), "https://") {
				// The Producer's final-artifact contract recognizes an already
				// published MP4 only when delivery_status + drive_file_id accompany
				// an HTTPS artifact_url. velox-drive:// is the input-asset locator;
				// returning it as artifact_url would make the Producer skip download
				// but also omit the final_video artifact from its manifest.
				candidate["artifact_url"] = remoteURL
			}
			candidate["sha256"] = sha256
			candidate["artifact_size_bytes"] = size
			return candidate
		}
		if selected == nil || string(delivery.Status) == "RUNNING" || string(delivery.Status) == "PENDING" {
			selected = candidate
		}
	}
	return selected
}

// cancelledByFromSource maps the persisted cancel_source onto the typed
// cancelled_by identity exposed to Producers. An unknown source passes
// through verbatim rather than disappearing.
func cancelledByFromSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "":
		return ""
	case "m2m_api":
		return "job_owner"
	case "admin", "operator":
		return "operator"
	default:
		return strings.TrimSpace(source)
	}
}

func nullableJobTimestamp(raw string) any {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return parsed.UTC().Format(time.RFC3339Nano)
	}
	for _, layout := range []string{"2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05"} {
		if parsed, err := time.ParseInLocation(layout, raw, time.UTC); err == nil {
			return parsed.UTC().Format(time.RFC3339Nano)
		}
	}
	return raw
}

// m2mQueueMS measures only time spent waiting for a worker after the job
// became executable. Split jobs start this interval when FINALIZE commits;
// if a legacy split payload lacks that boundary, keep the metric unknown
// rather than charging PREPARE/overlay-render time to the Master queue.
func m2mQueueMS(createdAt, finalizedAt, leasedAt string, hasRuntimeFinalize bool) any {
	queueStartedAt := strings.TrimSpace(createdAt)
	if hasRuntimeFinalize {
		queueStartedAt = strings.TrimSpace(finalizedAt)
		if queueStartedAt == "" {
			return nil
		}
	}
	start, startErr := time.Parse(time.RFC3339Nano, queueStartedAt)
	if startErr != nil {
		return nil
	}
	end, endErr := time.Parse(time.RFC3339Nano, strings.TrimSpace(leasedAt))
	if endErr != nil || end.Before(start) {
		return nil
	}
	return end.Sub(start).Milliseconds()
}

func encodeFPS(frames *int64, encodeMS *float64) any {
	if frames == nil || encodeMS == nil || *frames <= 0 || *encodeMS <= 0 {
		return nil
	}
	return float64(*frames) * 1000 / *encodeMS
}

// prefetchReadModel projects the latest durable prefetch lifecycle events into
// the small polling response. The event journal remains the detailed source of
// truth; this projection deliberately exposes only stable state labels and no
// asset/job identifiers beyond the already-authorized job URL.
func (h *Handlers) prefetchReadModel(ctx context.Context, jobID, clientID string) (dispatchStatus, futureAssetPlan string, issue map[string]interface{}, chronological []store.JobEvent) {
	if h == nil || h.store == nil || jobID == "" || clientID == "" {
		return "", "", nil, nil
	}
	events, err := h.store.ListJobEventsForClient(ctx, jobID, clientID, 1000)
	if err != nil {
		return "", "", nil, nil
	}
	// The M2M read returns newest first; the state projection consumes the
	// journal in chronological order so later events replace earlier state.
	chronological = make([]store.JobEvent, len(events))
	for i := range events {
		chronological[len(events)-1-i] = events[i]
	}
	dispatchStatus, futureAssetPlan = prefetchStateFromEvents(chronological)
	issue = prefetchIssueFromEvents(events)
	return dispatchStatus, futureAssetPlan, issue, chronological
}

func prefetchStateFromEvents(events []store.JobEvent) (dispatchStatus, futureAssetPlan string) {
	for _, event := range events {
		switch event.Event {
		case "prefetch.prefetch_prepared":
			dispatchStatus = "prefetch_ready"
			futureAssetPlan = "prepared"
		case "prefetch.prefetch_preparation_waiting":
			dispatchStatus = "prefetch_waiting_assets"
			futureAssetPlan = "applied"
		case "prefetch.future_plan_applied":
			dispatchStatus = "prefetch_preparing"
			futureAssetPlan = "applied"
		case "prefetch.future_plan_received":
			dispatchStatus = "prefetch_planning"
			futureAssetPlan = "received"
		case "prefetch.future_plan_sent":
			dispatchStatus = "prefetch_queued"
			futureAssetPlan = "sent"
		case "prefetch.prejob_prepare_failed", "prefetch.prefetch_failed", "prefetch.prefetch_error":
			dispatchStatus = "prefetch_failed"
			futureAssetPlan = "failed"
		}
	}
	return dispatchStatus, futureAssetPlan
}

// prefetchIssueFromEvents exposes the latest worker-reported blocker to the
// owning M2M client. The event list is already ownership-scoped and newest
// first, so this returns the first actionable prefetch event without exposing
// unrelated jobs or unbounded event history.
// prefetchIssueFromEvents accepts the newest-first journal slice returned by
// the store and projects it chronologically.
func prefetchIssueFromEvents(events []store.JobEvent) map[string]interface{} {
	chronological := make([]store.JobEvent, len(events))
	for i := range events {
		chronological[len(events)-1-i] = events[i]
	}
	return prefetchIssueFromEventsAt(chronological, time.Now().UTC(), PrefetchIssueTTL)
}

// prefetchIssueFromEventsAt exposes the latest worker-reported blocker to
// the owning M2M client with its observation time and an automatic stale
// expiry. The journal is immutable; a resolved issue carries the id of the
// resolving event and disappears from the active projection.
func prefetchIssueFromEventsAt(events []store.JobEvent, now time.Time, ttl time.Duration) map[string]interface{} {
	var issue map[string]interface{}
	var issueAt time.Time
	for i := range events {
		event := events[i]
		if !strings.HasPrefix(event.Event, "prefetch.") && event.Event != "task.result" && event.Event != "task_result" && event.Event != "task_result_ingested" {
			continue
		}
		raw := eventRaw(event)
		if event.Event == "prefetch.prefetch_prepared" {
			issue = nil
			continue
		}
		if event.Event == "task.result" || event.Event == "task_result" || event.Event == "task_result_ingested" {
			if taskResultCertified(raw) {
				// A certifying task result resolves any earlier prefetch blocker.
				issue = nil
			}
			continue
		}
		reason, _ := raw["error_reason"].(string)
		if reason == "" {
			if event.Event == "prefetch.asset_ready" && issue != nil && issue["event"] != "prefetch.prefetch_preparation_waiting" {
				issue = nil
			}
			continue
		}
		observedAt := event.Timestamp
		if ts, err := time.Parse(time.RFC3339Nano, event.Timestamp); err == nil {
			issueAt = ts.UTC()
		} else if ts, err := time.Parse(time.RFC3339, event.Timestamp); err == nil {
			issueAt = ts.UTC()
		} else {
			issueAt = now
		}
		issue = map[string]interface{}{
			"event":       event.Event,
			"event_id":    eventID(event),
			"message":     reason,
			"occurred_at": observedAt,
			"observed_at": observedAt,
		}
		for _, key := range []string{"worker_id", "task_id", "asset_key"} {
			if value, ok := raw[key].(string); ok && value != "" {
				issue[key] = value
			}
		}
	}
	if issue != nil && ttl > 0 && !issueAt.IsZero() && now.Sub(issueAt) > ttl {
		issue["stale"] = true
		issue["stale_after"] = issueAt.Add(ttl).UTC().Format(time.RFC3339Nano)
	}
	return issue
}

// terminalPrefetchProjection keeps the advisory prefetch projection aligned
// with the authoritative terminal job state returned by the Master.
func terminalPrefetchProjection(status, jobError, dispatchStatus, assetPlan string, issue map[string]interface{}) (string, string, map[string]interface{}) {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "SUCCEEDED":
		return "completed", "completed", nil
	case "FAILED":
		if issue == nil && strings.TrimSpace(jobError) != "" {
			issue = map[string]interface{}{"event": "job.failed", "message": jobError}
		}
		return "job_failed", "failed", issue
	case "CANCELLED", "CANCELED":
		return "job_cancelled", "cancelled", nil
	default:
		return dispatchStatus, assetPlan, issue
	}
}
