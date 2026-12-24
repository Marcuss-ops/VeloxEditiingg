package pipeline

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/forwardingcontract"
	"velox-server/internal/store"
	"velox-server/internal/taskgraph"
)

// buildSubmittedJobResponse composes the ownership-scoped M2M job receipt.
// Extracted from GetSubmittedJob so the HTTP handler only owns request parsing
// and error mapping.
func (h *Handlers) buildSubmittedJobResponse(ctx context.Context, jobID, clientID string, forwarding *forwardingcontract.CreatorForwarding) (gin.H, error) {
	status := string(forwarding.Status)
	var createdAt, completedAt, jobErrorMessage string
	var jobErrorCode, cancelReason, cancelSource, cancelledAt string
	if h.store != nil {
		job, gErr := h.store.GetJobForClient(ctx, jobID, clientID)
		if gErr == nil && job == nil {
			gErr = errors.New("job lookup returned no result")
		}
		if gErr != nil && !store.IsNoRows(gErr) {
			return nil, gErr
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
	return resp, nil
}
