package grpcserver

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"velox-server/internal/logging"
	velmetrics "velox-server/internal/metrics"
	"velox-server/internal/store"
	"velox-shared/contract"
	pb "velox-shared/controltransport/pb"
)

// handlePrefetchLifecycleEvent validates the worker identity and persists
// operator-facing prefetch lifecycle events into the job_events journal.
// Asset-scoped prefetch_prepared messages are correctness evidence for the
// strict preparation gate and stay off the synchronous SQLite hot path; the
// worker follows them with one aggregate prefetch_prepared marker that is
// journaled normally.
func (h *Handler) handlePrefetchLifecycleEvent(workerID string, event *pb.PrefetchLifecycleEvent) {
	if event == nil || event.GetEventType() == "" {
		logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[GRPC] prefetch lifecycle event from worker %s rejected: missing event_type", workerID)
		return
	}
	if declared := event.GetWorkerId(); declared != "" && declared != workerID {
		logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[GRPC] prefetch lifecycle event from worker %s rejected: worker_id=%s mismatch", workerID, declared)
		return
	}
	if event.GetRequestId() != "" {
		h.handleAssetPrewarmResult(workerID, event)
		return
	}
	h.recordPrefetchTelemetry(workerID, event)
	if event.GetJobId() != "" && h.dbStore != nil {
		for _, timing := range event.GetPhaseTimings() {
			if timing == nil || strings.TrimSpace(timing.GetPhase()) == "" {
				continue
			}
			if sink, ok := h.prefetchTelemetry.(velmetrics.JobPhaseTimingSink); ok && sink != nil {
				sink.RecordJobPhase(timing.GetPhase(), timing.GetOutcome(), time.Duration(timing.GetDurationMs())*time.Millisecond)
			}
			if err := h.dbStore.RecordJobPhaseTiming(context.Background(), store.JobPhaseTiming{
				JobID: event.GetJobId(), TaskID: event.GetTaskId(), WorkerID: workerID, RunID: event.GetJobId(),
				Phase: timing.GetPhase(), DurationMS: timing.GetDurationMs(), Outcome: timing.GetOutcome(),
			}); err != nil {
				logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[PREFETCH] phase timing write job=%s task=%s phase=%s: %v", event.GetJobId(), event.GetTaskId(), timing.GetPhase(), err)
			}
		}
	}
	// Prefetch is a cache warm-up, not the execution path for finalized
	// assembly tasks. Wake placement as soon as the worker reports progress,
	// a miss, or completion so the task can be claimed and resolve any cold
	// assets through its foreground, integrity-checked downloader. Executors
	// that explicitly require preparation remain protected by PreparationGate.
	if prefetchEventShouldWakePlacement(event) {
		if sess := h.getSession(workerID); sess != nil {
			sess.signalPlacement()
		}
	}
	if event.GetEventType() == "prefetch_prepared" && event.GetReservationId() != "" {
		// Per-asset messages carry the gate evidence. The aggregate marker sent
		// after all assets deliberately has no asset identity and therefore does
		// not mutate the evidence map.
		if event.GetAssetId() != "" || event.GetAssetSha256() != "" {
			if event.GetAssetId() != "" && event.GetAssetSha256() != "" && event.GetAssetSizeBytes() > 0 && h.dbStore != nil {
				metadata, _ := json.Marshal(map[string]interface{}{
					"format": event.GetMediaFormat(), "codec": event.GetMediaCodec(), "audio_codec": event.GetMediaAudioCodec(),
					"audio_sample_rate_hz": event.GetMediaAudioSampleRateHz(), "audio_channels": event.GetMediaAudioChannels(),
					"audio_track_count": event.GetMediaAudioTrackCount(),
					"duration_us":       event.GetMediaDurationUs(), "width": event.GetMediaWidth(), "height": event.GetMediaHeight(),
					"has_audio": event.GetMediaHasAudio(), "has_video": event.GetMediaHasVideo(),
				})
				if err := h.dbStore.RecordWorkerAssetMediaEvidence(context.Background(), store.WorkerAssetMediaEvidence{
					AssetID: event.GetAssetId(), WorkerID: workerID, SHA256: event.GetAssetSha256(), SizeBytes: event.GetAssetSizeBytes(),
					AssetRevision: event.GetAssetRevision(), Kind: event.GetAssetKind(), DurationUS: event.GetMediaDurationUs(),
					MetadataJSON: string(metadata), Format: event.GetMediaFormat(), Codec: event.GetMediaCodec(), AudioCodec: event.GetMediaAudioCodec(),
					Width: int(event.GetMediaWidth()), Height: int(event.GetMediaHeight()), HasAudio: event.GetMediaHasAudio(),
					AudioSampleRateHz: int(event.GetMediaAudioSampleRateHz()), AudioChannels: int(event.GetMediaAudioChannels()), AudioTrackCount: int(event.GetMediaAudioTrackCount()),
					HasVideo: event.GetMediaHasVideo(), MetadataVerified: event.GetMediaMetadataVerified(),
					ProbeStatus: event.GetMediaVerificationStatus(),
				}); err != nil {
					logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[PREFETCH] asset identity catalog write asset=%s worker=%s: %v", event.GetAssetId(), workerID, err)
				} else if event.GetMediaMetadataVerified() {
					if err := h.dbStore.RecordPreparedJobAssetEvidence(context.Background(), event.GetJobId(), event.GetTaskId(), workerID,
						event.GetAssetId(), event.GetAssetKey(), event.GetAssetSha256(), event.GetAssetSizeBytes(), int(event.GetTaskRevision())); err != nil {
						logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[PREFETCH] job asset evidence write job=%s task=%s asset=%s worker=%s: %v", event.GetJobId(), event.GetTaskId(), event.GetAssetId(), workerID, err)
					}
				}
			}
			h.markPreparedAsset(workerID, &preparedAssetEvidence{
				TaskID:       event.GetTaskId(),
				TaskRevision: int(event.GetTaskRevision()),
				AssetID:      event.GetAssetId(),
				SHA256:       event.GetAssetSha256(),
				SizeBytes:    event.GetAssetSizeBytes(),
			}, event.GetReservationId())

			// Correctness evidence must become visible to placement immediately.
			// Do not serialize it behind one SQLite job_events write per asset;
			// the following aggregate marker preserves the operator timeline with
			// a single durable row per prepared job.
			return
		}
	}
	jobID := event.GetJobId()
	if jobID == "" {
		// Lifecycle events without a job ID (e.g. plan-scoped events that
		// were not yet per-job) cannot be attributed to a specific job.
		// Skip journal persistence for those.
		return
	}
	if h.dbStore == nil {
		return
	}
	extra := map[string]interface{}{
		"worker_id":    workerID,
		"task_id":      event.GetTaskId(),
		"plan_id":      event.GetPlanId(),
		"plan_version": event.GetPlanVersion(),
	}
	if event.GetReservationId() != "" {
		extra["reservation_id"] = event.GetReservationId()
	}
	if event.GetDistance() > 0 {
		extra["distance"] = event.GetDistance()
	}
	if event.GetAssetId() != "" {
		extra["asset_id"] = event.GetAssetId()
	}
	if event.GetAssetSha256() != "" {
		extra["asset_sha256"] = event.GetAssetSha256()
	}
	if event.GetAssetSizeBytes() > 0 {
		extra["asset_size_bytes"] = event.GetAssetSizeBytes()
	}
	if event.GetLocalPath() != "" {
		extra["local_path"] = event.GetLocalPath()
	}
	if event.GetAssetKey() != "" {
		extra["asset_key"] = event.GetAssetKey()
	}
	if event.GetOrigin() != "" {
		extra["origin"] = event.GetOrigin()
	}
	if event.GetErrorReason() != "" {
		extra["error_reason"] = event.GetErrorReason()
	}
	if event.GetCacheHit() {
		extra["cache_hit"] = true
	}
	if event.GetDownloadStartedAt() != nil {
		extra["download_started_at"] = event.GetDownloadStartedAt().AsTime().UTC()
	}
	if event.GetAssetReadyAt() != nil {
		extra["asset_ready_at"] = event.GetAssetReadyAt().AsTime().UTC()
	}
	if event.GetJobStartedAt() != nil {
		extra["job_started_at"] = event.GetJobStartedAt().AsTime().UTC()
	}
	if event.GetPrefetchReadyLeadMs() != 0 {
		extra["prefetch_ready_lead_ms"] = event.GetPrefetchReadyLeadMs()
	}
	if err := h.dbStore.LogJobEvent(jobID, "prefetch."+event.GetEventType(), extra); err != nil {
		logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[GRPC] failed to persist prefetch event %s for job=%s: %v", event.GetEventType(), jobID, err)
	}
	h.reconcileTerminalPrefetchFailure(context.Background(), jobID)
}

func (h *Handler) handleAssetPrewarmResult(workerID string, event *pb.PrefetchLifecycleEvent) {
	if event.GetWorkerId() != workerID || strings.TrimSpace(event.GetRequestId()) == "" || event.GetAssetSha256() == "" || event.GetAssetSizeBytes() <= 0 {
		logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[PREWARM] result rejected request=%s worker=%s: incomplete immutable asset identity", event.GetRequestId(), workerID)
		return
	}
	switch event.GetEventType() {
	case "asset_prewarm_started":
		h.persistAssetPrewarmEvent(workerID, event)
	case "asset_prewarm_ready":
		if h.dbStore != nil && event.GetAssetId() != "" && event.GetAssetRevision() != "" && event.GetAssetKind() != "" {
			metadata, _ := json.Marshal(map[string]interface{}{
				"format": event.GetMediaFormat(), "codec": event.GetMediaCodec(), "audio_codec": event.GetMediaAudioCodec(),
				"audio_sample_rate_hz": event.GetMediaAudioSampleRateHz(), "audio_channels": event.GetMediaAudioChannels(),
				"audio_track_count": event.GetMediaAudioTrackCount(),
				"duration_us":       event.GetMediaDurationUs(), "width": event.GetMediaWidth(), "height": event.GetMediaHeight(),
				"has_audio": event.GetMediaHasAudio(), "has_video": event.GetMediaHasVideo(),
			})
			if err := h.dbStore.RecordWorkerAssetMediaEvidence(context.Background(), store.WorkerAssetMediaEvidence{
				AssetID: event.GetAssetId(), WorkerID: workerID, SHA256: event.GetAssetSha256(), SizeBytes: event.GetAssetSizeBytes(),
				AssetRevision: event.GetAssetRevision(), Kind: event.GetAssetKind(), DurationUS: event.GetMediaDurationUs(),
				MetadataJSON: string(metadata), Format: event.GetMediaFormat(), Codec: event.GetMediaCodec(), AudioCodec: event.GetMediaAudioCodec(),
				Width: int(event.GetMediaWidth()), Height: int(event.GetMediaHeight()), HasAudio: event.GetMediaHasAudio(),
				AudioSampleRateHz: int(event.GetMediaAudioSampleRateHz()), AudioChannels: int(event.GetMediaAudioChannels()), AudioTrackCount: int(event.GetMediaAudioTrackCount()),
				HasVideo: event.GetMediaHasVideo(), MetadataVerified: event.GetMediaMetadataVerified(), ProbeStatus: event.GetMediaVerificationStatus(),
			}); err != nil {
				logGRPCf(context.Background(), logging.LevelError, logging.CodeGRPCPrefetchFailed, "[PREWARM] media evidence rejected request=%s worker=%s asset=%s: %v", event.GetRequestId(), workerID, event.GetAssetId(), err)
				return
			}
		} else {
			logGRPCf(context.Background(), logging.LevelError, logging.CodeGRPCPrefetchFailed, "[PREWARM] media evidence missing request=%s worker=%s sha256=%s", event.GetRequestId(), workerID, event.GetAssetSha256())
			return
		}
		h.persistAssetPrewarmEvent(workerID, event)
		logGRPCf(context.Background(), logging.LevelInfo, logging.CodeGRPCPrefetchFailed, "[PREWARM] bytes and media verified request=%s worker=%s sha256=%s size_bytes=%d", event.GetRequestId(), workerID, event.GetAssetSha256(), event.GetAssetSizeBytes())
	case "asset_prewarm_failed":
		h.persistAssetPrewarmEvent(workerID, event)
		logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[PREWARM] bytes failed request=%s worker=%s sha256=%s reason=%q", event.GetRequestId(), workerID, event.GetAssetSha256(), event.GetErrorReason())
	case "asset_prewarm_certified":
		if h.assetService == nil {
			logGRPCf(context.Background(), logging.LevelError, logging.CodeGRPCPrefetchFailed, "[PREWARM] certificate rejected request=%s worker=%s: asset service is not wired", event.GetRequestId(), workerID)
			return
		}
		var certificate contract.VideoSourceCertificateV1
		if err := json.Unmarshal([]byte(event.GetCertificateJson()), &certificate); err != nil || certificate.Validate() != nil || certificate.SHA256 != strings.ToLower(event.GetAssetSha256()) || certificate.SizeBytes != event.GetAssetSizeBytes() {
			logGRPCf(context.Background(), logging.LevelError, logging.CodeGRPCPrefetchFailed, "[PREWARM] certificate rejected request=%s worker=%s sha256=%s: invalid evidence", event.GetRequestId(), workerID, event.GetAssetSha256())
			return
		}
		if err := h.assetService.RegisterVideoSourceCertificate(context.Background(), certificate); err != nil {
			logGRPCf(context.Background(), logging.LevelError, logging.CodeGRPCPrefetchFailed, "[PREWARM] certificate persistence failed request=%s worker=%s sha256=%s: %v", event.GetRequestId(), workerID, event.GetAssetSha256(), err)
			return
		}
		h.persistAssetPrewarmEvent(workerID, event)
		logGRPCf(context.Background(), logging.LevelInfo, logging.CodeGRPCPrefetchFailed, "[PREWARM] video source certified request=%s worker=%s sha256=%s revision=%s", event.GetRequestId(), workerID, certificate.SHA256, certificate.PreparationRevision)
	default:
		logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[PREWARM] unknown result request=%s worker=%s type=%s", event.GetRequestId(), workerID, event.GetEventType())
	}
}

func (h *Handler) persistAssetPrewarmEvent(workerID string, event *pb.PrefetchLifecycleEvent) {
	if h == nil || h.dbStore == nil || event == nil {
		return
	}
	if err := h.dbStore.ApplyAssetPrewarmEvent(context.Background(), workerID, event.GetRequestId(), strings.ToLower(event.GetAssetSha256()), event.GetAssetSizeBytes(), event.GetEventType()); err != nil {
		logGRPCf(context.Background(), logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[PREWARM] failed to persist result request=%s worker=%s: %v", event.GetRequestId(), workerID, err)
	}
}

func (h *Handler) reconcileTerminalPrefetchFailure(ctx context.Context, jobID string) {
	if h == nil || h.taskRepo == nil || strings.TrimSpace(jobID) == "" {
		return
	}
	reconciler, ok := h.taskRepo.(interface {
		ReconcileTerminalPrefetchFailure(context.Context, string) (bool, string, error)
	})
	if !ok {
		return
	}
	failed, message, err := reconciler.ReconcileTerminalPrefetchFailure(ctx, jobID)
	if err != nil {
		logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[PREFETCH] terminal reconcile job=%s: %v", jobID, err)
		return
	}
	if !failed {
		return
	}
	logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPrefetchFailed, "[PREFETCH] job failed after all asset transfers settled job=%s detail=%s", jobID, message)
}

func prefetchEventShouldWakePlacement(event *pb.PrefetchLifecycleEvent) bool {
	if event == nil {
		return false
	}
	switch event.GetEventType() {
	case "prefetch_preparation_waiting", "asset_failed", "asset_metadata_failed", "prejob_prepare_failed":
		return true
	case "prefetch_prepared":
		// The aggregate marker follows all per-asset evidence and has no asset
		// identity. Per-asset PREPARED messages must not trigger extra placement
		// passes while the worker is still warming the remaining assets.
		return event.GetReservationId() != "" && event.GetAssetId() == "" && event.GetAssetKey() == "" && event.GetAssetSha256() == ""
	default:
		return false
	}
}

func (h *Handler) recordPrefetchTelemetry(workerID string, event *pb.PrefetchLifecycleEvent) {
	if h == nil || h.prefetchTelemetry == nil || event == nil {
		return
	}
	switch event.GetEventType() {
	case "future_plan_received":
		h.prefetchTelemetry.RecordPrefetchJob(workerID, "received")
	case "future_plan_applied":
		h.prefetchTelemetry.RecordPrefetchJob(workerID, "applied")
	case "prejob_prepare_failed", "prefetch_failed", "prefetch_error":
		h.prefetchTelemetry.RecordPrefetchFailure(workerID, classifyPrefetchFailure(event.GetErrorReason()))
	}
	if event.GetEventType() != "prefetch_prepared" || event.GetAssetId() == "" && event.GetAssetKey() == "" {
		return
	}
	result := "miss"
	if event.GetCacheHit() {
		result = "hit"
	}
	h.prefetchTelemetry.RecordPrefetchAsset(workerID, event.GetOrigin(), result, event.GetAssetSizeBytes())
	if start, ready := event.GetDownloadStartedAt(), event.GetAssetReadyAt(); start != nil && ready != nil {
		duration := ready.AsTime().Sub(start.AsTime())
		if duration > 0 {
			h.prefetchTelemetry.RecordPrefetchDuration(workerID, duration)
		}
	}
}

// classifyPrefetchFailure maps a free-form worker error string onto the
// closed reason vocabulary exposed by velox_prefetch_failures_total
// (see metrics.boundedPrefetchFailureReason). The `not_found` class
// comes FIRST: a missing cached asset surfaces as "open <path>: no such
// file or directory" and must not fall through to `unknown` (or be
// swallowed by an over-broad "cache" substring match) — that was
// hiding the most frequent blocking failure.
func classifyPrefetchFailure(reason string) string {
	s := strings.ToLower(strings.TrimSpace(reason))
	switch {
	case strings.Contains(s, "no such file") || strings.Contains(s, "not found") ||
		strings.Contains(s, "not_found") || strings.Contains(s, "enoent") ||
		strings.Contains(s, "missing"):
		return "not_found"
	case strings.Contains(s, "lease") || strings.Contains(s, "reservation"):
		return "lease"
	case strings.Contains(s, "cache") || strings.Contains(s, "hash"):
		return "cache"
	case strings.Contains(s, "download") || strings.Contains(s, "drive") || strings.Contains(s, "http"):
		return "download"
	case strings.Contains(s, "plan") || strings.Contains(s, "manifest"):
		return "plan"
	case strings.Contains(s, "protocol") || strings.Contains(s, "worker"):
		return "protocol"
	default:
		return "unknown"
	}
}
