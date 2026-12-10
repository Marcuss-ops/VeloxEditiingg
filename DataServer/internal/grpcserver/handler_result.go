// Package grpcserver / handler_result.go
//
// TaskResult handler, sliced out of handler_jobs.go so each
// task-lifecycle message type owns a file.
package grpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"velox-server/internal/completion"
	"velox-server/internal/ingest"
	"velox-server/internal/logging"
	"velox-server/internal/taskattempts"
	"velox-server/internal/taskgraph"
	"velox-server/internal/telemetry"
	"velox-shared/contract"
	"velox-shared/controltransport"
	pb "velox-shared/controltransport/pb"
	"velox-shared/identity"

	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// handleTaskResult processes typed TaskResult — feat/task-report-ingestion.
//
// PR-29 (`feat/task-report-ingestion`): the handler is now a thin relay
// to TaskReportIngestionService.Ingest, which centralizes the audit-cloused
// sequence:
//
//  1. atomic Task + Attempt close (TransitionTaskToTerminalAtomic)
//  2. worker-declared output_artifacts registration (with idempotent
//     skip on duplicate (task_id, artifact_id))
//  3. Job roll-up to AWAITING_ARTIFACT (all sibling tasks SUCCEEDED) or
//     FAILED (any sibling task FAILED) when the roll-up condition holds
//
// The handler pre-validates the identity tuple (presence of task_id,
// attempt_id, lease_id) before delegating. A nil ingestionSvc is treated
// as a misconfiguration and surfaces as a structured error log rather
// than a silent no-op — better to fail loud than to leak TaskResults
// without ever closing the Attempt.
//
//nolint:funlen // Identity validation, durable ingest, and ACK form one protocol lifecycle.
func (h *Handler) handleTaskResult(workerID string, tr *pb.TaskResult, sess *workerSession, envelopeSentAt time.Time) {
	protocolStartedAt := time.Now()
	taskID := tr.GetTaskId()
	jobID := tr.GetJobId()
	attemptID := tr.GetAttemptId()
	leaseID := tr.GetLeaseId()
	attemptNumber := tr.GetAttemptNumber()
	revision := tr.GetRevision()

	if taskID == "" || jobID == "" || attemptID == "" || leaseID == "" || attemptNumber <= 0 {
		logGRPCf(ctxForTaskSession(sess), logging.LevelWarn, logging.CodeGRPCTaskResultRejected, "[GRPC] TaskResult from worker %s refused — incomplete identity (task=%q job=%q attempt=%q lease=%q attempt_num=%d rev=%d)", workerID, taskID, jobID, attemptID, leaseID, attemptNumber, revision)
		return
	}

	logGRPCf(ctxForTaskSession(sess), logging.LevelInfo, logging.CodeGRPCTaskResult, "[GRPC] Worker %s reported task %s (attempt %s): status=%s code=%q detail=%q, %d output artifacts", workerID, taskID, attemptID, tr.GetStatus(), tr.GetErrorCode(), tr.GetErrorDetail(), len(tr.GetOutputArtifacts()))
	logArtifactProtocol("TASK_RESULT_RECEIVED", protocolStartedAt, map[string]interface{}{
		"worker_id": workerID, "job_id": jobID, "task_id": taskID, "attempt_id": attemptID,
		"lease_id": leaseID, "status": tr.GetStatus(), "report_hash": tr.GetReportHash(),
		"artifact_count": len(tr.GetOutputArtifacts()),
	})

	if h.ingestionSvc == nil {
		logGRPCf(ctxForTaskSession(sess), logging.LevelWarn, logging.CodeGRPCTaskResultRejected, "[GRPC] TaskResult from worker %s REJECTED — ingestionSvc not wired (boot misconfig)", workerID)
		return
	}

	// Resolve executor fields from the master-owned task row when it is
	// available. The ingestion service remains the authoritative identity
	// gate and repeats the task/attempt lookup before persistence; keeping
	// this lookup best-effort preserves compatibility with lightweight
	// handler callers while ensuring worker echoes are never trusted.
	var canonicalExecutorID string
	var canonicalExecutorVersion int
	if h.taskRepo != nil {
		if canonicalTask, taskErr := h.taskRepo.Get(context.Background(), taskID); taskErr == nil && canonicalTask != nil && canonicalTask.ID == taskID {
			canonicalExecutorID = canonicalTask.ExecutorID
			canonicalExecutorVersion = canonicalTask.ExecutorVersion
		}
	}
	if strings.EqualFold(tr.GetStatus(), "failed") {
		category, diagnosis, action, audioDuration := renderFailureDiagnosis(tr.GetErrorDetail())
		logGRPCf(ctxForTaskSession(sess), logging.LevelError, logging.CodeGRPCTaskResultFailed,
			"[RENDER_FAILURE_DIAGNOSTIC] job_id=%s task_id=%s attempt_id=%s worker_id=%s executor=%s error_code=%s category=%s audio_duration_seconds=%s diagnosis=%q action=%q",
			jobID, taskID, attemptID, workerID, canonicalExecutorID, tr.GetErrorCode(),
			category, audioDuration, diagnosis, action)
	}

	declared := declaredArtifactsFromProto(tr.GetOutputArtifacts())

	// Scorecard v1 / F1 — typed execution-metrics hoisting. Build the
	// 3 typed Go structs from the wire payload (see handler_jobs_metrics.go
	// for derivation rules + logs). They flow through IngestCommand to
	// IngestTaskResult, which persists them under the per-task mutex
	// immediately after the atomic close-write.
	typedMetrics := executionMetricsToAttemptMetrics(attemptID, tr.GetExecutionMetrics())
	if tr.GetStatus() == "failed" && canonicalExecutorID == contract.VideoPrepareWindowExecutorID && tr.GetErrorCode() == contract.VideoPrepareWindowRetryableErrorCode {
		typedMetrics.ErrorRetryable = true
	}
	typedCache := deriveCacheStats(attemptID, typedMetrics, tr.GetExecutionMetrics())
	typedCost := executionMetricsToCostBasis(attemptID, tr.GetExecutionMetrics(), h.costFactors)
	segmentTimings := segmentTimingsFromProto(attemptID, taskID, jobID, workerID, tr.GetSegmentTimings())
	typedMetrics.SegmentCount = len(segmentTimings)
	applySegmentMetrics(&typedMetrics, segmentTimings)
	for _, segment := range segmentTimings {
		if segment.Status == "ok" || segment.Status == "succeeded" {
			typedMetrics.CompletedSegments++
		}
	}
	seenScenes := make(map[string]struct{}, len(segmentTimings))
	for _, segment := range segmentTimings {
		if segment.SceneID != "" {
			seenScenes[segment.SceneID] = struct{}{}
		}
	}
	typedMetrics.SceneCount = len(seenScenes)
	// Consistency check: verify the worker's declared scene count matches
	// the Master's observed count from segment timings. A mismatch indicates
	// the worker's timer didn't capture all scenes or the RenderPlan
	// Timeline length diverged from actual segment execution.
	if declaredSceneCount := tr.GetExecutionMetrics().GetSceneCount(); declaredSceneCount > 0 && int(declaredSceneCount) != len(seenScenes) {
		logGRPCf(ctxForTaskSession(sess), logging.LevelWarn, logging.CodeGRPCTaskResult,
			"[SCENE_COUNT] worker declared %d scenes but master observed %d from segment_timings for task=%s attempt=%s",
			declaredSceneCount, len(seenScenes), taskID, attemptID)
	}
	phaseTimings := phaseTimingsFromProto(attemptID, taskID, jobID, workerID, canonicalExecutorID, canonicalExecutorVersion, tr.GetPhaseTimings())
	partialPhaseTimings := partialPhaseTimingsFromProto(attemptID, taskID, jobID, workerID, canonicalExecutorID, canonicalExecutorVersion, tr.GetPartialPhaseMetrics())

	// Scorecard v2 / Step 15: start an "ingest_result" span.
	// Scorecard v2 / Step 15c: use session.ctx (derived from stream.Context())
	// so the span inherits the parent trace context from the worker.
	gRPCctx := context.Background()
	if sess != nil && sess.ctx != nil {
		gRPCctx = sess.ctx
	}
	ctx, span := telemetry.StartSpan(gRPCctx, "ingest_result",
		attribute.String("velox.task_id", taskID),
		attribute.String("velox.worker_id", workerID),
		attribute.String("velox.attempt_id", attemptID),
	)
	defer span.End()

	// Populate trace context from the current span so downstream
	// persistence paths (IngestTaskResultAtomic) can stamp it on
	// the attempt row.
	traceID := telemetry.TraceIDFromContext(ctx)
	spanID := telemetry.SpanIDFromContext(ctx)

	// PR-2 / attempt_number wire-strict-compare — now sourced directly
	// from the proto (no longer resolved via a canonical lookup because
	// the worker sends the canonical attempt_number on the wire). The
	// revision is also consumed from the proto for CAS validation.
	//
	// A zero attempt_number (legacy worker) is rejected at the
	// field-presence check above; a non-zero value that mismatches the
	// canonical row triggers ErrIdentityMismatch in the ingestion
	// service's ValidateIdentityTuple.

	// Version correlation (Step 4 / Velox Metrics Center): read the
	// worker's software versions from the session (stored on last
	// heartbeat) and pass them through so IngestTaskResultAtomic can
	// stamp them on the task_attempts row.
	var gitSHA, workerVer, engineVer, ffmpegVer string
	if sess != nil {
		if v, ok := sess.gitSHA.Load().(string); ok {
			gitSHA = v
		}
		if v, ok := sess.workerVersion.Load().(string); ok {
			workerVer = v
		}
		if v, ok := sess.engineVersion.Load().(string); ok {
			engineVer = v
		}
		if v, ok := sess.ffmpegVersion.Load().(string); ok {
			ffmpegVer = v
		}
	}

	// Serialize the complete TaskResult protobuf to JSON so the master can
	// store the exact worker report for audit, replay, and forward-compatible
	// metric extraction. If the proto cannot be serialized, reject the
	// report: the raw payload is a required part of the audit trail.
	rawJSON, mErr := protojson.Marshal(tr)
	if mErr != nil {
		logGRPCf(ctx, logging.LevelError, logging.CodeGRPCTaskResultFailed, "[GRPC] Failed to marshal TaskResult to JSON for task=%s attempt=%s: %v", taskID, attemptID, mErr)
		return
	}
	rawReportJSON := string(rawJSON)
	receivedAt := time.Now().UTC()

	res, err := h.ingestionSvc.IngestTaskResult(ctx, ingest.IngestCommand{
		TaskID:                 taskID,
		AttemptID:              attemptID,
		AttemptNumber:          attemptNumber,
		LeaseID:                leaseID,
		WorkerID:               workerID,
		JobID:                  jobID,
		ExecutorID:             canonicalExecutorID,
		ExecutorVersion:        canonicalExecutorVersion,
		Status:                 tr.GetStatus(),
		ErrorCode:              tr.GetErrorCode(),
		ErrorDetail:            tr.GetErrorDetail(),
		OutputArtifacts:        declared,
		TypedMetrics:           typedMetrics,
		CacheStats:             typedCache,
		CostBasis:              typedCost,
		SegmentTimings:         segmentTimings,
		PartialPhaseMetrics:    partialPhaseTimings,
		PhaseTimings:           phaseTimings,
		GitSHA:                 gitSHA,
		WorkerVersion:          workerVer,
		EngineVersion:          engineVer,
		FFmpegVersion:          ffmpegVer,
		TraceID:                traceID,
		SpanID:                 spanID,
		RawReportJSON:          rawReportJSON,
		RawReportReceivedAt:    receivedAt,
		ReportSchemaVersion:    tr.GetReportSchemaVersion(),
		ReportVersion:          tr.GetReportVersion(),
		ReportHash:             tr.GetReportHash(),
		TelemetrySchemaVersion: tr.GetTelemetrySchemaVersion(),
		EnvelopeSentAt:         envelopeSentAt,
	})

	// Build and send the TaskResultAck. We ACK both successful ingests
	// and immutable-report conflicts so the worker can stop retrying.
	// Internal errors (DB failures, identity mismatch, etc.) do NOT get
	// an ACK, letting the worker retry.
	ackError := ""
	if err != nil {
		if errors.Is(err, taskattempts.ErrReportConflict) {
			ackError = "report_conflict"
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCTaskResultRejected, "[GRPC] TaskResult conflict for task=%s attempt=%s: %v", taskID, attemptID, err)
		} else {
			logGRPCf(ctx, logging.LevelError, logging.CodeGRPCTaskResultFailed, "[GRPC] TaskResult ingest for task=%s attempt=%s FAILED: %v", taskID, attemptID, err)
			return
		}
	} else {
		// The attempt is closed and its slots are free. A prior capacity_full
		// rejection must not keep suppressing offers to this worker for the
		// rest of its 30s window after the work actually finished.
		sess.clearCapacityCooldown()
		if strings.EqualFold(tr.GetStatus(), "succeeded") && canonicalExecutorID == contract.VideoPrepareWindowExecutorID {
			if err := h.commitPreparedWindowResult(ctx, workerID, jobID, taskID, attemptID, leaseID, int(revision), segmentTimings); err != nil {
				if !isStalePreparationFence(err) {
					logGRPCf(ctx, logging.LevelError, logging.CodeGRPCTaskResultFailed, "[GRPC] prepared-window completion commit failed task=%s attempt=%s: %v", taskID, attemptID, err)
					return
				}
				// The task was reassigned or cancelled while this attempt was
				// in flight, so the registry will never accept the result.
				// ACK it below (as for report conflicts): without the ACK the
				// worker replays the same stale completion forever.
				ackError = "stale_preparation_fence"
				logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCTaskResultRejected, "[GRPC] stale prepared-window result for task=%s attempt=%s; acked to stop replay", taskID, attemptID)
			}
		} else if strings.EqualFold(tr.GetStatus(), "succeeded") && canonicalExecutorID == contract.VideoSourceCertificationExecutorID {
			if err := h.commitVideoSourceCertificateResult(ctx, workerID, jobID, taskID, attemptID, leaseID, int(revision), segmentTimings); err != nil {
				if !isStalePreparationFence(err) {
					logGRPCf(ctx, logging.LevelError, logging.CodeGRPCTaskResultFailed, "[GRPC] source-certificate completion commit failed task=%s attempt=%s: %v", taskID, attemptID, err)
					return
				}
				ackError = "stale_source_certificate_fence"
				logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCTaskResultRejected, "[GRPC] stale source-certificate result for task=%s attempt=%s; acked to stop replay", taskID, attemptID)
			}
		}
		logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCTaskResult, "[GRPC] TaskResult ingest for task=%s done: closed=%v artNew=%d artSkip=%d jobXn=%v jobStatus=%q", taskID, res.AttemptClosed, res.ArtifactsNew, res.ArtifactsSkips, res.JobTransitioned, res.JobNewStatus)
		logArtifactProtocol("TASK_RESULT_INGESTED", protocolStartedAt, map[string]interface{}{
			"worker_id": workerID, "job_id": jobID, "task_id": taskID, "attempt_id": attemptID,
			"lease_id": leaseID, "status": tr.GetStatus(), "report_hash": tr.GetReportHash(),
			"artifact_count": len(tr.GetOutputArtifacts()), "attempt_closed": res.AttemptClosed,
		})
		// worker_task_runtime is a volatile projection. The canonical
		// TaskResult ingest has now closed this attempt, so remove the row
		// immediately instead of waiting for a subsequent heartbeat. This
		// also prevents a final heartbeat race from leaving a stale runtime.
		if h.dbStore != nil {
			if err := h.dbStore.DeleteWorkerTaskRuntime(taskID, attemptID); err != nil {
				logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCTaskResultFailed, "[GRPC] failed to remove worker runtime task=%s attempt=%s: %v", taskID, attemptID, err)
			}
		}
	}

	if sess != nil && sess.sendCh != nil {
		ackEnv := &pb.MasterToWorkerEnvelope{
			MessageId:       fmt.Sprintf("taskresultack-%s-%s-%d", workerID, taskID, time.Now().UnixNano()),
			WorkerId:        workerID,
			SentAt:          timestamppb.Now(),
			ProtocolVersion: controltransport.ProtocolVersionCurrent,
			Msg: &pb.MasterToWorkerEnvelope_TaskResultAck{
				TaskResultAck: &pb.TaskResultAck{
					TaskId:    taskID,
					JobId:     jobID,
					AttemptId: attemptID,
					Error:     ackError,
				},
			},
		}
		if !safeSend(sess.sendCh, &outboundMessage{Envelope: ackEnv}) {
			logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCTaskResultFailed, "[GRPC] sendCh full/closed for TaskResultAck to worker %s", workerID)
			logArtifactProtocol("TASK_RESULT_ACK_SEND_FAILED", protocolStartedAt, map[string]interface{}{
				"worker_id": workerID, "job_id": jobID, "task_id": taskID, "attempt_id": attemptID,
				"lease_id": leaseID, "error": "send channel unavailable",
			})
			return
		}
		logArtifactProtocol("TASK_RESULT_ACK_SENT", protocolStartedAt, map[string]interface{}{
			"worker_id": workerID, "job_id": jobID, "task_id": taskID, "attempt_id": attemptID,
			"lease_id": leaseID, "ack_error": ackError,
		})
	}
}

func (h *Handler) commitVideoSourceCertificateResult(ctx context.Context, workerID, jobID, taskID, attemptID, leaseID string, revision int, segments []taskattempts.SegmentTiming) error {
	specStore, ok := h.taskRepo.(taskgraph.TaskSpecStore)
	if !ok {
		return fmt.Errorf("canonical task spec reader is not configured")
	}
	canonicalTask, err := h.taskRepo.Get(ctx, taskID)
	if err != nil || canonicalTask == nil || canonicalTask.ID != taskID || canonicalTask.JobID != jobID || canonicalTask.AttemptID != attemptID || canonicalTask.WorkerID != workerID || canonicalTask.LeaseID != leaseID {
		return errStalePreparationFence
	}
	revision = canonicalTask.Revision
	payload, err := specStore.GetTaskSpecPayload(ctx, taskID)
	if err != nil {
		return fmt.Errorf("read canonical source-certificate task spec: %w", err)
	}
	rawRequest, ok := payload[contract.VideoSourceCertificationPayloadKey]
	if !ok {
		return fmt.Errorf("canonical task has no video_source_certification request")
	}
	encodedRequest, err := json.Marshal(rawRequest)
	if err != nil {
		return err
	}
	var request contract.VideoSourceCertificationV1
	if err := json.Unmarshal(encodedRequest, &request); err != nil {
		return fmt.Errorf("decode canonical source-certificate request: %w", err)
	}
	if err := request.Validate(); err != nil {
		return err
	}
	var certificate contract.VideoSourceCertificateV1
	found := false
	for _, segment := range segments {
		if segment.SourceType != contract.VideoSourceCertificationExecutorID || segment.Status != "succeeded" || segment.MetadataJSON == "" {
			continue
		}
		if err := json.Unmarshal([]byte(segment.MetadataJSON), &certificate); err != nil {
			return fmt.Errorf("decode source-certificate result: %w", err)
		}
		found = true
		break
	}
	if !found {
		return fmt.Errorf("source-certificate task result is missing certificate evidence")
	}
	if err := certificate.Validate(); err != nil || certificate.SizeBytes != request.Source.SizeBytes || certificate.ProfileID != request.OutputProfileID || certificate.PreparationRevision != request.OutputProfileRevision || (request.Source.SHA256 != "" && certificate.SHA256 != request.Source.SHA256) {
		return fmt.Errorf("source certificate does not match canonical request")
	}
	coordinator, ok := h.completionCoord.(completion.SourceCertificateCoordinator)
	if !ok {
		return fmt.Errorf("source-certificate completion is not wired")
	}
	certificateJSON, err := json.Marshal(certificate)
	if err != nil {
		return fmt.Errorf("encode source-certificate result: %w", err)
	}
	_, err = coordinator.CommitSourceCertificate(ctx, completion.SourceCertificateCommitCommand{
		Fence: completion.FenceTuple{TaskID: taskID, AttemptID: attemptID, WorkerID: identity.ParseWorkerID(workerID), LeaseID: leaseID, Revision: revision},
		JobID: jobID, CertificateJSON: string(certificateJSON),
	})
	return err
}

// errStalePreparationFence marks a prepared-window result whose task attempt
// has already been reassigned or cancelled. Retrying cannot succeed, so the
// handler ACKs it instead of letting the worker replay it forever.
var errStalePreparationFence = errors.New("current task fence no longer matches this preparation attempt")

func isStalePreparationFence(err error) bool { return errors.Is(err, errStalePreparationFence) }

func (h *Handler) commitPreparedWindowResult(ctx context.Context, workerID, jobID, taskID, attemptID, leaseID string, revision int, segments []taskattempts.SegmentTiming) error {
	if h.completionCoord == nil {
		return fmt.Errorf("completion coordinator is not configured")
	}
	specStore, ok := h.taskRepo.(taskgraph.TaskSpecStore)
	if !ok {
		return fmt.Errorf("canonical task spec reader is not configured")
	}
	canonicalTask, err := h.taskRepo.Get(ctx, taskID)
	if err != nil || canonicalTask == nil || canonicalTask.ID != taskID || canonicalTask.JobID != jobID || canonicalTask.AttemptID != attemptID || canonicalTask.WorkerID != workerID || canonicalTask.LeaseID != leaseID {
		return errStalePreparationFence
	}
	// Ingestion validates the worker's revision against the leased attempt.
	// Use the Master row's current revision for the completion transaction:
	// task claim may advance it before the persisted report is received.
	revision = canonicalTask.Revision
	payload, err := specStore.GetTaskSpecPayload(ctx, taskID)
	if err != nil {
		return fmt.Errorf("read canonical task spec: %w", err)
	}
	rawRequest, ok := payload[contract.VideoPrepareWindowPayloadKey]
	if !ok {
		return fmt.Errorf("canonical task has no video_prepare_window request")
	}
	encoded, err := json.Marshal(rawRequest)
	if err != nil {
		return err
	}
	var request contract.VideoPrepareWindowV1
	if err := json.Unmarshal(encoded, &request); err != nil {
		return fmt.Errorf("decode canonical preparation request: %w", err)
	}
	var assetID string
	var cert contract.VideoPrepareWindowCertificateV1
	for _, segment := range segments {
		if segment.SourceType != contract.VideoPrepareWindowExecutorID || segment.MetadataJSON == "" {
			continue
		}
		var metadata struct {
			AssetID     string                                   `json:"registered_asset_id"`
			Certificate contract.VideoPrepareWindowCertificateV1 `json:"window_certificate"`
		}
		if json.Unmarshal([]byte(segment.MetadataJSON), &metadata) == nil && metadata.AssetID != "" && metadata.Certificate.OutputSHA256 != "" {
			assetID, cert = metadata.AssetID, metadata.Certificate
			break
		}
		// Current workers serialize the certificate at the metadata root.
		var root map[string]json.RawMessage
		if json.Unmarshal([]byte(segment.MetadataJSON), &root) == nil {
			if raw := root["registered_asset_id"]; len(raw) > 0 {
				_ = json.Unmarshal(raw, &assetID)
			}
			if json.Unmarshal([]byte(segment.MetadataJSON), &cert) == nil && assetID != "" {
				break
			}
		}
	}
	if assetID == "" {
		return fmt.Errorf("registered prepared-window asset evidence is missing")
	}
	if request.SourceIdentityDiscovery {
		if cert.SourceSHA256 == "" {
			return fmt.Errorf("discovery certificate has no source sha256")
		}
		request.Source.SHA256 = cert.SourceSHA256
		request.SourceIdentityDiscovery = false
	}
	if err := cert.ValidateFor(request); err != nil {
		return fmt.Errorf("prepared-window certificate does not match canonical request: %w", err)
	}
	sourceCertificateJSON := ""
	if cert.SourceCertificate != nil {
		if err := cert.SourceCertificate.Validate(); err != nil {
			return fmt.Errorf("source certificate is invalid: %w", err)
		}
		encodedSourceCertificate, marshalErr := json.Marshal(cert.SourceCertificate)
		if marshalErr != nil {
			return fmt.Errorf("encode source certificate: %w", marshalErr)
		}
		sourceCertificateJSON = string(encodedSourceCertificate)
	}
	identityHash, err := contract.VideoPrepareWindowCacheIdentity(request)
	if err != nil {
		return err
	}
	preparedCoordinator, ok := h.completionCoord.(completion.PreparedWindowCoordinator)
	if !ok {
		return fmt.Errorf("prepared-window completion is not wired")
	}
	_, err = preparedCoordinator.CommitPreparedWindow(ctx, completion.PreparedWindowCommitCommand{
		Fence: completion.FenceTuple{TaskID: taskID, AttemptID: attemptID, WorkerID: identity.ParseWorkerID(workerID), LeaseID: leaseID, Revision: revision},
		JobID: jobID, Identity: identityHash, AssetID: assetID, SHA256: cert.OutputSHA256, SizeBytes: cert.OutputSizeBytes, ExtradataSHA256: cert.OutputEvidence.ExtradataSHA256,
		SourceCertificateJSON: string(sourceCertificateJSON),
	})
	return err
}

func declaredArtifactsFromProto(items []*structpb.Struct) []ingest.DeclaredArtifact {
	declared := make([]ingest.DeclaredArtifact, 0, len(items))
	for _, item := range items {
		m := item.AsMap()
		artID, _ := m["artifact_id"].(string)
		if artID == "" {
			continue
		}
		artType, _ := m["artifact_type"].(string)
		path, _ := m["artifact_path"].(string)
		var size int64
		if v, ok := m["size_bytes"].(float64); ok {
			size = int64(v)
		} else if v, ok := m["artifact_size"].(float64); ok {
			size = int64(v)
		}
		sha, _ := m["sha256"].(string)
		declared = append(declared, ingest.DeclaredArtifact{
			ArtifactID: artID, ArtifactType: artType, Path: path,
			Size: size, SHA256: sha, Metadata: m,
		})
	}
	return declared
}
