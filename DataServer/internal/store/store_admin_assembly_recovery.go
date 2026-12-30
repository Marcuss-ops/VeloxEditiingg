package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"velox-server/internal/audittrail"
	"velox-server/internal/jobs"
	"velox-server/internal/statemachine"
	"velox-server/internal/taskgraph"
	"velox-shared/contract"
	"velox-shared/taskcontract"
)

var (
	ErrAdminAssemblyRecoveryNotEligible = errors.New("admin assembly recovery is not eligible")
	ErrAdminAssemblyRecoveryConflict    = errors.New("admin assembly recovery request conflicts with prior request")
)

const maxAdminAssemblyRecoveryAttempts = 3

type AdminAssemblyRecoveryRequest struct {
	JobID            string
	RequestID        string
	ExpectedRevision int
	ActorID          string
	Reason           string
	PreparePlan      func(*contract.CompiledRenderPlanV2) error
	IssuePlanReceipt func(*contract.CompiledRenderPlanV2) (*contract.CertifiedPlanReceiptV1, error)
}

type AdminAssemblyRecoveryResult struct {
	JobID          string `json:"job_id"`
	TaskID         string `json:"task_id"`
	Status         string `json:"status"`
	PlanSHA256     string `json:"plan_sha256"`
	RequiredAssets int    `json:"required_assets"`
	Replayed       bool   `json:"replayed"`
}

type adminAssemblyRecoveryAudit struct {
	AdminAssemblyRecoveryResult
	Reason string `json:"reason"`
}

// ReconcileFailedAssemblyJob re-queues one failed final assembly task after
// validating its persisted plan and dependencies. The state transition,
// idempotency record, and operator audit event commit atomically.
func (s *SQLiteStore) ReconcileFailedAssemblyJob(ctx context.Context, request AdminAssemblyRecoveryRequest) (AdminAssemblyRecoveryResult, error) {
	request, err := normalizeAdminAssemblyRecoveryRequest(s, request)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, err
	}
	requestHash := sha256.Sum256([]byte(request.RequestID))
	eventID := "ar_" + hex.EncodeToString(requestHash[:])
	var result AdminAssemblyRecoveryResult
	err = withImmediateTx(ctx, s.db, func(conn *sql.Conn) error {
		prior, replayed, err := replayAdminAssemblyRecovery(ctx, conn, eventID, request.JobID)
		if err != nil {
			return err
		}
		if replayed {
			result = prior
			return nil
		}
		result, err = reconcileFailedAssemblyJobTx(ctx, conn, request, eventID)
		return err
	})
	return result, err
}

func reconcileFailedAssemblyJobTx(ctx context.Context, conn *sql.Conn, request AdminAssemblyRecoveryRequest, eventID string) (AdminAssemblyRecoveryResult, error) {

	var jobStatus string
	var jobRevision, maxRetries int
	if err := conn.QueryRowContext(ctx, `SELECT status, COALESCE(revision,0), COALESCE(max_retries,0) FROM jobs WHERE job_id=?`, request.JobID).Scan(&jobStatus, &jobRevision, &maxRetries); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
		}
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery job lookup", err)
	}
	if jobStatus != string(jobs.StatusFailed) || jobRevision != request.ExpectedRevision {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	if err := statemachine.DefaultRegistry().Validate(statemachine.DomainJob, string(jobs.StatusFailed), string(jobs.StatusPending), statemachine.ActorOperator); err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery job transition: %w", err)
	}

	var activeTasks int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE job_id=? AND status IN ('LEASED','RUNNING')`, request.JobID).Scan(&activeTasks); err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery active-task check", err)
	}
	if activeTasks != 0 {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}

	var targetCount int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE job_id=? AND executor_id IN (?,?)`, request.JobID,
		contract.VideoAssemblyCopyExecutorID, contract.VideoAssemblyCopyExecutorID+"@1").Scan(&targetCount); err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery assembly-count check", err)
	}
	if targetCount != 1 {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}

	var taskID, taskStatus, specExecutorID, dependsOnJSON, payloadJSON string
	var taskRevision, taskAttempts, specVersion int
	err := conn.QueryRowContext(ctx, `
		SELECT t.task_id,t.status,t.revision,t.attempt_count,s.spec_version,s.executor_id,
		       COALESCE(t.depends_on,'[]'),COALESCE(s.payload_json,'{}')
		  FROM tasks t JOIN task_specs s ON s.task_id=t.task_id
		 WHERE t.job_id=? AND t.executor_id IN (?,?)`, request.JobID,
		contract.VideoAssemblyCopyExecutorID, contract.VideoAssemblyCopyExecutorID+"@1").
		Scan(&taskID, &taskStatus, &taskRevision, &taskAttempts, &specVersion, &specExecutorID, &dependsOnJSON, &payloadJSON)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
		}
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery task lookup", err)
	}
	if taskStatus != string(taskgraph.StatusFailed) && taskStatus != string(taskgraph.StatusTimedOut) {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	var unfinishedSiblings int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE job_id=? AND task_id<>? AND status<>'SUCCEEDED'`, request.JobID, taskID).Scan(&unfinishedSiblings); err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery sibling check", err)
	}
	if unfinishedSiblings != 0 {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	// Regular retries remain bounded by max_retries. A separately audited,
	// operator-triggered recovery gets a small additional budget so a failed
	// recovery caused by a fixed runtime defect can be retried after rollout.
	// The task must still pass every plan, asset, dependency, and artifact guard
	// below, and each recovery has its own idempotency key and audit row.
	if taskAttempts >= maxRetries+1+maxAdminAssemblyRecoveryAttempts {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	if !isAdminRecoveryAssemblyExecutorID(specExecutorID) {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	if err := statemachine.DefaultRegistry().Validate(statemachine.DomainTask, taskStatus, string(taskgraph.StatusReady), statemachine.ActorOperator); err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery task transition: %w", err)
	}

	payload := make(map[string]interface{})
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery: decode task spec: %w", err)
	}
	plan, err := contract.DecodeCompiledRenderPlanV2Payload(payload)
	if err != nil || plan == nil || contract.ValidateCompiledRenderPlanV2(plan) != nil {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	if request.PreparePlan != nil {
		if err := request.PreparePlan(plan); err != nil {
			return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery: prepare finalized plan: %w", err)
		}
	}
	if contract.ValidateCompiledRenderPlanV2(plan) != nil {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	encodedPlan, err := plan.CanonicalJSON()
	if err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery: encode validated plan: %w", err)
	}
	planHash := sha256.Sum256(encodedPlan)
	manifestSHA := hex.EncodeToString(planHash[:])
	if request.IssuePlanReceipt == nil {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	receipt, err := request.IssuePlanReceipt(plan)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery: issue certified plan receipt: %w", err)
	}
	if receipt == nil || receipt.PlanSHA256 != manifestSHA || receipt.Validation != "PASSED" || receipt.Signature == "" {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	var acceptedPayload string
	if err := conn.QueryRowContext(ctx, `SELECT COALESCE(request_json,'{}') FROM jobs WHERE job_id=?`, request.JobID).Scan(&acceptedPayload); err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery accepted manifest lookup", err)
	}
	var acceptedEnvelope map[string]json.RawMessage
	var acceptedPlanJSON string
	if json.Unmarshal([]byte(acceptedPayload), &acceptedEnvelope) != nil || json.Unmarshal(acceptedEnvelope[contract.PayloadKeyCompiledRenderPlanJSON], &acceptedPlanJSON) != nil {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	var acceptedPlan contract.CompiledRenderPlanV2
	if json.Unmarshal([]byte(acceptedPlanJSON), &acceptedPlan) != nil || contract.ValidateCompiledRenderPlanV2(&acceptedPlan) != nil {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	if !adminRecoveryPlanMatchesAccepted(&acceptedPlan, plan) {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	requiredAssets, err := verifyRecoveryRequiredAssetManifest(ctx, conn, request.JobID, plan, manifestSHA, time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		return AdminAssemblyRecoveryResult{}, err
	}
	if requiredAssets == 0 {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	if err := reconcileJobAssetRefsFromManifest(ctx, conn, request.JobID, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return AdminAssemblyRecoveryResult{}, err
	}

	dependenciesComplete, err := adminAssemblyRecoveryDependenciesComplete(ctx, conn, request.JobID, dependsOnJSON)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, err
	}
	if !dependenciesComplete {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	hasReadyArtifacts, err := adminAssemblyRecoveryHasReadyArtifact(ctx, conn, request.JobID)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, err
	}
	if hasReadyArtifacts {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	payload["runtime_assets_pending"] = false
	payload[contract.PayloadKeyCompiledRenderPlanJSON] = string(encodedPlan)
	payload[contract.PayloadKeyCompiledRenderPlanSHA] = contract.HashCompiledPlanV2(encodedPlan)
	payload[contract.PayloadKeyCertifiedPlanReceipt] = receipt
	delete(payload, "runtime_finalize_status")
	delete(payload, "runtime_finalize_error")
	delete(payload, "runtime_finalize_missing_assets")
	delete(payload, "runtime_finalize_retry_at")
	delete(payload, "runtime_finalize_retry_count")
	encodedPayload, err := json.Marshal(payload)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery: encode task spec: %w", err)
	}
	specHash, err := (&taskcontract.TaskSpec{Version: specVersion, JobID: request.JobID, ExecutorID: specExecutorID, Payload: payload}).SpecHash()
	if err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery: hash task spec: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE task_specs SET payload_json=?,spec_hash=? WHERE task_id=?`, string(encodedPayload), specHash, taskID); err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery task spec update", err)
	}
	updated, err := conn.ExecContext(ctx, `
		UPDATE tasks
		   SET status='READY',worker_id='',lease_id='',lease_expires_at=NULL,attempt_id=NULL,
		       ready_at=?,started_at=NULL,completed_at=NULL,winning_attempt_terminal_pending=0,
		       winning_attempt_id=NULL,winning_attempt_committed_at=NULL,revision=revision+1,updated_at=?
		 WHERE task_id=? AND status=? AND revision=?`, now, now, taskID, taskStatus, taskRevision)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery task reset", err)
	}
	if changed, err := updated.RowsAffected(); err != nil || changed != 1 {
		if err != nil {
			return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery task rows", err)
		}
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	updated, err = conn.ExecContext(ctx, `
		UPDATE jobs SET status='PENDING',error_message='',last_error='',last_error_at='',failed_at='',failed_by='',
		       started_at=NULL,completed_at='',revision=COALESCE(revision,0)+1,updated_at=?
		 WHERE job_id=? AND status='FAILED' AND COALESCE(revision,0)=?`, now, request.JobID, request.ExpectedRevision)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery job reset", err)
	}
	if changed, err := updated.RowsAffected(); err != nil || changed != 1 {
		if err != nil {
			return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery job rows", err)
		}
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}

	result := AdminAssemblyRecoveryResult{
		JobID: request.JobID, TaskID: taskID, Status: string(jobs.StatusPending),
		PlanSHA256: manifestSHA, RequiredAssets: requiredAssets,
	}
	metadata, err := json.Marshal(adminAssemblyRecoveryAudit{AdminAssemblyRecoveryResult: result, Reason: request.Reason})
	if err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery: encode audit metadata: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `
		INSERT INTO audit_events
		(id,occurred_at,actor_type,actor_id,action,resource_type,resource_id,request_id,before_hash,after_hash,metadata_json)
		VALUES(?,?,'operator',?,'admin_job_assembly_reconciled','job',?,?,?, ?,?)`,
		eventID, now, request.ActorID, request.JobID, request.RequestID, jobStatus+"/"+taskStatus,
		string(jobs.StatusPending)+"/"+string(taskgraph.StatusReady), audittrail.RedactMetadata(string(metadata))); err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery audit insert", err)
	}
	return result, nil
}

func isAdminRecoveryAssemblyExecutorID(executorID string) bool {
	return executorID == contract.VideoAssemblyCopyExecutorID || executorID == contract.VideoAssemblyCopyExecutorID+"@1"
}

func normalizeAdminAssemblyRecoveryRequest(s *SQLiteStore, request AdminAssemblyRecoveryRequest) (AdminAssemblyRecoveryRequest, error) {
	request.JobID = strings.TrimSpace(request.JobID)
	request.RequestID = strings.TrimSpace(request.RequestID)
	request.ActorID = strings.TrimSpace(request.ActorID)
	request.Reason = strings.TrimSpace(request.Reason)
	if s == nil || s.db == nil || request.JobID == "" || request.RequestID == "" || request.ExpectedRevision < 0 || request.ActorID == "" || request.Reason == "" || len(request.RequestID) > 128 || len(request.Reason) > 500 {
		return AdminAssemblyRecoveryRequest{}, fmt.Errorf("admin assembly recovery: job_id, request_id, actor_id, reason and a non-negative expected_revision are required")
	}
	return request, nil
}

func replayAdminAssemblyRecovery(ctx context.Context, conn *sql.Conn, eventID, jobID string) (AdminAssemblyRecoveryResult, bool, error) {
	var priorJobID, priorMetadata string
	err := conn.QueryRowContext(ctx, `SELECT resource_id, metadata_json FROM audit_events WHERE id=?`, eventID).Scan(&priorJobID, &priorMetadata)
	if errors.Is(err, sql.ErrNoRows) {
		return AdminAssemblyRecoveryResult{}, false, nil
	}
	if err != nil {
		return AdminAssemblyRecoveryResult{}, false, wrapDBInfrastructure("admin assembly recovery idempotency lookup", err)
	}
	if priorJobID != jobID {
		return AdminAssemblyRecoveryResult{}, false, ErrAdminAssemblyRecoveryConflict
	}
	var prior adminAssemblyRecoveryAudit
	if json.Unmarshal([]byte(priorMetadata), &prior) != nil || prior.JobID != jobID || prior.TaskID == "" {
		return AdminAssemblyRecoveryResult{}, false, fmt.Errorf("admin assembly recovery: stored idempotency record is invalid")
	}
	prior.Replayed = true
	return prior.AdminAssemblyRecoveryResult, true, nil
}

func verifyRecoveryRequiredAssetManifest(ctx context.Context, conn *sql.Conn, jobID string, plan *contract.CompiledRenderPlanV2, manifestSHA, now string) (int, error) {
	if plan == nil || manifestSHA == "" {
		return 0, ErrAdminAssemblyRecoveryNotEligible
	}
	if err := persistRecoveryManifestIfMissing(ctx, conn, jobID, plan, now); err != nil {
		return 0, err
	}
	expected := make(map[string]requiredAssetManifestItem, len(plan.Assets)+1)
	add := func(assetID, sha string, size int64, kind string) bool {
		assetID, sha, kind = strings.TrimSpace(assetID), strings.ToLower(strings.TrimSpace(sha)), strings.ToLower(strings.TrimSpace(kind))
		if assetID == "" || len(sha) != 64 || size <= 0 {
			return false
		}
		if prior, ok := expected[assetID]; ok {
			return prior.sha256 == sha && prior.size == size && prior.kind == kind
		}
		expected[assetID] = requiredAssetManifestItem{assetID: assetID, sha256: sha, size: size, kind: kind}
		return true
	}
	for _, asset := range plan.Assets {
		if !add(asset.AssetID, asset.SHA256, asset.SizeBytes, asset.Kind) {
			return 0, ErrAdminAssemblyRecoveryNotEligible
		}
	}
	if !add(plan.FinalAudio.AssetID, plan.FinalAudio.SHA256, plan.FinalAudio.SizeBytes, "final_audio") {
		return 0, ErrAdminAssemblyRecoveryNotEligible
	}
	rows, err := conn.QueryContext(ctx, `SELECT asset_id,sha256,size_bytes,kind,manifest_sha256 FROM job_required_assets WHERE job_id=?`, jobID)
	if err != nil {
		return 0, wrapDBInfrastructure("admin assembly recovery manifest lookup", err)
	}
	seen := make(map[string]struct{}, len(expected))
	var priorManifest string
	for rows.Next() {
		var id, sha, kind, storedManifest string
		var size int64
		if err := rows.Scan(&id, &sha, &size, &kind, &storedManifest); err != nil {
			_ = rows.Close()
			return 0, wrapDBInfrastructure("admin assembly recovery manifest scan", err)
		}
		want, ok := expected[id]
		if !ok || !strings.EqualFold(sha, want.sha256) || size != want.size || !strings.EqualFold(kind, want.kind) {
			_ = rows.Close()
			return 0, ErrAdminAssemblyRecoveryNotEligible
		}
		if priorManifest == "" {
			priorManifest = storedManifest
		} else if !strings.EqualFold(priorManifest, storedManifest) {
			_ = rows.Close()
			return 0, ErrAdminAssemblyRecoveryNotEligible
		}
		seen[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, wrapDBInfrastructure("admin assembly recovery manifest rows", err)
	}
	if err := rows.Close(); err != nil {
		return 0, wrapDBInfrastructure("admin assembly recovery manifest close", err)
	}
	if len(seen) != len(expected) {
		return 0, ErrAdminAssemblyRecoveryNotEligible
	}
	if !strings.EqualFold(priorManifest, manifestSHA) {
		updated, err := conn.ExecContext(ctx, `UPDATE job_required_assets SET manifest_sha256=? WHERE job_id=? AND manifest_sha256=?`, manifestSHA, jobID, priorManifest)
		if err != nil {
			return 0, wrapDBInfrastructure("admin assembly recovery manifest revision", err)
		}
		if changed, err := updated.RowsAffected(); err != nil || changed != int64(len(expected)) {
			if err != nil {
				return 0, wrapDBInfrastructure("admin assembly recovery manifest revision rows", err)
			}
			return 0, ErrAdminAssemblyRecoveryNotEligible
		}
	}
	for _, asset := range plan.Assets {
		if !strings.EqualFold(strings.TrimSpace(asset.Kind), "video") {
			rate, channels := 0, 0
			if strings.EqualFold(asset.AssetID, plan.FinalAudio.AssetID) {
				rate, channels = plan.FinalAudio.SampleRateHz, plan.FinalAudio.Channels
			}
			if !recoveryNonVideoAssetVerified(ctx, conn, asset.AssetID, asset.SHA256, asset.SizeBytes, asset.Kind, rate, channels) {
				return 0, ErrAdminAssemblyRecoveryNotEligible
			}
			continue
		}
		if asset.SourceCertificate == nil && isRecoveryPreparedVideo(asset, plan.Output.ProfileID) {
			if !recoveryPreparedVideoVerified(ctx, conn, asset) {
				return 0, ErrAdminAssemblyRecoveryNotEligible
			}
			continue
		}
		if asset.SourceCertificate == nil || asset.SourceCertificate.Validate() != nil ||
			!strings.EqualFold(asset.SourceCertificate.SHA256, asset.SHA256) || asset.SourceCertificate.SizeBytes != asset.SizeBytes {
			return 0, ErrAdminAssemblyRecoveryNotEligible
		}
		certRows, certErr := conn.QueryContext(ctx, `SELECT certificate_json FROM video_source_certificates WHERE source_sha256=? AND source_size_bytes=?`, strings.ToLower(asset.SHA256), asset.SizeBytes)
		if certErr != nil {
			return 0, wrapDBInfrastructure("admin assembly recovery video certificate lookup", certErr)
		}
		matched := false
		for certRows.Next() {
			var encoded string
			if scanErr := certRows.Scan(&encoded); scanErr != nil {
				_ = certRows.Close()
				return 0, wrapDBInfrastructure("admin assembly recovery video certificate scan", scanErr)
			}
			var stored contract.VideoSourceCertificateV1
			if json.Unmarshal([]byte(encoded), &stored) == nil && stored.Validate() == nil && reflect.DeepEqual(stored, *asset.SourceCertificate) {
				matched = true
			}
		}
		if certErr := certRows.Err(); certErr != nil {
			_ = certRows.Close()
			return 0, wrapDBInfrastructure("admin assembly recovery video certificate rows", certErr)
		}
		if closeErr := certRows.Close(); closeErr != nil {
			return 0, wrapDBInfrastructure("admin assembly recovery video certificate close", closeErr)
		}
		if !matched {
			return 0, ErrAdminAssemblyRecoveryNotEligible
		}
	}
	if !recoveryNonVideoAssetVerified(ctx, conn, plan.FinalAudio.AssetID, plan.FinalAudio.SHA256, plan.FinalAudio.SizeBytes, "final_audio", plan.FinalAudio.SampleRateHz, plan.FinalAudio.Channels) {
		return 0, ErrAdminAssemblyRecoveryNotEligible
	}
	return len(expected), nil
}

// Runtime FINALIZE enriches source-video AssetRefs with immutable worker
// certificates and the corresponding prepared-media fields. Those verified
// fields may differ from the producer's accepted plan; editorial structure
// and content identity may not.
func adminRecoveryPlanMatchesAccepted(accepted, finalized *contract.CompiledRenderPlanV2) bool {
	if accepted == nil || finalized == nil || len(accepted.Assets) != len(finalized.Assets) {
		return false
	}
	acceptedByID := make(map[string]contract.AssetRefV2, len(accepted.Assets))
	for _, asset := range accepted.Assets {
		acceptedByID[asset.AssetID] = asset
	}
	normalized := *finalized
	normalized.Assets = append([]contract.AssetRefV2(nil), finalized.Assets...)
	for i := range normalized.Assets {
		asset := &normalized.Assets[i]
		base, ok := acceptedByID[asset.AssetID]
		if !ok || base.SHA256 != asset.SHA256 || base.SizeBytes != asset.SizeBytes || base.Kind != asset.Kind ||
			base.AssetKey != asset.AssetKey || base.SourceKind != asset.SourceKind || base.DriveFileID != asset.DriveFileID || base.MIME != asset.MIME {
			return false
		}
		if asset.Kind != "video" || asset.SourceCertificate == nil {
			continue
		}
		certificate := asset.SourceCertificate
		if certificate.Validate() != nil || !strings.EqualFold(certificate.SHA256, asset.SHA256) || certificate.SizeBytes != asset.SizeBytes ||
			asset.DurationUS != certificate.DurationUS || asset.Width != certificate.Evidence.Width || asset.Height != certificate.Evidence.Height ||
			asset.ProfileID != certificate.ProfileID || asset.FrameCount != certificate.Evidence.FrameCount ||
			asset.FirstFrameKeyframe != certificate.Evidence.FirstFrameKeyframe || !asset.ClosedGOP ||
			!strings.EqualFold(asset.ExtradataSHA256, certificate.Evidence.ExtradataSHA256) {
			return false
		}
		// Drop only certificate-derived fields for the comparison. The stored
		// certificate itself is checked against the Master registry below.
		asset.DurationUS = base.DurationUS
		asset.Width, asset.Height = base.Width, base.Height
		asset.ProfileID, asset.FrameCount = base.ProfileID, base.FrameCount
		asset.FirstFrameKeyframe, asset.ClosedGOP = base.FirstFrameKeyframe, base.ClosedGOP
		asset.ExtradataSHA256 = base.ExtradataSHA256
		asset.SourceCertificate = base.SourceCertificate
	}
	acceptedJSON, err := accepted.CanonicalJSON()
	if err != nil {
		return false
	}
	finalizedJSON, err := normalized.CanonicalJSON()
	return err == nil && reflect.DeepEqual(acceptedJSON, finalizedJSON)
}

func isRecoveryPreparedVideo(asset contract.AssetRefV2, outputProfileID string) bool {
	profile, err := contract.KnownCanonicalVideoProfileV1(outputProfileID)
	if err != nil {
		return false
	}
	extraMatchesProfile := strings.TrimSpace(asset.ExtradataSHA256) == "" ||
		strings.EqualFold(asset.ExtradataSHA256, contract.CanonicalVideoExtradataSHA256)
	return strings.HasPrefix(strings.TrimSpace(asset.AssetID), "final-fragment-") &&
		asset.ProfileID == outputProfileID && asset.FrameCount > 0 &&
		asset.Width == profile.Width && asset.Height == profile.Height &&
		asset.FirstFrameKeyframe && asset.ClosedGOP && extraMatchesProfile
}

func recoveryPreparedVideoVerified(ctx context.Context, conn *sql.Conn, asset contract.AssetRefV2) bool {
	var storedSHA, storedKind, status, metadataJSON string
	var storedSize, duration int64
	var metadataVerified int
	err := conn.QueryRowContext(ctx, `SELECT sha256,size_bytes,kind,duration_us,media_metadata_json,media_metadata_verified,verification_status
		FROM asset_identity_catalog WHERE asset_id=? AND julianday(verified_at)>=julianday(?)`, asset.AssetID,
		time.Now().UTC().Add(-24*time.Hour).Format(time.RFC3339Nano)).Scan(&storedSHA, &storedSize, &storedKind, &duration, &metadataJSON, &metadataVerified, &status)
	if err != nil || !strings.EqualFold(storedSHA, asset.SHA256) || storedSize != asset.SizeBytes || !strings.EqualFold(storedKind, "video") ||
		duration != asset.DurationUS || metadataVerified != 1 || status != "MEDIA_VERIFIED" {
		return false
	}
	var metadata struct {
		Format   string `json:"format"`
		Codec    string `json:"codec"`
		Duration int64  `json:"duration_us"`
		Width    int    `json:"width"`
		Height   int    `json:"height"`
		HasVideo bool   `json:"has_video"`
	}
	if json.Unmarshal([]byte(metadataJSON), &metadata) != nil {
		return false
	}
	profile, err := contract.KnownCanonicalVideoProfileV1(asset.ProfileID)
	if err != nil || profile.FPSNum <= 0 || profile.FPSDen <= 0 {
		return false
	}
	measuredFrameDurationUS := asset.FrameCount * 1_000_000 * int64(profile.FPSDen) / int64(profile.FPSNum)
	return strings.EqualFold(metadata.Codec, strings.ToLower(profile.Codec)) && strings.EqualFold(metadata.Format, profile.Container) &&
		metadata.Duration == asset.DurationUS && metadata.Width == profile.Width && metadata.Width == asset.Width &&
		metadata.Height == profile.Height && metadata.Height == asset.Height && metadata.HasVideo &&
		measuredFrameDurationUS == metadata.Duration && (asset.ExtradataSHA256 == "" || strings.EqualFold(asset.ExtradataSHA256, contract.CanonicalVideoExtradataSHA256))
}

func persistRecoveryManifestIfMissing(ctx context.Context, conn *sql.Conn, jobID string, plan *contract.CompiledRenderPlanV2, now string) error {
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM job_required_assets WHERE job_id=?`, jobID).Scan(&count); err != nil {
		return wrapDBInfrastructure("admin assembly recovery manifest count", err)
	}
	if count > 0 {
		return nil
	}
	if _, err := persistPlanRequiredAssetsTx(ctx, conn, jobID, plan, now); err != nil {
		return wrapDBInfrastructure("admin assembly recovery manifest backfill", err)
	}
	return nil
}

func reconcileJobAssetRefsFromManifest(ctx context.Context, conn *sql.Conn, jobID, now string) error {
	// This backfills transfer relationships only when the worker already
	// reported a completed, hash-verified transfer for an immutable manifest
	// identity. The manifest remains authoritative for required assets; missing
	// transfer telemetry does not block assembly recovery.
	_, err := conn.ExecContext(ctx, `INSERT INTO job_asset_refs
		(job_id,worker_id,asset_key,transfer_id,asset_id,role,scene_ids_json,task_id,created_at)
		SELECT r.job_id,d.worker_id,d.asset_key,d.transfer_id,r.asset_id,r.kind,'[]',d.task_id,?
		  FROM job_required_assets r
		  JOIN tasks t ON t.job_id=r.job_id
		  JOIN worker_asset_downloads d ON d.task_id=t.task_id AND LOWER(d.sha256)=LOWER(r.sha256)
		 WHERE r.job_id=? AND d.hash_verified=1 AND d.state IN ('READY','CACHE_HIT')
		   AND (d.cache_hit=0 OR EXISTS (SELECT 1 FROM asset_identity_catalog i WHERE i.asset_id=r.asset_id
		     AND LOWER(i.sha256)=LOWER(r.sha256) AND i.size_bytes=r.size_bytes AND i.worker_id=d.worker_id
		     AND i.verification_status='MEDIA_VERIFIED' AND i.media_metadata_verified=1))
		ON CONFLICT(job_id,worker_id,asset_key) DO NOTHING`, now, jobID)
	if err != nil {
		return wrapDBInfrastructure("admin assembly recovery transfer reference reconciliation", err)
	}
	_, err = conn.ExecContext(ctx, `INSERT INTO job_required_asset_transfers
		(job_id,asset_id,worker_id,asset_key,transfer_id,matched_sha256,created_at,evidence_source,verified_at,transfer_generation,task_id)
		SELECT r.job_id,r.asset_id,d.worker_id,d.asset_key,d.transfer_id,LOWER(r.sha256),?,CASE WHEN d.cache_hit=1 THEN 'cache_hit' ELSE 'download' END,?,d.transfer_generation,d.task_id
		  FROM job_required_assets r
		  JOIN tasks t ON t.job_id=r.job_id
		  JOIN worker_asset_downloads d ON d.task_id=t.task_id AND LOWER(d.sha256)=LOWER(r.sha256)
		 WHERE r.job_id=? AND d.hash_verified=1 AND d.state IN ('READY','CACHE_HIT')
		   AND (d.cache_hit=0 OR EXISTS (SELECT 1 FROM asset_identity_catalog i WHERE i.asset_id=r.asset_id
		     AND LOWER(i.sha256)=LOWER(r.sha256) AND i.size_bytes=r.size_bytes AND i.worker_id=d.worker_id
		     AND i.verification_status='MEDIA_VERIFIED' AND i.media_metadata_verified=1))
		ON CONFLICT(job_id,asset_id,worker_id,asset_key) DO UPDATE SET
		transfer_id=excluded.transfer_id,created_at=excluded.created_at,evidence_source=excluded.evidence_source,
		verified_at=excluded.verified_at,transfer_generation=excluded.transfer_generation,task_id=excluded.task_id
		WHERE excluded.matched_sha256=job_required_asset_transfers.matched_sha256
		  AND excluded.transfer_generation>=job_required_asset_transfers.transfer_generation`, now, now, jobID)
	if err != nil {
		return wrapDBInfrastructure("admin assembly recovery logical asset reference reconciliation", err)
	}
	return nil
}

func recoveryNonVideoAssetVerified(ctx context.Context, conn *sql.Conn, assetID, sha string, size int64, kind string, requiredRate, requiredChannels int) bool {
	var ready int
	if strings.EqualFold(kind, "final_audio") || strings.EqualFold(kind, "audio") {
		if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM assets a JOIN asset_media_metadata m ON m.asset_id=a.asset_id
			WHERE a.asset_id=? AND a.sha256=? AND a.size_bytes=? AND a.status='READY' AND COALESCE(a.verified_at,'')<>''
			AND COALESCE(m.metadata_verified_at,'')<>'' AND m.duration_ms>0 AND m.audio_codec<>'' AND m.audio_sample_rate>0 AND m.audio_channels>0
			AND (?<=0 OR m.audio_sample_rate=?) AND (?<=0 OR m.audio_channels=?)`,
			assetID, strings.ToLower(sha), size, requiredRate, requiredRate, requiredChannels, requiredChannels).Scan(&ready); err == nil && ready == 1 {
			return true
		}
		var storedSHA, storedKind, status string
		var storedSize, duration int64
		var metadataVerified int
		var sampleRate, channels, audioTracks int
		err := conn.QueryRowContext(ctx, `SELECT sha256,size_bytes,kind,duration_us,media_metadata_verified,verification_status,audio_sample_rate_hz,audio_channels,audio_track_count
			FROM asset_identity_catalog WHERE asset_id=? AND julianday(verified_at)>=julianday(?)`, assetID,
			time.Now().UTC().Add(-24*time.Hour).Format(time.RFC3339Nano)).Scan(&storedSHA, &storedSize, &storedKind, &duration, &metadataVerified, &status, &sampleRate, &channels, &audioTracks)
		return err == nil && strings.EqualFold(storedSHA, sha) && storedSize == size && strings.EqualFold(storedKind, "audio") && duration > 0 && metadataVerified == 1 && status == "MEDIA_VERIFIED" && sampleRate > 0 && channels > 0 && (requiredRate <= 0 || sampleRate == requiredRate) && (requiredChannels <= 0 || channels == requiredChannels) && audioTracks <= 1
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM assets WHERE asset_id=? AND sha256=? AND size_bytes=? AND status='READY' AND COALESCE(verified_at,'')<>''`, assetID, strings.ToLower(sha), size).Scan(&ready); err == nil && ready == 1 {
		return true
	}
	var storedSHA, storedKind, status string
	var storedSize int64
	var metadataVerified int
	var sampleRate, channels, audioTracks int
	err := conn.QueryRowContext(ctx, `SELECT sha256,size_bytes,kind,media_metadata_verified,verification_status,audio_sample_rate_hz,audio_channels,audio_track_count
		FROM asset_identity_catalog WHERE asset_id=? AND julianday(verified_at)>=julianday(?)`, assetID,
		time.Now().UTC().Add(-24*time.Hour).Format(time.RFC3339Nano)).Scan(&storedSHA, &storedSize, &storedKind, &metadataVerified, &status, &sampleRate, &channels, &audioTracks)
	if strings.EqualFold(kind, "audio") || strings.EqualFold(kind, "final_audio") {
		return err == nil && strings.EqualFold(storedSHA, sha) && storedSize == size && strings.EqualFold(storedKind, "audio") && metadataVerified == 1 && status == "MEDIA_VERIFIED" && sampleRate > 0 && channels > 0 && (requiredRate <= 0 || sampleRate == requiredRate) && (requiredChannels <= 0 || channels == requiredChannels) && audioTracks <= 1
	}
	return err == nil && strings.EqualFold(storedSHA, sha) && storedSize == size && strings.EqualFold(storedKind, kind) && metadataVerified == 1 && status == "MEDIA_VERIFIED"
}

func adminAssemblyRecoveryDependenciesComplete(ctx context.Context, conn *sql.Conn, jobID, dependsOnJSON string) (bool, error) {
	var dependencies []string
	if err := json.Unmarshal([]byte(dependsOnJSON), &dependencies); err != nil {
		return false, fmt.Errorf("admin assembly recovery: decode dependencies: %w", err)
	}
	for _, dependencyID := range dependencies {
		var status string
		if err := conn.QueryRowContext(ctx, `SELECT status FROM tasks WHERE task_id=? AND job_id=?`, dependencyID, jobID).Scan(&status); err != nil || status != string(taskgraph.StatusSucceeded) {
			return false, nil
		}
	}
	return true, nil
}

func adminAssemblyRecoveryHasReadyArtifact(ctx context.Context, conn *sql.Conn, jobID string) (bool, error) {
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM artifacts WHERE job_id=? AND LOWER(status) IN ('ready','verified','succeeded')`, jobID).Scan(&count); err != nil {
		return false, wrapDBInfrastructure("admin assembly recovery artifact check", err)
	}
	return count != 0, nil
}
