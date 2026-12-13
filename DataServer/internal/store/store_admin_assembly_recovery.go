package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"velox-server/internal/audittrail"
	"velox-server/internal/jobs"
	"velox-server/internal/statemachine"
	"velox-server/internal/taskgraph"
	"velox-shared/contract"
)

var (
	ErrAdminAssemblyRecoveryNotEligible = errors.New("admin assembly recovery is not eligible")
	ErrAdminAssemblyRecoveryConflict    = errors.New("admin assembly recovery request conflicts with prior request")
)

type AdminAssemblyRecoveryRequest struct {
	JobID            string
	RequestID        string
	ExpectedRevision int
	ActorID          string
	Reason           string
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

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery connection", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery begin", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		}
	}()

	requestHash := sha256.Sum256([]byte(request.RequestID))
	eventID := "ar_" + hex.EncodeToString(requestHash[:])
	prior, replayed, err := replayAdminAssemblyRecovery(ctx, conn, eventID, request.JobID)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, err
	}
	if replayed {
		committed = true
		return prior, nil
	}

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
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE job_id=? AND executor_id=?`, request.JobID, contract.VideoAssemblyCopyExecutorID).Scan(&targetCount); err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery assembly-count check", err)
	}
	if targetCount != 1 {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}

	var taskID, taskStatus, specExecutorID, dependsOnJSON, payloadJSON string
	var taskRevision, taskAttempts int
	err = conn.QueryRowContext(ctx, `
		SELECT t.task_id,t.status,t.revision,t.attempt_count,s.executor_id,
		       COALESCE(t.depends_on,'[]'),COALESCE(s.payload_json,'{}')
		  FROM tasks t JOIN task_specs s ON s.task_id=t.task_id
		 WHERE t.job_id=? AND t.executor_id=?`, request.JobID, contract.VideoAssemblyCopyExecutorID).
		Scan(&taskID, &taskStatus, &taskRevision, &taskAttempts, &specExecutorID, &dependsOnJSON, &payloadJSON)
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
	if taskAttempts >= maxRetries+1 {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	if specExecutorID != contract.VideoAssemblyCopyExecutorID {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	if err := statemachine.DefaultRegistry().Validate(statemachine.DomainTask, taskStatus, string(taskgraph.StatusReady), statemachine.ActorOperator); err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery task transition: %w", err)
	}

	payload := make(map[string]interface{})
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery: decode task spec: %w", err)
	}
	if pending, ok := payload["runtime_assets_pending"].(bool); ok && pending {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	plan, err := contract.DecodeCompiledRenderPlanV2Payload(payload)
	if err != nil || plan == nil || contract.ValidateCompiledRenderPlanV2(plan) != nil {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
	}
	encodedPlan, err := plan.CanonicalJSON()
	if err != nil {
		return AdminAssemblyRecoveryResult{}, fmt.Errorf("admin assembly recovery: encode validated plan: %w", err)
	}
	planHash := sha256.Sum256(encodedPlan)
	assetSHAs := make(map[string]struct{}, len(plan.Assets))
	for _, asset := range plan.Assets {
		if asset.SHA256 == "" || asset.SizeBytes <= 0 {
			return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
		}
		assetSHAs[asset.SHA256] = struct{}{}
	}
	verifiedSHAs, err := loadVerifiedAssemblyAssetSHAs(ctx, conn, request.JobID, assetSHAs)
	if err != nil {
		return AdminAssemblyRecoveryResult{}, err
	}
	if len(verifiedSHAs) != len(assetSHAs) {
		return AdminAssemblyRecoveryResult{}, ErrAdminAssemblyRecoveryNotEligible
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
		PlanSHA256: hex.EncodeToString(planHash[:]), RequiredAssets: len(assetSHAs),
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
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return AdminAssemblyRecoveryResult{}, wrapDBInfrastructure("admin assembly recovery commit", err)
	}
	committed = true
	return result, nil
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
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return AdminAssemblyRecoveryResult{}, false, wrapDBInfrastructure("admin assembly recovery replay commit", err)
	}
	return prior.AdminAssemblyRecoveryResult, true, nil
}

func loadVerifiedAssemblyAssetSHAs(ctx context.Context, conn *sql.Conn, jobID string, required map[string]struct{}) (map[string]struct{}, error) {
	rows, err := conn.QueryContext(ctx, `
		SELECT d.asset_id,d.asset_key,d.sha256
		  FROM job_asset_refs r
		  JOIN worker_asset_downloads d ON d.worker_id=r.worker_id AND d.asset_key=r.asset_key
		 WHERE r.job_id=? AND d.hash_verified=1 AND d.state IN ('READY','CACHE_HIT')`, jobID)
	if err != nil {
		return nil, wrapDBInfrastructure("admin assembly recovery verified-asset lookup", err)
	}
	verified := make(map[string]struct{}, len(required))
	for rows.Next() {
		var assetID, assetKey, sha string
		if err := rows.Scan(&assetID, &assetKey, &sha); err != nil {
			_ = rows.Close()
			return nil, wrapDBInfrastructure("admin assembly recovery verified-asset scan", err)
		}
		for _, candidate := range []string{assetID, assetKey, sha} {
			candidate = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(candidate)), "sha256:")
			if _, ok := required[candidate]; candidate != "" && ok {
				verified[candidate] = struct{}{}
			}
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, wrapDBInfrastructure("admin assembly recovery verified-asset rows", err)
	}
	if err := rows.Close(); err != nil {
		return nil, wrapDBInfrastructure("admin assembly recovery verified-asset close", err)
	}
	return verified, nil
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
