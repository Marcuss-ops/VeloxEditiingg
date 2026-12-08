package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"velox-server/internal/jobs"
)

type terminalPrefetchAsset struct {
	AssetID  string `json:"asset_id"`
	AssetKey string `json:"asset_key"`
	SHA256   string `json:"sha256"`
}

// ReconcileTerminalPrefetchFailure closes a finalized job when every declared
// runtime asset has a terminal cache state, at least one asset failed, no
// transfer remains queued/downloading, and no task is active. The asset-state
// check and job/task terminal transition share one SQLite transaction so a
// progress update or lease cannot be mistaken for a stalled job.
func (r *SQLiteTaskRepository) ReconcileTerminalPrefetchFailure(ctx context.Context, jobID string) (bool, string, error) {
	if r == nil || r.store == nil || r.store.db == nil || strings.TrimSpace(jobID) == "" {
		return false, "", fmt.Errorf("prefetch terminal reconcile: store and job_id are required")
	}
	tx, err := r.store.db.BeginTx(ctx, nil)
	if err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: begin: %w", err)
	}
	defer tx.Rollback()

	var status, requestJSON string
	var revision int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(status,''),COALESCE(revision,0),COALESCE(request_json,'{}') FROM jobs WHERE job_id=?`, jobID).
		Scan(&status, &revision, &requestJSON); err != nil {
		if err == sql.ErrNoRows {
			return false, "", nil
		}
		return false, "", fmt.Errorf("prefetch terminal reconcile: load job: %w", err)
	}
	if jobs.JobStatus(status).IsTerminal() {
		return false, "", nil
	}
	if !jobs.CanTransition(jobs.JobStatus(status), jobs.StatusFailed) {
		return false, "", nil
	}

	var taskID, taskStatus, taskPayload string
	err = tx.QueryRowContext(ctx, `
		SELECT t.task_id,t.status,COALESCE(s.payload_json,'{}')
		  FROM tasks t JOIN task_specs s ON s.task_id=t.task_id
		 WHERE t.job_id=? AND t.executor_id='video.assemble.copy.v1'
	 ORDER BY t.created_at DESC,t.task_id LIMIT 1`, jobID).
		Scan(&taskID, &taskStatus, &taskPayload)
	if err != nil {
		if err == sql.ErrNoRows {
			return false, "", nil
		}
		return false, "", fmt.Errorf("prefetch terminal reconcile: load assembly task: %w", err)
	}
	if taskStatus != "PENDING" && taskStatus != "READY" {
		return false, "", nil
	}
	var taskSpec struct {
		RuntimeFinalizeStatus    string                  `json:"runtime_finalize_status"`
		RuntimeFinalizeCompleted string                  `json:"runtime_finalize_completed_at"`
		RuntimeAssets            []terminalPrefetchAsset `json:"runtime_assets"`
	}
	if err := json.Unmarshal([]byte(taskPayload), &taskSpec); err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: decode task spec: %w", err)
	}
	if len(taskSpec.RuntimeAssets) == 0 ||
		(taskSpec.RuntimeFinalizeStatus != "SUCCEEDED" && taskSpec.RuntimeFinalizeCompleted == "") {
		return false, "", nil
	}
	var activeTasks int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE job_id=? AND status IN ('LEASED','RUNNING')`, jobID).Scan(&activeTasks); err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: count active tasks: %w", err)
	}
	if activeTasks != 0 {
		return false, "", nil
	}

	ready, failed, queued, downloading := 0, 0, 0, 0
	failedDetails := make([]string, 0, 4)
	for _, asset := range taskSpec.RuntimeAssets {
		aliases := []string{asset.AssetID, asset.AssetKey, asset.SHA256}
		var state, errorCode, errorDetail string
		var httpStatus int
		found := false
		for _, alias := range aliases {
			alias = strings.TrimSpace(alias)
			if alias == "" {
				continue
			}
			err := tx.QueryRowContext(ctx, `
				SELECT d.state,d.error_code,d.error_detail,d.http_status
				  FROM job_asset_refs r
			  JOIN worker_asset_downloads d ON d.worker_id=r.worker_id AND d.asset_key=r.asset_key
			 WHERE r.job_id=? AND (r.asset_id=? OR r.asset_key=? OR d.asset_id=? OR d.sha256=?)
			 ORDER BY d.updated_at DESC,d.received_at DESC LIMIT 1`, jobID, alias, alias, alias, strings.TrimPrefix(alias, "sha256:"),
			).Scan(&state, &errorCode, &errorDetail, &httpStatus)
			if err == nil {
				found = true
				break
			}
			if err != sql.ErrNoRows {
				return false, "", fmt.Errorf("prefetch terminal reconcile: load asset %q state: %w", asset.AssetID, err)
			}
		}
		if !found {
			// An unscheduled asset is not evidence that prefetch has settled.
			return false, "", nil
		}
		switch strings.ToUpper(strings.TrimSpace(state)) {
		case "READY", "CACHE_HIT":
			ready++
		case "FAILED", "CANCELLED":
			failed++
			if len(failedDetails) < 4 {
				detail := strings.TrimSpace(errorDetail)
				if detail == "" {
					detail = strings.TrimSpace(errorCode)
				}
				if httpStatus > 0 {
					detail = fmt.Sprintf("HTTP %d: %s", httpStatus, detail)
				}
				failedDetails = append(failedDetails, fmt.Sprintf("%s: %s", firstPrefetchIdentity(asset), detail))
			}
		case "QUEUED", "CACHE_CHECK", "RETRY_WAIT", "WAITING":
			queued++
		case "DOWNLOADING":
			downloading++
		default:
			return false, "", nil
		}
	}
	if failed == 0 || queued != 0 || downloading != 0 || ready+failed != len(taskSpec.RuntimeAssets) {
		return false, "", nil
	}
	message := fmt.Sprintf("prefetch terminal failure: failed=%d ready=%d total=%d; %s", failed, ready, len(taskSpec.RuntimeAssets), strings.Join(failedDetails, "; "))
	if len(message) > 1024 {
		message = message[:1024]
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	result, err := tx.ExecContext(ctx, `
		UPDATE jobs SET status='FAILED',revision=revision+1,failed_at=?,error_message=?,last_error=?,updated_at=?
		 WHERE job_id=? AND COALESCE(status,'')=? AND COALESCE(revision,0)=?`, now, message, message, now, jobID, status, revision)
	if err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: fail job: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: check job transition: %w", err)
	}
	if changed != 1 {
		return false, "", nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status='FAILED',completed_at=?,updated_at=?,revision=revision+1 WHERE task_id=? AND status IN ('PENDING','READY')`, now, now, taskID); err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: fail assembly task: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status='CANCELLED',completed_at=?,updated_at=?,revision=revision+1
		WHERE job_id=? AND task_id<>? AND status IN ('PENDING','READY')`, now, now, jobID, taskID); err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: cancel idle tasks: %w", err)
	}
	dialect := sqliteDialect{store: r.store}
	if err := dialect.InsertHistoryTx(ctx, tx, jobID, "FAILED", "", "Job failed [PREFETCH_TERMINAL_FAILURE]: "+message); err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: job history: %w", err)
	}
	if err := dialect.InsertEventTx(ctx, tx, jobID, "job_failed", map[string]interface{}{
		"error_code": "PREFETCH_TERMINAL_FAILURE",
		"error":      message,
	}); err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: job event: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: commit: %w", err)
	}
	return true, message, nil
}

func firstPrefetchIdentity(asset terminalPrefetchAsset) string {
	for _, value := range []string{asset.AssetID, asset.AssetKey, asset.SHA256} {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return "unknown-asset"
}
