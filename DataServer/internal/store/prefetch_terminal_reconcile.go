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
	AssetID   string `json:"asset_id"`
	AssetKey  string `json:"asset_key"`
	SHA256    string `json:"sha256"`
	SourceURI string `json:"source_uri"`
}

// FailStalledPrefetchJob terminalizes a finalized prefetch job after maxAge
// without task or asset-download activity. It deliberately waits while any
// task is leased/running or while a worker has reported recent transfer
// progress. The status transition and per-asset failure evidence are committed
// together so GET /prefetch cannot observe a failed job with stale pending
// items.
func (r *SQLiteTaskRepository) FailStalledPrefetchJob(ctx context.Context, jobID string, maxAge time.Duration) (bool, string, error) {
	if r == nil || r.store == nil || r.store.db == nil || strings.TrimSpace(jobID) == "" || maxAge <= 0 {
		return false, "", fmt.Errorf("prefetch watchdog: store, job_id, and positive max age are required")
	}
	tx, err := r.store.db.BeginTx(ctx, nil)
	if err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: begin: %w", err)
	}
	defer tx.Rollback()

	var status string
	var revision int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(status,''),COALESCE(revision,0) FROM jobs WHERE job_id=?`, jobID).Scan(&status, &revision); err != nil {
		if err == sql.ErrNoRows {
			return false, "", nil
		}
		return false, "", fmt.Errorf("prefetch watchdog: load job: %w", err)
	}
	if jobs.JobStatus(status).IsTerminal() || !jobs.CanTransition(jobs.JobStatus(status), jobs.StatusFailed) {
		return false, "", nil
	}

	var taskID, taskStatus, taskPayload, taskUpdatedAt string
	err = tx.QueryRowContext(ctx, `
		SELECT t.task_id,t.status,COALESCE(s.payload_json,'{}'),COALESCE(t.updated_at,'')
		  FROM tasks t JOIN task_specs s ON s.task_id=t.task_id
		 WHERE t.job_id=? AND t.executor_id='video.assemble.copy.v1'
	 ORDER BY t.created_at DESC,t.task_id LIMIT 1`, jobID).
		Scan(&taskID, &taskStatus, &taskPayload, &taskUpdatedAt)
	if err != nil {
		if err == sql.ErrNoRows {
			return false, "", nil
		}
		return false, "", fmt.Errorf("prefetch watchdog: load assembly task: %w", err)
	}
	if taskStatus != "PENDING" && taskStatus != "READY" {
		return false, "", nil
	}
	var spec struct {
		RuntimeFinalizeStatus    string                  `json:"runtime_finalize_status"`
		RuntimeFinalizeCompleted string                  `json:"runtime_finalize_completed_at"`
		RuntimeAssetsPending     bool                    `json:"runtime_assets_pending"`
		RuntimeAssets            []terminalPrefetchAsset `json:"runtime_assets"`
	}
	if err := json.Unmarshal([]byte(taskPayload), &spec); err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: decode task spec: %w", err)
	}
	finalizedAt, err := time.Parse(time.RFC3339Nano, spec.RuntimeFinalizeCompleted)
	if err != nil || len(spec.RuntimeAssets) == 0 || !spec.RuntimeAssetsPending || (spec.RuntimeFinalizeStatus != "SUCCEEDED" && spec.RuntimeFinalizeCompleted == "") {
		return false, "", nil
	}
	now := time.Now().UTC()
	cutoff := now.Add(-maxAge)
	if finalizedAt.After(cutoff) || prefetchTimestampIsRecent(taskUpdatedAt, cutoff) {
		return false, "", nil
	}
	var activeTasks int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE job_id=? AND status IN ('LEASED','RUNNING')`, jobID).Scan(&activeTasks); err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: count active tasks: %w", err)
	}
	if activeTasks != 0 {
		return false, "", nil
	}
	var lastDownload sql.NullString
	if err := tx.QueryRowContext(ctx, `
		SELECT MAX(d.updated_at) FROM job_asset_refs r
		 JOIN worker_asset_downloads d ON d.worker_id=r.worker_id AND d.asset_key=r.asset_key
		 WHERE r.job_id=?`, jobID).Scan(&lastDownload); err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: read transfer activity: %w", err)
	}
	if lastDownload.Valid && prefetchTimestampIsRecent(lastDownload.String, cutoff) {
		return false, "", nil
	}
	var lastEvent sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT MAX(timestamp) FROM job_events WHERE job_id=? AND event LIKE 'prefetch.%'`, jobID).Scan(&lastEvent); err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: read lifecycle activity: %w", err)
	}
	if lastEvent.Valid && prefetchTimestampIsRecent(lastEvent.String, cutoff) {
		return false, "", nil
	}

	failedAssets := 0
	for _, asset := range spec.RuntimeAssets {
		state, _, _, _, found, err := loadTerminalPrefetchAssetState(ctx, tx, jobID, asset)
		if err != nil {
			return false, "", err
		}
		if !found || (state != "READY" && state != "CACHE_HIT" && state != "FAILED" && state != "CANCELLED") {
			failedAssets++
		}
	}
	if failedAssets == 0 {
		// Fully prepared jobs are handled by the finalize/dispatch reconciler.
		return false, "", nil
	}

	message := fmt.Sprintf("prefetch watchdog expired after %s with zero active tasks and no asset progress", maxAge.Round(time.Second))
	changed, err := tx.ExecContext(ctx, `UPDATE jobs SET status='FAILED',revision=revision+1,failed_at=?,completed_at=?,error_code='ASSET_PREPARATION_FAILED',error_message=?,last_error=?,updated_at=? WHERE job_id=? AND COALESCE(status,'')=? AND COALESCE(revision,0)=?`, now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), message, message, now.Format(time.RFC3339Nano), jobID, status, revision)
	if err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: fail job: %w", err)
	}
	rows, err := changed.RowsAffected()
	if err != nil || rows != 1 {
		if err != nil {
			return false, "", fmt.Errorf("prefetch watchdog: check job transition: %w", err)
		}
		return false, "", nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status='FAILED',completed_at=?,updated_at=?,revision=revision+1 WHERE task_id=? AND status IN ('PENDING','READY')`, now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), taskID); err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: fail assembly task: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET status='CANCELLED',completed_at=?,updated_at=?,revision=revision+1 WHERE job_id=? AND task_id<>? AND status IN ('PENDING','READY')`, now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), jobID, taskID); err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: cancel idle tasks: %w", err)
	}
	dialect := sqliteDialect{store: r.store}
	if err := dialect.InsertHistoryTx(ctx, tx, jobID, "FAILED", "", "Job failed [ASSET_PREPARATION_FAILED]: "+message); err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: job history: %w", err)
	}
	for _, asset := range spec.RuntimeAssets {
		state, errorCode, errorDetail, httpStatus, found, err := loadTerminalPrefetchAssetState(ctx, tx, jobID, asset)
		if err != nil {
			return false, "", err
		}
		if found && (state == "READY" || state == "CACHE_HIT") {
			continue
		}
		if !found || (state != "FAILED" && state != "CANCELLED") {
			errorCode = "ASSET_PREPARATION_FAILED"
			errorDetail = message
		}
		errorMessage := strings.TrimSpace(errorDetail)
		if errorMessage == "" {
			errorMessage = strings.TrimSpace(errorCode)
		}
		if err := dialect.InsertEventTx(ctx, tx, jobID, "prefetch.asset_failed", map[string]interface{}{
			"asset_id": asset.AssetID, "asset_key": asset.AssetKey, "sha256": strings.TrimPrefix(asset.SHA256, "sha256:"),
			"source_uri": asset.SourceURI, "state": "FAILED", "error_code": errorCode,
			"error_detail": errorDetail, "error": errorMessage, "http_status": httpStatus,
		}); err != nil {
			return false, "", fmt.Errorf("prefetch watchdog: asset event for %q: %w", asset.AssetID, err)
		}
	}
	if err := dialect.InsertEventTx(ctx, tx, jobID, "job_failed", map[string]interface{}{"error_code": "ASSET_PREPARATION_FAILED", "error": message}); err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: job event: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, "", fmt.Errorf("prefetch watchdog: commit: %w", err)
	}
	return true, message, nil
}

func prefetchTimestampIsRecent(raw string, cutoff time.Time) bool {
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw))
	return err == nil && !t.Before(cutoff)
}

func loadTerminalPrefetchAssetState(ctx context.Context, tx *sql.Tx, jobID string, asset terminalPrefetchAsset) (state, errorCode, errorDetail string, httpStatus int, found bool, err error) {
	for _, alias := range []string{asset.AssetID, asset.AssetKey, asset.SHA256} {
		alias = strings.TrimSpace(alias)
		if alias == "" {
			continue
		}
		err = tx.QueryRowContext(ctx, `SELECT d.state,d.error_code,d.error_detail,d.http_status FROM job_asset_refs r JOIN worker_asset_downloads d ON d.worker_id=r.worker_id AND d.asset_key=r.asset_key WHERE r.job_id=? AND (r.asset_id=? OR r.asset_key=? OR d.asset_id=? OR d.sha256=?) ORDER BY d.updated_at DESC,d.received_at DESC LIMIT 1`, jobID, alias, alias, alias, strings.TrimPrefix(alias, "sha256:")).Scan(&state, &errorCode, &errorDetail, &httpStatus)
		if err == nil {
			return strings.ToUpper(strings.TrimSpace(state)), errorCode, errorDetail, httpStatus, true, nil
		}
		if err != sql.ErrNoRows {
			return "", "", "", 0, false, fmt.Errorf("prefetch watchdog: load asset %q state: %w", asset.AssetID, err)
		}
	}
	return "", "", "", 0, false, nil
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
				failedDetails = append(failedDetails, fmt.Sprintf("asset_id=%s sha256=%s: %s", strings.TrimSpace(asset.AssetID), strings.TrimSpace(asset.SHA256), detail))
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
		UPDATE jobs SET status='FAILED',revision=revision+1,failed_at=?,completed_at=?,error_code='ASSET_PREPARATION_FAILED',error_message=?,last_error=?,updated_at=?
		 WHERE job_id=? AND COALESCE(status,'')=? AND COALESCE(revision,0)=?`, now, now, message, message, now, jobID, status, revision)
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
	if err := dialect.InsertHistoryTx(ctx, tx, jobID, "FAILED", "", "Job failed [ASSET_PREPARATION_FAILED]: "+message); err != nil {
		return false, "", fmt.Errorf("prefetch terminal reconcile: job history: %w", err)
	}
	if err := dialect.InsertEventTx(ctx, tx, jobID, "job_failed", map[string]interface{}{
		"error_code": "ASSET_PREPARATION_FAILED",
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
