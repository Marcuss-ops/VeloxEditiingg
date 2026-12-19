package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"velox-server/internal/taskgraph"
	"velox-shared/taskcontract"
)

var _ taskgraph.RuntimeFinalizationQueue = (*SQLiteTaskRepository)(nil)

func (r *SQLiteTaskRepository) RecoverInterruptedRuntimeFinalizations(ctx context.Context) error {
	if r == nil || r.store == nil || r.store.db == nil {
		return fmt.Errorf("runtime finalization queue: task store is not initialized")
	}
	rows, err := r.store.db.QueryContext(ctx, `
		SELECT s.task_id, COALESCE(json_type(s.payload_json,'$.runtime_prepare_task_ids')='array',0)
		FROM task_specs s JOIN tasks t ON t.task_id=s.task_id
		WHERE json_extract(s.payload_json, '$.runtime_finalize_status') = 'RUNNING'
		  AND t.status IN ('PENDING', 'READY') AND (t.worker_id = '' OR t.worker_id IS NULL)`)
	if err != nil {
		return wrapDBInfrastructure("runtime finalization queue recovery", err)
	}
	type interrupted struct {
		taskID          string
		hasPreparations bool
	}
	var tasks []interrupted
	for rows.Next() {
		var task interrupted
		if err := rows.Scan(&task.taskID, &task.hasPreparations); err != nil {
			_ = rows.Close()
			return wrapDBInfrastructure("runtime finalization recovery scan", err)
		}
		tasks = append(tasks, task)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return wrapDBInfrastructure("runtime finalization recovery rows", err)
	}
	if err := rows.Close(); err != nil {
		return wrapDBInfrastructure("runtime finalization recovery close", err)
	}
	for _, task := range tasks {
		state := "QUEUED"
		if task.hasPreparations {
			state = "WAITING_PREPARATION"
		}
		if _, err := r.transitionRuntimeFinalizationStatus(ctx, task.taskID, "RUNNING", state); err != nil {
			return wrapDBInfrastructure("runtime finalization recovery transition", err)
		}
	}
	return nil
}

// ReconcileIncompleteRuntimeFinalizations repairs the narrow lost-update
// state where FINALIZE has a durable success timestamp but its parent task is
// still unclaimable because runtime_assets_pending remained true. It requeues
// the persisted request with a CAS; the normal finalizer revalidates the full
// asset plan before clearing the claim fence.
func (r *SQLiteTaskRepository) ReconcileIncompleteRuntimeFinalizations(ctx context.Context, limit int) (int, error) {
	if r == nil || r.store == nil || r.store.db == nil {
		return 0, fmt.Errorf("runtime finalization reconcile: task store is not initialized")
	}
	if limit <= 0 {
		limit = 32
	}
	rows, err := r.store.db.QueryContext(ctx, `
		SELECT s.task_id
		FROM task_specs s
		JOIN tasks t ON t.task_id=s.task_id
		JOIN jobs j ON j.job_id=t.job_id
		WHERE json_extract(s.payload_json,'$.runtime_finalize_status')='SUCCEEDED'
		  AND COALESCE(json_extract(s.payload_json,'$.runtime_assets_pending'),0)=1
		  AND COALESCE(json_extract(s.payload_json,'$.runtime_finalize_completed_at'),'')<>''
		  AND json_type(s.payload_json,'$.runtime_finalize_request') IS NOT NULL
		  AND t.status IN ('PENDING','READY')
		  AND (t.worker_id='' OR t.worker_id IS NULL)
		  AND UPPER(COALESCE(j.status,'')) NOT IN ('SUCCEEDED','FAILED','CANCELLED','CANCELED')
		ORDER BY t.updated_at ASC,t.task_id ASC LIMIT ?`, limit)
	if err != nil {
		return 0, wrapDBInfrastructure("runtime finalization reconcile list", err)
	}
	var taskIDs []string
	for rows.Next() {
		var taskID string
		if err := rows.Scan(&taskID); err != nil {
			_ = rows.Close()
			return 0, wrapDBInfrastructure("runtime finalization reconcile scan", err)
		}
		taskIDs = append(taskIDs, taskID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, wrapDBInfrastructure("runtime finalization reconcile rows", err)
	}
	if err := rows.Close(); err != nil {
		return 0, wrapDBInfrastructure("runtime finalization reconcile close", err)
	}
	requeued := 0
	for _, taskID := range taskIDs {
		changed, err := r.transitionRuntimeFinalizationStatus(ctx, taskID, "SUCCEEDED", "QUEUED")
		if err != nil {
			return requeued, wrapDBInfrastructure("runtime finalization reconcile transition", err)
		}
		if changed {
			requeued++
		}
	}
	return requeued, nil
}

// ListRuntimeFinalizationCandidates returns tasks whose durable FINALIZE
// request is queued or was interrupted while running. A RUNNING request is
// safe to replay because stock-window outputs are content-addressed and the
// task remains unclaimable while runtime_assets_pending is true.
func (r *SQLiteTaskRepository) ListRuntimeFinalizationCandidates(
	ctx context.Context,
	limit int,
) ([]taskgraph.RuntimeFinalizationCandidate, error) {
	if r == nil || r.store == nil || r.store.db == nil {
		return nil, fmt.Errorf("runtime finalization queue: task store is not initialized")
	}
	if limit <= 0 {
		limit = 32
	}
	rows, err := r.store.db.QueryContext(ctx, `
		SELECT t.task_id, t.job_id
		FROM task_specs s
		JOIN tasks t ON t.task_id = s.task_id
		WHERE (
			json_extract(s.payload_json, '$.runtime_finalize_status') = 'QUEUED'
			OR (json_extract(s.payload_json, '$.runtime_finalize_status') = 'RETRY_WAIT'
			    AND julianday(json_extract(s.payload_json, '$.runtime_finalize_retry_at')) <= julianday('now'))
			OR (json_extract(s.payload_json, '$.runtime_finalize_status') = 'WAITING_PREPARATION'
			    AND NOT EXISTS (
					SELECT 1 FROM json_each(COALESCE(t.depends_on,'[]')) dep
					JOIN tasks prerequisite ON prerequisite.task_id=dep.value
					WHERE prerequisite.status <> 'SUCCEEDED'
				))
			OR (json_extract(s.payload_json, '$.runtime_finalize_status') = 'WAITING_ASSETS'
			    AND julianday(json_extract(s.payload_json, '$.runtime_finalize_retry_at')) <= julianday('now'))
		)
		  AND t.status IN ('PENDING', 'READY')
		  AND (t.worker_id = '' OR t.worker_id IS NULL)
		ORDER BY t.updated_at ASC, t.task_id ASC
		LIMIT ?`, limit)
	if err != nil {
		return nil, wrapDBInfrastructure("runtime finalization queue list", err)
	}
	defer rows.Close()

	candidates := make([]taskgraph.RuntimeFinalizationCandidate, 0, limit)
	for rows.Next() {
		var candidate taskgraph.RuntimeFinalizationCandidate
		if err := rows.Scan(&candidate.TaskID, &candidate.JobID); err != nil {
			return nil, wrapDBInfrastructure("runtime finalization queue scan", err)
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapDBInfrastructure("runtime finalization queue rows", err)
	}
	return candidates, nil
}

// ClaimRuntimeFinalization uses a single conditional UPDATE as the queue's
// compare-and-swap. Multiple Master instances may list the same candidate,
// but only one can move its durable request from QUEUED to RUNNING.
func (r *SQLiteTaskRepository) ClaimRuntimeFinalization(ctx context.Context, taskID string) (bool, error) {
	if r == nil || r.store == nil || r.store.db == nil {
		return false, fmt.Errorf("runtime finalization queue: task store is not initialized")
	}
	if taskID == "" {
		return false, fmt.Errorf("runtime finalization queue: task_id is required")
	}
	claimed, err := r.transitionRuntimeFinalizationStatus(ctx, taskID, "QUEUED", "RUNNING")
	if err != nil || claimed {
		return claimed, err
	}
	claimed, err = r.transitionRuntimeFinalizationStatus(ctx, taskID, "WAITING_PREPARATION", "RUNNING")
	if err != nil || claimed {
		return claimed, err
	}
	claimed, err = r.transitionRuntimeFinalizationStatus(ctx, taskID, "WAITING_ASSETS", "RUNNING")
	if err != nil || claimed {
		return claimed, err
	}
	return r.transitionRuntimeFinalizationStatus(ctx, taskID, "RETRY_WAIT", "RUNNING")
}

func (r *SQLiteTaskRepository) transitionRuntimeFinalizationStatus(ctx context.Context, taskID, from, to string) (bool, error) {
	conn, err := r.store.db.Conn(ctx)
	if err != nil {
		return false, wrapDBInfrastructure("runtime finalization transition connection", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return false, wrapDBInfrastructure("runtime finalization transition begin", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		}
	}()
	var jobID, taskStatus, payloadJSON string
	var specVersion int
	err = conn.QueryRowContext(ctx, `
		SELECT t.job_id, t.status, s.spec_version, COALESCE(s.payload_json, '{}')
		FROM tasks t JOIN task_specs s ON s.task_id=t.task_id
		WHERE t.task_id=? AND (t.worker_id='' OR t.worker_id IS NULL)`, taskID).
		Scan(&jobID, &taskStatus, &specVersion, &payloadJSON)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, wrapDBInfrastructure("runtime finalization transition read", err)
	}
	if taskStatus != string(taskgraph.StatusPending) && taskStatus != string(taskgraph.StatusReady) {
		return false, nil
	}
	payload := make(map[string]interface{})
	if payloadJSON != "" && payloadJSON != "{}" {
		if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
			return false, fmt.Errorf("runtime finalization transition: decode task %q payload: %w", taskID, err)
		}
	}
	if payload["runtime_finalize_status"] != from {
		return false, nil
	}
	if from == "SUCCEEDED" {
		pending, _ := payload["runtime_assets_pending"].(bool)
		completedAt, _ := payload["runtime_finalize_completed_at"].(string)
		if !pending || strings.TrimSpace(completedAt) == "" || payload["runtime_finalize_request"] == nil {
			return false, nil
		}
		var jobStatus string
		if err := conn.QueryRowContext(ctx, `SELECT status FROM jobs WHERE job_id=?`, jobID).Scan(&jobStatus); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return false, nil
			}
			return false, wrapDBInfrastructure("runtime finalization reconcile job status", err)
		}
		switch strings.ToUpper(strings.TrimSpace(jobStatus)) {
		case "SUCCEEDED", "FAILED", "CANCELLED", "CANCELED":
			return false, nil
		}
		count, _ := payload["runtime_finalize_reconcile_count"].(float64)
		payload["runtime_finalize_reconcile_count"] = int(count) + 1
		payload["runtime_finalize_error"] = "reconciler replayed completed FINALIZE while runtime_assets_pending remained true"
	}
	if from == "RETRY_WAIT" {
		retryAt, ok := payload["runtime_finalize_retry_at"].(string)
		if !ok {
			return false, fmt.Errorf("runtime finalization transition: retry time missing for task %s", taskID)
		}
		when, err := time.Parse(time.RFC3339Nano, retryAt)
		if err != nil {
			return false, fmt.Errorf("runtime finalization transition: invalid retry time for task %s: %w", taskID, err)
		}
		if when.After(time.Now().UTC()) {
			return false, nil
		}
	}
	payload["runtime_finalize_status"] = to
	encoded, err := json.Marshal(payload)
	if err != nil {
		return false, fmt.Errorf("runtime finalization transition: encode task %q payload: %w", taskID, err)
	}
	spec := &taskcontract.TaskSpec{Version: specVersion, JobID: jobID, Payload: payload}
	var executorID string
	if err := conn.QueryRowContext(ctx, `SELECT executor_id FROM tasks WHERE task_id=?`, taskID).Scan(&executorID); err != nil {
		return false, wrapDBInfrastructure("runtime finalization transition executor", err)
	}
	spec.ExecutorID = executorID
	hash, err := spec.SpecHash()
	if err != nil {
		return false, fmt.Errorf("runtime finalization transition: hash task %q payload: %w", taskID, err)
	}
	result, err := conn.ExecContext(ctx, `
		UPDATE task_specs SET payload_json=?, spec_hash=?
		WHERE task_id=? AND json_extract(payload_json, '$.runtime_finalize_status')=?`,
		string(encoded), hash, taskID, from)
	if err != nil {
		return false, wrapDBInfrastructure("runtime finalization transition write", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, wrapDBInfrastructure("runtime finalization transition rows", err)
	}
	if changed != 1 {
		return false, nil
	}
	if _, err := conn.ExecContext(ctx, `UPDATE tasks SET updated_at=? WHERE task_id=?`, time.Now().UTC().Format(time.RFC3339), taskID); err != nil {
		return false, wrapDBInfrastructure("runtime finalization transition touch", err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return false, wrapDBInfrastructure("runtime finalization transition commit", err)
	}
	committed = true
	return true, nil
}
