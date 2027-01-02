package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"velox-server/internal/renderfingerprint"
	"velox-server/internal/taskgraph"
	"velox-shared/taskcontract"
)

var _ taskgraph.TaskSpecStore = (*SQLiteTaskRepository)(nil)
var _ taskgraph.RuntimeTaskFinalizer = (*SQLiteTaskRepository)(nil)

var ErrFinalizeKeyReused = errors.New("task spec store: finalize idempotency key reused for a different job or plan")

// stableFinalizePlanHash prefers the canonical hash of the compiled plan
// JSON over the producer-supplied compiled_render_plan_sha256. The producer
// hash changes across release upgrades even for an identical plan; the
// canonical hash is stable for the same input (same key order/whitespace
// independence) and keeps the finalize idempotency key from conflicting
// after an upgrade.
func stableFinalizePlanHash(payload map[string]interface{}) string {
	if raw, ok := payload["compiled_render_plan_json"].(string); ok && strings.TrimSpace(raw) != "" {
		if hash, err := renderfingerprint.CanonicalSHA256(raw); err == nil {
			return hash
		}
	}
	planSHA, _ := payload["compiled_render_plan_sha256"].(string)
	return planSHA
}

func (r *SQLiteTaskRepository) GetTaskSpecPayload(ctx context.Context, taskID string) (map[string]interface{}, error) {
	if r == nil || r.store == nil || r.store.db == nil {
		return nil, fmt.Errorf("task spec store: not initialized")
	}
	var encoded string
	if err := r.store.db.QueryRowContext(ctx, `SELECT COALESCE(payload_json, '{}') FROM task_specs WHERE task_id = ?`, taskID).Scan(&encoded); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("task spec store: task %q not found", taskID)
		}
		return nil, wrapDBInfrastructure("task spec read", err)
	}
	payload := make(map[string]interface{})
	if encoded != "" && encoded != "{}" {
		if err := json.Unmarshal([]byte(encoded), &payload); err != nil {
			return nil, fmt.Errorf("task spec store: decode task %q payload: %w", taskID, err)
		}
	}
	return payload, nil
}

// MergeTaskSpecPayload applies a top-level runtime patch to the existing
// renderer payload. The task identity is deliberately unchanged: this is the
// PREPARE -> FINALIZE transition of one job, not a second enqueue.
//
// Only PENDING and READY tasks can be finalized. Once a worker has leased the
// task, changing its immutable render input would make the attempt ambiguous.
func (r *SQLiteTaskRepository) MergeTaskSpecPayload(ctx context.Context, taskID string, patch map[string]interface{}) (map[string]interface{}, error) {
	return r.mergeTaskSpecPayload(ctx, taskID, "", patch, nil)
}

// MergeTaskSpecPayloadWithPhaseBoundaries commits durable phase markers in the
// same SQLite transaction as the payload transition. Event keys make retries
// idempotent while recorded_at remains the Master clock for interval analysis.
func (r *SQLiteTaskRepository) MergeTaskSpecPayloadWithPhaseBoundaries(ctx context.Context, taskID string, patch map[string]interface{}, boundaries []JobPhaseBoundary) (map[string]interface{}, error) {
	return r.mergeTaskSpecPayload(ctx, taskID, "", patch, boundaries)
}

// FinalizeTaskSpec atomically updates the renderer payload and the executor
// selected from that finalized payload. FINALIZE runs before a worker can
// claim the task, so routing can move from source-aware slice to certified
// fragment copy without exposing a mixed task/spec identity.
func (r *SQLiteTaskRepository) FinalizeTaskSpec(ctx context.Context, taskID, executorID string, patch map[string]interface{}) (map[string]interface{}, error) {
	if executorID == "" {
		return nil, fmt.Errorf("task spec store: finalized executor_id is required")
	}
	return r.mergeTaskSpecPayload(ctx, taskID, executorID, patch, nil)
}

// FinalizeTaskSpecWithPhaseBoundaries records FINALIZE/APMISSION boundaries
// atomically with the finalized payload and executor selection.
func (r *SQLiteTaskRepository) FinalizeTaskSpecWithPhaseBoundaries(ctx context.Context, taskID, executorID string, patch map[string]interface{}, boundaries []JobPhaseBoundary) (map[string]interface{}, error) {
	if executorID == "" {
		return nil, fmt.Errorf("task spec store: finalized executor_id is required")
	}
	return r.mergeTaskSpecPayload(ctx, taskID, executorID, patch, boundaries)
}

func (r *SQLiteTaskRepository) mergeTaskSpecPayload(ctx context.Context, taskID, executorID string, patch map[string]interface{}, boundaries []JobPhaseBoundary) (map[string]interface{}, error) {
	if r == nil || r.store == nil || r.store.db == nil {
		return nil, fmt.Errorf("task spec store: not initialized")
	}
	if taskID == "" {
		return nil, fmt.Errorf("task spec store: task_id is required")
	}
	if patch == nil {
		return nil, fmt.Errorf("task spec store: patch is required")
	}

	// Acquire SQLite's write reservation before reading the task/spec rows.
	// A deferred transaction can read a WAL snapshot, lose a race to the
	// future-asset planner (or another writer), then fail immediately with
	// SQLITE_BUSY_SNAPSHOT when it upgrades to a write transaction. FINALIZE
	// must be atomic with respect to leasing and planner writes, so begin an
	// IMMEDIATE transaction on a pinned connection before the read.
	conn, err := r.store.db.Conn(ctx)
	if err != nil {
		return nil, wrapDBInfrastructure("task spec merge connection", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return nil, wrapDBInfrastructure("task spec merge begin immediate", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		}
	}()

	var jobID, currentExecutorID, status, payloadJSON string
	var revision int
	var specVersion int
	err = conn.QueryRowContext(ctx, `
		SELECT t.job_id, t.executor_id, t.status, t.revision,
		       s.spec_version, COALESCE(s.payload_json, '{}')
		FROM tasks t JOIN task_specs s ON s.task_id = t.task_id
		WHERE t.task_id = ?`, taskID).Scan(&jobID, &currentExecutorID, &status, &revision, &specVersion, &payloadJSON)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("task spec store: task %q not found", taskID)
		}
		return nil, wrapDBInfrastructure("task spec merge read", err)
	}
	if status != string(taskgraph.StatusPending) && status != string(taskgraph.StatusReady) {
		return nil, fmt.Errorf("task spec store: task %q is %s; runtime payload is already leased", taskID, status)
	}
	updateExecutor := executorID != ""
	if !updateExecutor {
		executorID = currentExecutorID
	}

	payload := make(map[string]interface{})
	if payloadJSON != "" && payloadJSON != "{}" {
		if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
			return nil, fmt.Errorf("task spec store: decode task %q payload: %w", taskID, err)
		}
	}
	for key, value := range patch {
		if value == nil {
			delete(payload, key)
			continue
		}
		payload[key] = value
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("task spec store: encode task %q payload: %w", taskID, err)
	}

	// task_specs historically stores the complete spec hash but only keeps the
	// renderer payload columns. Recompute the canonical hash over the updated
	// renderer-visible spec so integrity checks never point at stale bytes.
	spec := &taskcontract.TaskSpec{
		Version:    specVersion,
		JobID:      jobID,
		ExecutorID: executorID,
		Payload:    payload,
	}
	hash, err := spec.SpecHash()
	if err != nil {
		return nil, fmt.Errorf("task spec store: hash task %q payload: %w", taskID, err)
	}
	var result sql.Result
	if updateExecutor {
		result, err = conn.ExecContext(ctx,
			`UPDATE task_specs SET payload_json = ?, spec_hash = ?, executor_id = ? WHERE task_id = ?`,
			string(encoded), hash, executorID, taskID)
	} else {
		result, err = conn.ExecContext(ctx,
			`UPDATE task_specs SET payload_json = ?, spec_hash = ? WHERE task_id = ?`,
			string(encoded), hash, taskID)
	}
	if err != nil {
		return nil, wrapDBInfrastructure("task spec merge write", err)
	}
	if rows, err := result.RowsAffected(); err != nil || rows != 1 {
		if err != nil {
			return nil, wrapDBInfrastructure("task spec merge rows", err)
		}
		return nil, fmt.Errorf("task spec store: task %q disappeared during update", taskID)
	}
	if updateExecutor {
		if _, err := conn.ExecContext(ctx, `UPDATE tasks SET executor_id = ? WHERE task_id = ? AND status IN ('PENDING','READY')`, executorID, taskID); err != nil {
			return nil, wrapDBInfrastructure("task spec merge executor", err)
		}
	}
	if finalizeKey, _ := payload["runtime_finalize_idempotency_key"].(string); strings.TrimSpace(finalizeKey) != "" {
		finalizeKey = strings.TrimSpace(finalizeKey)
		planSHA := stableFinalizePlanHash(payload)
		var existingJob, existingTask, existingPlan string
		lookupErr := conn.QueryRowContext(ctx, `SELECT job_id,task_id,plan_sha256 FROM job_finalize_keys WHERE idempotency_key=?`, finalizeKey).Scan(&existingJob, &existingTask, &existingPlan)
		if lookupErr == nil {
			planChanged := existingPlan != "" && planSHA != "" && !strings.EqualFold(existingPlan, planSHA)
			finalizeStatus, _ := payload["runtime_finalize_status"].(string)
			finalizerCommitted := strings.EqualFold(strings.TrimSpace(finalizeStatus), "SUCCEEDED")
			if existingJob != jobID || existingTask != taskID || planChanged && !finalizerCommitted {
				return nil, ErrFinalizeKeyReused
			}
			// The durable finalizer can certify and rewrite source bindings in the
			// same task's compiled plan before committing it. That is a valid
			// PREPARE -> FINALIZE transition, not reuse of the external idempotency
			// key. Keep rejecting cross-job/task reuse and plan changes that are not
			// part of a successful finalizer commit.
		} else if errors.Is(lookupErr, sql.ErrNoRows) {
			if _, err := conn.ExecContext(ctx, `INSERT INTO job_finalize_keys(idempotency_key,job_id,task_id,plan_sha256,created_at) VALUES(?,?,?,?,?)`, finalizeKey, jobID, taskID, planSHA, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
				return nil, wrapDBInfrastructure("task spec finalize key insert", err)
			}
		} else {
			return nil, wrapDBInfrastructure("task spec finalize key lookup", lookupErr)
		}
	}
	if _, err := conn.ExecContext(ctx, `UPDATE tasks SET updated_at = ? WHERE task_id = ? AND status IN ('PENDING','READY')`, time.Now().UTC().Format(time.RFC3339), taskID); err != nil {
		return nil, wrapDBInfrastructure("task spec merge touch task", err)
	}
	for _, boundary := range boundaries {
		boundary.EventKey = strings.TrimSpace(boundary.EventKey)
		boundary.Phase = strings.TrimSpace(boundary.Phase)
		if boundary.EventKey == "" || boundary.Phase == "" {
			return nil, fmt.Errorf("task spec store: phase boundary event key and phase are required")
		}
		outcome := strings.TrimSpace(boundary.Outcome)
		if outcome == "" {
			outcome = "ok"
		}
		if _, err := conn.ExecContext(ctx, `
			INSERT OR IGNORE INTO job_phase_timings
			(job_id,task_id,attempt_id,worker_id,run_id,phase,duration_ms,outcome,plan_sha256,recorded_at,event_key,revision,missing_assets)
			VALUES(?,?, '', '', ?, ?, 0, ?, ?, ?, ?, ?, ?)`,
			jobID, taskID, jobID, boundary.Phase, outcome, boundary.PlanSHA256,
			time.Now().UTC().Format(time.RFC3339Nano), boundary.EventKey, revision, boundary.MissingAssets); err != nil {
			return nil, wrapDBInfrastructure("task spec merge phase boundary", err)
		}
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return nil, wrapDBInfrastructure("task spec merge commit", err)
	}
	committed = true
	return payload, nil
}
