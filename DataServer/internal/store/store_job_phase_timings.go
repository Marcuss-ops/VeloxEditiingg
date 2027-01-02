package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type JobPhaseTiming struct {
	JobID         string `json:"job_id"`
	TaskID        string `json:"task_id,omitempty"`
	AttemptID     string `json:"attempt_id,omitempty"`
	WorkerID      string `json:"worker_id,omitempty"`
	RunID         string `json:"run_id,omitempty"`
	Phase         string `json:"phase"`
	DurationMS    int64  `json:"duration_ms"`
	Outcome       string `json:"outcome"`
	PlanSHA256    string `json:"plan_sha256,omitempty"`
	RecordedAt    string `json:"recorded_at"`
	EventKey      string `json:"event_key,omitempty"`
	Revision      int    `json:"revision,omitempty"`
	MissingAssets int    `json:"missing_assets,omitempty"`
}

// JobPhaseBoundary is a durable state-transition marker. A boundary is stored
// with the task-spec mutation that made it true and deduplicated by EventKey.
type JobPhaseBoundary struct {
	EventKey      string
	Phase         string
	Outcome       string
	PlanSHA256    string
	MissingAssets int
}

// RecordJobPhaseBoundary stores a rejected or externally observed boundary
// that does not mutate task state. State-changing boundaries should instead
// use MergeTaskSpecPayloadWithPhaseBoundaries/FinalizeTaskSpecWithPhaseBoundaries.
func (s *SQLiteStore) RecordJobPhaseBoundary(ctx context.Context, jobID, taskID string, boundary JobPhaseBoundary) error {
	if s == nil || s.db == nil || strings.TrimSpace(jobID) == "" || strings.TrimSpace(taskID) == "" {
		return fmt.Errorf("job phase boundary: store, job_id and task_id are required")
	}
	boundary.EventKey = strings.TrimSpace(boundary.EventKey)
	boundary.Phase = strings.TrimSpace(boundary.Phase)
	if boundary.EventKey == "" || boundary.Phase == "" {
		return fmt.Errorf("job phase boundary: event key and phase are required")
	}
	outcome := strings.TrimSpace(boundary.Outcome)
	if outcome == "" {
		outcome = "ok"
	}
	result, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO job_phase_timings
		(job_id,task_id,attempt_id,worker_id,run_id,phase,duration_ms,outcome,plan_sha256,recorded_at,event_key,revision,missing_assets)
		SELECT ?, ?, '', '', ?, ?, 0, ?, ?, ?, ?, t.revision, ?
		FROM tasks t WHERE t.task_id=? AND t.job_id=?`,
		jobID, taskID, jobID, boundary.Phase, outcome, boundary.PlanSHA256,
		time.Now().UTC().Format(time.RFC3339Nano), boundary.EventKey, boundary.MissingAssets, taskID, jobID)
	if err != nil {
		return fmt.Errorf("job phase boundary: insert: %w", err)
	}
	if rows, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("job phase boundary: rows affected: %w", err)
	} else if rows == 0 {
		var exists int
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM job_phase_timings WHERE event_key=?`, boundary.EventKey).Scan(&exists); err != nil {
			return fmt.Errorf("job phase boundary: idempotency lookup: %w", err)
		}
		if exists == 0 {
			return fmt.Errorf("job phase boundary: task %s does not belong to job %s", taskID, jobID)
		}
	}
	return nil
}

func (s *SQLiteStore) RecordJobPhaseTiming(ctx context.Context, timing JobPhaseTiming) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("job phase timing: store not initialized")
	}
	timing.JobID = strings.TrimSpace(timing.JobID)
	timing.Phase = strings.TrimSpace(timing.Phase)
	if timing.JobID == "" || timing.Phase == "" || timing.DurationMS < 0 {
		return fmt.Errorf("job phase timing: job_id, phase and non-negative duration are required")
	}
	if timing.Outcome == "" {
		timing.Outcome = "ok"
	}
	if timing.RecordedAt == "" {
		timing.RecordedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO job_phase_timings(job_id,task_id,attempt_id,worker_id,run_id,phase,duration_ms,outcome,plan_sha256,recorded_at,event_key,revision,missing_assets) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		timing.JobID, timing.TaskID, timing.AttemptID, timing.WorkerID, timing.RunID, timing.Phase, timing.DurationMS, timing.Outcome, timing.PlanSHA256, timing.RecordedAt, timing.EventKey, timing.Revision, timing.MissingAssets)
	if err != nil {
		return fmt.Errorf("job phase timing: insert: %w", err)
	}
	return nil
}

func (s *SQLiteStore) ListJobPhaseTimings(ctx context.Context, jobID string, limit int) ([]JobPhaseTiming, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("job phase timing: store not initialized")
	}
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT job_id,task_id,attempt_id,worker_id,run_id,phase,duration_ms,outcome,plan_sha256,recorded_at,event_key,revision,missing_assets FROM job_phase_timings WHERE job_id=? ORDER BY recorded_at DESC,timing_id DESC LIMIT ?`, strings.TrimSpace(jobID), limit)
	if err != nil {
		return nil, fmt.Errorf("job phase timing: list: %w", err)
	}
	defer rows.Close()
	var result []JobPhaseTiming
	for rows.Next() {
		var timing JobPhaseTiming
		var taskID, attemptID, workerID, runID, planSHA sql.NullString
		if err := rows.Scan(&timing.JobID, &taskID, &attemptID, &workerID, &runID, &timing.Phase, &timing.DurationMS, &timing.Outcome, &planSHA, &timing.RecordedAt, &timing.EventKey, &timing.Revision, &timing.MissingAssets); err != nil {
			return nil, fmt.Errorf("job phase timing: scan: %w", err)
		}
		timing.TaskID, timing.AttemptID, timing.WorkerID, timing.RunID, timing.PlanSHA256 = taskID.String, attemptID.String, workerID.String, runID.String, planSHA.String
		result = append(result, timing)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("job phase timing: iterate: %w", err)
	}
	return result, nil
}
