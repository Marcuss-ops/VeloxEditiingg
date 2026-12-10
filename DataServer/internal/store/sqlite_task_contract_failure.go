package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"velox-shared/contract/domain"
)

var ErrTaskContractFailureNotEligible = errors.New("task contract failure is no longer eligible")

// FailInvalidTaskContract atomically terminalizes a not-yet-leased task and
// its owning job. It is intentionally limited to PENDING/READY tasks: once a
// worker owns an attempt, that attempt's normal result path is authoritative.
func (s *SQLiteStore) FailInvalidTaskContract(ctx context.Context, taskID, jobID, code, detail string) (bool, error) {
	if s == nil || s.db == nil || strings.TrimSpace(taskID) == "" || strings.TrimSpace(jobID) == "" {
		return false, errors.New("task contract failure: initialized store, task ID and job ID are required")
	}
	code = strings.TrimSpace(code)
	if code == "" {
		code = "TASK_CONTRACT_INVALID"
	}
	detail = strings.TrimSpace(detail)
	if detail == "" {
		detail = "executor task contract validation failed"
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("task contract failure begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var status, existingCode string
	if err := tx.QueryRowContext(ctx, `SELECT UPPER(COALESCE(status,'')),COALESCE(error_code,'') FROM jobs WHERE job_id=?`, jobID).Scan(&status, &existingCode); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrTaskContractFailureNotEligible
		}
		return false, fmt.Errorf("task contract failure job status: %w", err)
	}
	if status == "FAILED" && existingCode == code {
		var taskStatus string
		if err := tx.QueryRowContext(ctx, `SELECT UPPER(COALESCE(status,'')) FROM tasks WHERE task_id=? AND job_id=?`, taskID, jobID).Scan(&taskStatus); err == nil && taskStatus == "FAILED" {
			return false, nil
		}
	}
	if status == "SUCCEEDED" || status == "FAILED" || status == "CANCELLED" || status == "CANCELED" {
		return false, ErrTaskContractFailureNotEligible
	}
	now := nowRFC3339()
	res, err := tx.ExecContext(ctx, `UPDATE tasks SET status='FAILED',completed_at=?,worker_id='',lease_id='',
		lease_expires_at=NULL,revision=revision+1,updated_at=?
		WHERE task_id=? AND job_id=? AND status IN ('PENDING','READY') AND COALESCE(worker_id,'')=''`,
		now, now, taskID, jobID)
	if err != nil {
		return false, fmt.Errorf("task contract failure task update: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("task contract failure task rows: %w", err)
	}
	if n == 0 {
		var taskStatus string
		err := tx.QueryRowContext(ctx, `SELECT UPPER(COALESCE(status,'')) FROM tasks WHERE task_id=? AND job_id=?`, taskID, jobID).Scan(&taskStatus)
		if errors.Is(err, sql.ErrNoRows) || taskStatus != "FAILED" {
			return false, ErrTaskContractFailureNotEligible
		}
		return false, nil
	}
	res, err = tx.ExecContext(ctx, `UPDATE jobs SET status='FAILED',completed_at=?,updated_at=?,
		error_code=?,error_message=?,last_error=?,failed_at=?,revision=COALESCE(revision,0)+1
		WHERE job_id=? AND UPPER(COALESCE(status,'')) NOT IN ('SUCCEEDED','FAILED','CANCELLED','CANCELED')`,
		now, now, code, detail, detail, now, jobID)
	if err != nil {
		return false, fmt.Errorf("task contract failure job update: %w", err)
	}
	n, err = res.RowsAffected()
	if err != nil || n != 1 {
		if err != nil {
			return false, fmt.Errorf("task contract failure job rows: %w", err)
		}
		return false, ErrTaskContractFailureNotEligible
	}
	d := sqliteDialect{store: s}
	if err := d.InsertHistoryTx(ctx, tx, jobID, "FAILED", "", "Job failed ["+code+"]: "+detail); err != nil {
		return false, fmt.Errorf("task contract failure history: %w", err)
	}
	if err := d.InsertEventTx(ctx, tx, jobID, "job_failed", map[string]interface{}{"error_code": code, "error": detail, "task_id": taskID}); err != nil {
		return false, fmt.Errorf("task contract failure event: %w", err)
	}
	payload, err := json.Marshal(map[string]interface{}{"job_id": jobID, "error_code": code, "error": detail, "task_id": taskID})
	if err != nil {
		return false, fmt.Errorf("task contract failure payload: %w", err)
	}
	if err := d.EmitOutboxTx(ctx, tx, "job", jobID, string(domain.EventJobFailed), payload); err != nil {
		return false, fmt.Errorf("task contract failure outbox: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("task contract failure commit: %w", err)
	}
	return true, nil
}
