package store

import (
	"context"
	"testing"
)

func TestFailInvalidTaskContractTerminalizesJobAndTaskWithEvidence(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/contract-failure.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, err := s.DB().Exec(`CREATE TABLE test_outbox(event_type TEXT,payload TEXT)`); err != nil {
		t.Fatal(err)
	}
	s.SetOutbox(runtimeFailureOutbox{})
	ctx := context.Background()
	const jobID, taskID = "job-invalid-contract", "task-invalid-contract"
	if _, err := s.DB().Exec(`INSERT INTO jobs(job_id,status,revision,created_at,updated_at,migrated_at,request_json)
		VALUES(?, 'RUNNING', 0, '2026-12-10', '2026-12-10', '2026-12-10', '{}')`, jobID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`INSERT INTO tasks(task_id,job_id,status,worker_id,lease_id,created_at,updated_at)
		VALUES(?, ?, 'READY', '', '', '2026-12-10', '2026-12-10')`, taskID, jobID); err != nil {
		t.Fatal(err)
	}
	changed, err := s.FailInvalidTaskContract(ctx, taskID, jobID, "TASK_CONTRACT_INVALID", "source_range_out_of_bounds")
	if err != nil || !changed {
		t.Fatalf("FailInvalidTaskContract() = %v, %v; want changed", changed, err)
	}
	var jobStatus, taskStatus, code, message, completed string
	if err := s.DB().QueryRow(`SELECT status,error_code,error_message,completed_at FROM jobs WHERE job_id=?`, jobID).
		Scan(&jobStatus, &code, &message, &completed); err != nil {
		t.Fatal(err)
	}
	if err := s.DB().QueryRow(`SELECT status FROM tasks WHERE task_id=?`, taskID).Scan(&taskStatus); err != nil {
		t.Fatal(err)
	}
	if jobStatus != "FAILED" || taskStatus != "FAILED" || code != "TASK_CONTRACT_INVALID" || message == "" || completed == "" {
		t.Fatalf("job/task evidence = %s/%s code=%q message=%q completed=%q", jobStatus, taskStatus, code, message, completed)
	}
	replayed, err := s.FailInvalidTaskContract(ctx, taskID, jobID, "TASK_CONTRACT_INVALID", "source_range_out_of_bounds")
	if err != nil || replayed {
		t.Fatalf("idempotent replay = %v, %v; want unchanged", replayed, err)
	}
}

func TestCancelWithSourcePersistsTerminalMetadata(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/cancel-metadata.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, err := s.DB().Exec(`INSERT INTO jobs(job_id,status,revision,created_at,updated_at,migrated_at,request_json)
		VALUES('job-cancel-metadata','RUNNING',0,'2026-12-10','2026-12-10','2026-12-10','{}')`); err != nil {
		t.Fatal(err)
	}
	repo := NewSQLiteJobRepository(s)
	if err := repo.CancelWithSource(context.Background(), "job-cancel-metadata", "operator requested stop", -1, "m2m_api"); err != nil {
		t.Fatal(err)
	}
	job, err := repo.Get(context.Background(), "job-cancel-metadata")
	if err != nil {
		t.Fatal(err)
	}
	if job == nil || job.Status != "CANCELLED" || job.CompletedAt.IsZero() || job.CancelledAt.IsZero() || job.ErrorCode != "JOB_CANCELLED" || job.ErrorMessage != "operator requested stop" || job.CancelReason != "operator requested stop" || job.CancelSource != "m2m_api" {
		t.Fatalf("cancelled job projection = %#v", job)
	}
}
