package store

import (
	"context"
	"testing"
	"time"

	"velox-server/internal/jobs"
)

func TestCancelTerminalizesActiveTasksAndAttemptsAtomically(t *testing.T) {
	store, db := openStaleReconcilerTestDB(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.Exec(`
		INSERT INTO jobs (job_id,status,max_retries,revision,created_at,updated_at,migrated_at)
		VALUES ('job-cancel-active','RUNNING',3,0,?,?,?)`, now, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		INSERT INTO tasks (task_id,job_id,status,revision,attempt_count,worker_id,lease_id,lease_expires_at,created_at,updated_at)
		VALUES ('task-cancel-active','job-cancel-active','LEASED',4,1,'worker-1','lease-1',?,?,?)`, now, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		INSERT INTO task_attempts (id,task_id,job_id,attempt_number,worker_id,lease_id,status,report_version,created_at,updated_at)
		VALUES ('attempt-cancel-active','task-cancel-active','job-cancel-active',1,'worker-1','lease-1','RUNNING',0,?,?)`, now, now); err != nil {
		t.Fatal(err)
	}

	repo := NewSQLiteJobRepository(store)
	if err := repo.Cancel(context.Background(), "job-cancel-active", "restart cleanup", -1); err != nil {
		t.Fatalf("Cancel: %v", err)
	}

	var taskStatus, workerID, leaseID string
	if err := db.QueryRow(`SELECT status,worker_id,lease_id FROM tasks WHERE task_id='task-cancel-active'`).Scan(&taskStatus, &workerID, &leaseID); err != nil {
		t.Fatal(err)
	}
	if taskStatus != "CANCELLED" || workerID != "" || leaseID != "" {
		t.Fatalf("task after cancel = status=%q worker=%q lease=%q", taskStatus, workerID, leaseID)
	}

	var attemptStatus, errorCode string
	if err := db.QueryRow(`SELECT status,error_code FROM task_attempts WHERE id='attempt-cancel-active'`).Scan(&attemptStatus, &errorCode); err != nil {
		t.Fatal(err)
	}
	if attemptStatus != "CANCELLED" || errorCode != "TASK_CANCELLED" {
		t.Fatalf("attempt after cancel = status=%q error_code=%q", attemptStatus, errorCode)
	}

	var reason, source, cancelledAt, completedAt string
	if err := db.QueryRow(`SELECT cancel_reason,cancel_source,cancelled_at,completed_at FROM jobs WHERE job_id='job-cancel-active'`).
		Scan(&reason, &source, &cancelledAt, &completedAt); err != nil {
		t.Fatal(err)
	}
	if reason != "restart cleanup" || source != jobs.CancelSourceOwner {
		t.Fatalf("cancel provenance = reason=%q source=%q", reason, source)
	}
	if cancelledAt == "" || completedAt == "" {
		t.Fatalf("cancel timestamps = cancelled_at=%q completed_at=%q, want both stamped", cancelledAt, completedAt)
	}
}

func TestCancelWithReasonPersistsStructuredProvenance(t *testing.T) {
	store, db := openStaleReconcilerTestDB(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.Exec(`
		INSERT INTO jobs (job_id,status,max_retries,revision,created_at,updated_at,migrated_at)
		VALUES ('job-cancel-typed','RUNNING',3,4,?,?,?)`, now, now, now); err != nil {
		t.Fatal(err)
	}

	repo := NewSQLiteJobRepository(store)
	err := repo.CancelWithReason(context.Background(), "job-cancel-typed", jobs.CancelCommand{
		Reason: "ASSET_PREPARATION_FAILED",
		Source: jobs.CancelSourceAssetPreparation,
		Actor:  "worker-57",
	}, 4)
	if err != nil {
		t.Fatalf("CancelWithReason: %v", err)
	}

	var reason, source, completedAt string
	if err := db.QueryRow(`SELECT cancel_reason,cancel_source,completed_at FROM jobs WHERE job_id='job-cancel-typed'`).
		Scan(&reason, &source, &completedAt); err != nil {
		t.Fatal(err)
	}
	if reason != "ASSET_PREPARATION_FAILED" || source != jobs.CancelSourceAssetPreparation {
		t.Fatalf("provenance = reason=%q source=%q", reason, source)
	}
	if completedAt == "" {
		t.Fatal("CancelWithReason did not stamp completed_at")
	}
	if err := repo.CancelWithReason(context.Background(), "job-cancel-typed", jobs.CancelCommand{Reason: ""}, 4); err == nil {
		t.Fatal("CancelWithReason accepted an empty reason")
	}
}

func TestCancelIdempotentRetryTerminalizesLateChildTask(t *testing.T) {
	store, db := openStaleReconcilerTestDB(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.Exec(`
		INSERT INTO jobs (job_id,status,max_retries,revision,created_at,updated_at,migrated_at)
		VALUES ('job-cancel-retry','CANCELLED',3,1,?,?,?)`, now, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		INSERT INTO tasks (task_id,job_id,status,revision,attempt_count,worker_id,lease_id,lease_expires_at,created_at,updated_at)
		VALUES ('task-cancel-retry','job-cancel-retry','READY',2,1,'worker-1','',NULL,?,?)`, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		INSERT INTO task_attempts (id,task_id,job_id,attempt_number,worker_id,lease_id,status,report_version,created_at,updated_at)
		VALUES ('attempt-cancel-retry','task-cancel-retry','job-cancel-retry',1,'worker-1','','RUNNING',0,?,?)`, now, now); err != nil {
		t.Fatal(err)
	}

	if err := NewSQLiteJobRepository(store).Cancel(context.Background(), "job-cancel-retry", "reconcile", -1); err != nil {
		t.Fatalf("idempotent Cancel: %v", err)
	}

	var taskStatus, attemptStatus string
	if err := db.QueryRow(`SELECT status FROM tasks WHERE task_id='task-cancel-retry'`).Scan(&taskStatus); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT status FROM task_attempts WHERE id='attempt-cancel-retry'`).Scan(&attemptStatus); err != nil {
		t.Fatal(err)
	}
	if taskStatus != "CANCELLED" || attemptStatus != "CANCELLED" {
		t.Fatalf("idempotent cancel left child lifecycle task=%q attempt=%q", taskStatus, attemptStatus)
	}
}
