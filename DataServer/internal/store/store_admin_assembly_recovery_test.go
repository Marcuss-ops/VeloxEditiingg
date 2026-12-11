package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"velox-shared/contract"
)

func TestReconcileFailedAssemblyJobIsAtomicAndIdempotent(t *testing.T) {
	ctx := context.Background()
	db := newTestPipelineRunStore(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO jobs(job_id,status,revision,max_retries,created_at,updated_at,failed_at,failed_by,migrated_at) VALUES('job-admin-recovery','FAILED',7,3,?,?,?,'worker',?)`, now, now, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO tasks(task_id,job_id,executor_id,status,revision,attempt_count,worker_id,lease_id,created_at,updated_at,completed_at,depends_on) VALUES('task-admin-recovery','job-admin-recovery',?,'FAILED',4,2,'worker-1','lease-1',?,?,?,'[]')`, contract.VideoAssemblyCopyExecutorID, now, now, now); err != nil {
		t.Fatal(err)
	}
	planJSON := retryTestPlan(t)
	planHash := sha256.Sum256([]byte(planJSON))
	payload, err := json.Marshal(map[string]interface{}{
		contract.PayloadKeyCompiledRenderPlanJSON: planJSON,
		contract.PayloadKeyCompiledRenderPlanSHA:  hex.EncodeToString(planHash[:]),
		"runtime_assets_pending":                  false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO task_specs(task_id,executor_id,payload_json,created_at) VALUES('task-admin-recovery',?,?,?)`, contract.VideoAssemblyCopyExecutorID, string(payload), now); err != nil {
		t.Fatal(err)
	}
	for i, sha := range []string{strings.Repeat("a", 64), strings.Repeat("b", 64)} {
		assetKey := "sha256:" + sha
		if _, err := db.DB().ExecContext(ctx, `INSERT INTO worker_asset_downloads(worker_id,asset_key,asset_id,sha256,state,attempt,received_at,hash_verified) VALUES('worker-1',?,?,?,'CACHE_HIT',1,?,1)`, assetKey, sha, sha, now); err != nil {
			t.Fatalf("insert verified worker cache row %d: %v", i, err)
		}
		if _, err := db.DB().ExecContext(ctx, `INSERT INTO job_asset_refs(job_id,worker_id,asset_key,asset_id,created_at) VALUES('job-admin-recovery','worker-1',?,?,?)`, assetKey, sha, now); err != nil {
			t.Fatalf("insert job asset ref %d: %v", i, err)
		}
	}

	request := AdminAssemblyRecoveryRequest{
		JobID: "job-admin-recovery", RequestID: "request-admin-recovery", ExpectedRevision: 7,
		ActorID: "admin", Reason: "retry after certified worker contract update",
	}
	result, err := db.ReconcileFailedAssemblyJob(ctx, request)
	if err != nil {
		t.Fatalf("ReconcileFailedAssemblyJob: %v", err)
	}
	if result.JobID != request.JobID || result.TaskID != "task-admin-recovery" || result.Status != "PENDING" || result.Replayed || result.PlanSHA256 == "" || result.RequiredAssets != 2 {
		t.Fatalf("unexpected result: %+v", result)
	}
	var jobStatus, taskStatus string
	var taskRevision int
	if err := db.DB().QueryRowContext(ctx, `SELECT status FROM jobs WHERE job_id=?`, request.JobID).Scan(&jobStatus); err != nil {
		t.Fatal(err)
	}
	if err := db.DB().QueryRowContext(ctx, `SELECT status,revision FROM tasks WHERE task_id=?`, result.TaskID).Scan(&taskStatus, &taskRevision); err != nil {
		t.Fatal(err)
	}
	if jobStatus != "PENDING" || taskStatus != "READY" || taskRevision != 5 {
		t.Fatalf("recovery states job=%s task=%s revision=%d", jobStatus, taskStatus, taskRevision)
	}
	var auditCount int
	if err := db.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM audit_events WHERE request_id=? AND action='admin_job_assembly_reconciled'`, request.RequestID).Scan(&auditCount); err != nil {
		t.Fatal(err)
	}
	if auditCount != 1 {
		t.Fatalf("audit events=%d, want one", auditCount)
	}

	replayed, err := db.ReconcileFailedAssemblyJob(ctx, request)
	if err != nil || !replayed.Replayed || replayed.TaskID != result.TaskID {
		t.Fatalf("idempotent replay = %+v, %v", replayed, err)
	}
	request.RequestID = "request-admin-recovery-stale-revision"
	if _, err := db.ReconcileFailedAssemblyJob(ctx, request); !errors.Is(err, ErrAdminAssemblyRecoveryNotEligible) {
		t.Fatalf("stale status/revision must not requeue twice, got %v", err)
	}
}

func TestReconcileFailedAssemblyJobRefusesActiveTask(t *testing.T) {
	ctx := context.Background()
	db := newTestPipelineRunStore(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO jobs(job_id,status,revision,max_retries,created_at,updated_at,migrated_at) VALUES('job-admin-active','FAILED',1,3,?,?,?)`, now, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO tasks(task_id,job_id,executor_id,status,created_at,updated_at,depends_on) VALUES('task-admin-active','job-admin-active',?,'RUNNING',?,?,'[]')`, contract.VideoAssemblyCopyExecutorID, now, now); err != nil {
		t.Fatal(err)
	}
	request := AdminAssemblyRecoveryRequest{JobID: "job-admin-active", RequestID: "request-admin-active", ExpectedRevision: 1, ActorID: "admin", Reason: "safety check"}
	if _, err := db.ReconcileFailedAssemblyJob(ctx, request); !errors.Is(err, ErrAdminAssemblyRecoveryNotEligible) {
		t.Fatalf("active task must block recovery, got %v", err)
	}
}
