package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestReconcileTerminalPrefetchFailureFailsFinalizedIdleJobAtomically(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/prefetch-terminal.db")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	const jobID = "job-prefetch-terminal"
	const taskID = "task-prefetch-terminal"
	now := "2026-12-08T12:00:00Z"
	assets := []terminalPrefetchAsset{
		{AssetID: "asset-ready", AssetKey: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		{AssetID: "asset-failed", AssetKey: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SHA256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
	}
	payload, err := json.Marshal(map[string]interface{}{
		"runtime_finalize_status":       "SUCCEEDED",
		"runtime_finalize_completed_at": now,
		"runtime_assets_pending":        true,
		"runtime_assets":                assets,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`INSERT INTO jobs(job_id,status,revision,created_at,updated_at,migrated_at,request_json) VALUES(?,?,?,?,?,?,?)`, jobID, "PENDING", 0, now, now, now, `{}`); err != nil {
		t.Fatalf("insert job: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO tasks(task_id,job_id,executor_id,status,created_at,updated_at,depends_on) VALUES(?,?,?,?,?,?,?)`, taskID, jobID, "video.assemble.copy.v1", "READY", now, now, "[]"); err != nil {
		t.Fatalf("insert task: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO task_specs(task_id,executor_id,payload_json,created_at) VALUES(?,?,?,?)`, taskID, "video.assemble.copy.v1", string(payload), now); err != nil {
		t.Fatalf("insert task spec: %v", err)
	}
	for i, item := range assets {
		workerID := "worker-1"
		assetKey := item.AssetKey
		state, errorCode, errorDetail, httpStatus := "READY", "", "", 200
		if i == 1 {
			state, errorCode, errorDetail, httpStatus = "FAILED", "HTTP_404", "object missing", 404
		}
		if _, err := s.DB().Exec(`INSERT INTO worker_asset_downloads(worker_id,asset_key,asset_id,sha256,state,attempt,error_code,error_detail,received_at,updated_at,http_status) VALUES(?,?,?,?,?,1,?,?, ?,?,?)`, workerID, assetKey, item.AssetID, item.SHA256, state, errorCode, errorDetail, now, now, httpStatus); err != nil {
			t.Fatalf("insert download %d: %v", i, err)
		}
		if _, err := s.DB().Exec(`INSERT INTO job_asset_refs(job_id,worker_id,asset_key,asset_id,created_at) VALUES(?,?,?,?,?)`, jobID, workerID, assetKey, item.AssetID, now); err != nil {
			t.Fatalf("insert asset ref %d: %v", i, err)
		}
	}

	repo := NewSQLiteTaskRepository(s)
	changed, message, err := repo.ReconcileTerminalPrefetchFailure(ctx, jobID)
	if err != nil || !changed {
		t.Fatalf("ReconcileTerminalPrefetchFailure() = %v,%q,%v; want terminal transition", changed, message, err)
	}
	if !strings.Contains(message, "asset-failed: HTTP 404: object missing") {
		t.Fatalf("failure message = %q, want asset and HTTP evidence", message)
	}
	var jobStatus, taskStatus string
	if err := s.DB().QueryRow(`SELECT status FROM jobs WHERE job_id=?`, jobID).Scan(&jobStatus); err != nil {
		t.Fatal(err)
	}
	if err := s.DB().QueryRow(`SELECT status FROM tasks WHERE task_id=?`, taskID).Scan(&taskStatus); err != nil {
		t.Fatal(err)
	}
	if jobStatus != "FAILED" || taskStatus != "FAILED" {
		t.Fatalf("terminal statuses job/task = %s/%s, want FAILED/FAILED", jobStatus, taskStatus)
	}
	changed, _, err = repo.ReconcileTerminalPrefetchFailure(ctx, jobID)
	if err != nil || changed {
		t.Fatalf("second reconcile = %v,%v, want idempotent no-op", changed, err)
	}
}

func TestReconcileTerminalPrefetchFailureWaitsForActiveTasks(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/prefetch-terminal-active.db")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	const jobID = "job-prefetch-active"
	const taskID = "task-prefetch-active"
	now := "2026-12-08T12:00:00Z"
	assets := []terminalPrefetchAsset{{AssetID: "asset-failed", AssetKey: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SHA256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}
	payload, _ := json.Marshal(map[string]interface{}{"runtime_finalize_status": "SUCCEEDED", "runtime_finalize_completed_at": now, "runtime_assets": assets})
	if _, err := s.DB().Exec(`INSERT INTO jobs(job_id,status,revision,created_at,updated_at,migrated_at,request_json) VALUES(?,?,?,?,?,?,?)`, jobID, "RUNNING", 0, now, now, now, `{}`); err != nil {
		t.Fatalf("insert job: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO tasks(task_id,job_id,executor_id,status,worker_id,created_at,updated_at,depends_on) VALUES(?,?,?,?,?,?,?,?)`, taskID, jobID, "video.assemble.copy.v1", "RUNNING", "worker-1", now, now, "[]"); err != nil {
		t.Fatalf("insert active task: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO task_specs(task_id,executor_id,payload_json,created_at) VALUES(?,?,?,?)`, taskID, "video.assemble.copy.v1", string(payload), now); err != nil {
		t.Fatalf("insert task spec: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO worker_asset_downloads(worker_id,asset_key,asset_id,sha256,state,attempt,error_code,error_detail,received_at,updated_at,http_status) VALUES('worker-1',?,?,?,'FAILED',1,'HTTP_404','missing',?,?,404)`, assets[0].AssetKey, assets[0].AssetID, assets[0].SHA256, now, now); err != nil {
		t.Fatalf("insert failed download: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO job_asset_refs(job_id,worker_id,asset_key,asset_id,created_at) VALUES(?,?,?,?,?)`, jobID, "worker-1", assets[0].AssetKey, assets[0].AssetID, now); err != nil {
		t.Fatalf("insert asset ref: %v", err)
	}
	changed, _, err := NewSQLiteTaskRepository(s).ReconcileTerminalPrefetchFailure(ctx, jobID)
	if err != nil || changed {
		t.Fatalf("ReconcileTerminalPrefetchFailure() = %v,%v, want wait while a task is active", changed, err)
	}
	var status string
	if err := s.DB().QueryRow(`SELECT status FROM jobs WHERE job_id=?`, jobID).Scan(&status); err != nil || status != "RUNNING" {
		t.Fatalf("job status=%q err=%v, want RUNNING", status, err)
	}
}
