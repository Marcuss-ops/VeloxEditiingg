package store

import (
	"context"
	"encoding/json"
	"testing"
)

func TestReconcileIncompleteRuntimeFinalizationRequeuesDurableRequest(t *testing.T) {
	db, err := NewSQLiteStore(t.TempDir() + "/runtime-finalize-reconcile.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	payload := map[string]interface{}{
		"runtime_finalize_status":       "SUCCEEDED",
		"runtime_finalize_completed_at": "2026-12-08T12:00:00Z",
		"runtime_finalize_request":      map[string]interface{}{"job_id": "job-reconcile"},
		"runtime_assets_pending":        true,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `
		INSERT INTO jobs(job_id,status,created_at,updated_at,migrated_at) VALUES('job-reconcile','RUNNING','now','now','now');
		INSERT INTO tasks(task_id,job_id,executor_id,status,created_at,updated_at,depends_on) VALUES('task-reconcile','job-reconcile','video.assemble.copy.v1','READY','now','now','[]');
		INSERT INTO task_specs(task_id,spec_version,spec_hash,executor_id,payload_json,created_at)
		VALUES('task-reconcile',1,'old-hash','video.assemble.copy.v1',?, 'now');`, string(encoded)); err != nil {
		t.Fatal(err)
	}
	repo := NewSQLiteTaskRepository(db)
	count, err := repo.ReconcileIncompleteRuntimeFinalizations(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("reconciled=%d, want 1", count)
	}
	got, err := repo.GetTaskSpecPayload(ctx, "task-reconcile")
	if err != nil {
		t.Fatal(err)
	}
	if got["runtime_finalize_status"] != "QUEUED" || got["runtime_assets_pending"] != true || got["runtime_finalize_reconcile_count"] != float64(1) {
		t.Fatalf("reconciled payload=%v", got)
	}
	if again, err := repo.ReconcileIncompleteRuntimeFinalizations(ctx, 10); err != nil || again != 0 {
		t.Fatalf("second reconcile=%d err=%v, want idempotent no-op", again, err)
	}
}
