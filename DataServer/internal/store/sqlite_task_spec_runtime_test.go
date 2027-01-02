package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMergeTaskSpecPayloadWaitsForConcurrentSQLiteWriter(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "task-spec-runtime.db") + "?_busy_timeout=5000&_journal_mode=WAL"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(4)
	if _, err := db.Exec(`
		CREATE TABLE tasks (
			task_id TEXT PRIMARY KEY,
			job_id TEXT NOT NULL,
			executor_id TEXT NOT NULL,
			status TEXT NOT NULL,
			revision INTEGER NOT NULL DEFAULT 0,
			updated_at TEXT NOT NULL
		);
		CREATE TABLE task_specs (
			task_id TEXT PRIMARY KEY,
			spec_version INTEGER NOT NULL,
			spec_hash TEXT NOT NULL,
			payload_json TEXT NOT NULL
		);
		INSERT INTO tasks VALUES ('task-1','job-1','scene.composite.v1','READY',7,'2026-09-27T00:00:00Z');
		INSERT INTO task_specs VALUES ('task-1',1,'old-hash','{"scenes_json":"[]"}');
	`); err != nil {
		t.Fatal(err)
	}

	writer, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := writer.ExecContext(context.Background(), `BEGIN IMMEDIATE`); err != nil {
		t.Fatal(err)
	}

	repo := NewSQLiteTaskRepository(&SQLiteStore{db: db})
	done := make(chan error, 1)
	go func() {
		_, mergeErr := repo.MergeTaskSpecPayload(context.Background(), "task-1", map[string]interface{}{
			"runtime_assets_pending": false,
			"runtime_assets":         []interface{}{map[string]interface{}{"asset_id": "drive-stock-1"}},
		})
		done <- mergeErr
	}()

	select {
	case err := <-done:
		t.Fatalf("merge returned before the competing writer released its lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if _, err := writer.ExecContext(context.Background(), `COMMIT`); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("merge after writer release: %v", err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("merge did not finish after the competing writer released its lock")
	}

	var pending bool
	var encoded, hash string
	if err := db.QueryRow(`SELECT json_extract(payload_json,'$.runtime_assets_pending'),payload_json,spec_hash FROM task_specs WHERE task_id='task-1'`).Scan(&pending, &encoded, &hash); err != nil {
		t.Fatal(err)
	}
	if pending {
		t.Fatal("runtime_assets_pending remained true after merge")
	}
	if hash == "" || hash == "old-hash" {
		t.Fatalf("spec hash was not refreshed: %q", hash)
	}
}

func TestFinalizeTaskSpecUpdatesExecutorAndPayloadAtomically(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "task-spec-finalize.db")
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.Exec(`
		CREATE TABLE tasks (task_id TEXT PRIMARY KEY, job_id TEXT NOT NULL, executor_id TEXT NOT NULL, status TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL);
		CREATE TABLE task_specs (task_id TEXT PRIMARY KEY, spec_version INTEGER NOT NULL, spec_hash TEXT NOT NULL, executor_id TEXT NOT NULL, payload_json TEXT NOT NULL);
		INSERT INTO tasks VALUES ('task-1','job-1','video.assemble.slice.v1','READY',0,'2026-09-27T00:00:00Z');
		INSERT INTO task_specs VALUES ('task-1',1,'old-hash','video.assemble.slice.v1','{"runtime_assets_pending":true}');`)
	if err != nil {
		t.Fatal(err)
	}
	repo := NewSQLiteTaskRepository(&SQLiteStore{db: db})
	if _, err := repo.FinalizeTaskSpec(context.Background(), "task-1", "video.assemble.copy.v1", map[string]interface{}{"runtime_assets_pending": false}); err != nil {
		t.Fatalf("FinalizeTaskSpec: %v", err)
	}
	var taskExecutor, specExecutor string
	var pending bool
	if err := db.QueryRow(`SELECT t.executor_id,s.executor_id,json_extract(s.payload_json,'$.runtime_assets_pending') FROM tasks t JOIN task_specs s USING(task_id) WHERE t.task_id='task-1'`).Scan(&taskExecutor, &specExecutor, &pending); err != nil {
		t.Fatal(err)
	}
	if taskExecutor != "video.assemble.copy.v1" || specExecutor != taskExecutor || pending {
		t.Fatalf("final state executor task/spec=%q/%q pending=%v", taskExecutor, specExecutor, pending)
	}
}

func TestMergeTaskSpecPhaseBoundariesAreAtomicAndIdempotent(t *testing.T) {
	db, err := sql.Open("sqlite3", "file:phase-boundary-test?mode=memory&cache=shared&_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`
		CREATE TABLE tasks(task_id TEXT PRIMARY KEY,job_id TEXT NOT NULL,executor_id TEXT NOT NULL,status TEXT NOT NULL,revision INTEGER NOT NULL,updated_at TEXT NOT NULL);
		CREATE TABLE task_specs(task_id TEXT PRIMARY KEY,spec_version INTEGER NOT NULL,spec_hash TEXT NOT NULL,payload_json TEXT NOT NULL);
		CREATE TABLE job_finalize_keys(idempotency_key TEXT PRIMARY KEY,job_id TEXT NOT NULL,task_id TEXT NOT NULL,plan_sha256 TEXT NOT NULL,created_at TEXT NOT NULL);
		CREATE TABLE job_phase_timings(timing_id INTEGER PRIMARY KEY AUTOINCREMENT,job_id TEXT NOT NULL,task_id TEXT NOT NULL DEFAULT '',attempt_id TEXT NOT NULL DEFAULT '',worker_id TEXT NOT NULL DEFAULT '',run_id TEXT NOT NULL DEFAULT '',phase TEXT NOT NULL,duration_ms INTEGER NOT NULL,outcome TEXT NOT NULL DEFAULT 'ok',plan_sha256 TEXT NOT NULL DEFAULT '',recorded_at TEXT NOT NULL,event_key TEXT NOT NULL DEFAULT '',revision INTEGER NOT NULL DEFAULT 0,missing_assets INTEGER NOT NULL DEFAULT 0);
		CREATE UNIQUE INDEX idx_job_phase_timings_event_key ON job_phase_timings(event_key) WHERE event_key<>'';
		INSERT INTO tasks VALUES('task-1','job-1','video.assemble.slice.v1','READY',9,'2027-01-02T00:00:00Z');
		INSERT INTO task_specs VALUES('task-1',1,'old','{}');
	`); err != nil {
		t.Fatal(err)
	}
	repo := NewSQLiteTaskRepository(&SQLiteStore{db: db})
	boundaries := []JobPhaseBoundary{
		{EventKey: "prepare:one", Phase: "prepare_committed", Outcome: "recorded", PlanSHA256: "abc", MissingAssets: 2},
		{EventKey: "finalize:one", Phase: "finalize_committed", Outcome: "applied", PlanSHA256: "abc"},
	}
	for i := 0; i < 2; i++ {
		if _, err := repo.MergeTaskSpecPayloadWithPhaseBoundaries(context.Background(), "task-1", map[string]interface{}{"runtime_assets_pending": false}, boundaries); err != nil {
			t.Fatalf("merge with boundaries (attempt %d): %v", i, err)
		}
	}
	rows, err := db.Query(`SELECT phase,event_key,revision,missing_assets FROM job_phase_timings ORDER BY timing_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []JobPhaseTiming
	for rows.Next() {
		var timing JobPhaseTiming
		if err := rows.Scan(&timing.Phase, &timing.EventKey, &timing.Revision, &timing.MissingAssets); err != nil {
			t.Fatal(err)
		}
		got = append(got, timing)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Revision != 9 || got[0].MissingAssets != 2 || got[1].Phase != "finalize_committed" {
		t.Fatalf("phase boundary rows = %#v; want two deduplicated markers with revision and missing asset count", got)
	}
}

func TestClaimRuntimeFinalizationIsAtomicAndRefreshesSpecHash(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "task-spec-finalize-claim.db") + "?_busy_timeout=5000&_journal_mode=WAL"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.Exec(`
		CREATE TABLE tasks (task_id TEXT PRIMARY KEY, job_id TEXT NOT NULL, executor_id TEXT NOT NULL, status TEXT NOT NULL, worker_id TEXT, revision INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL);
		CREATE TABLE task_specs (task_id TEXT PRIMARY KEY, spec_version INTEGER NOT NULL, spec_hash TEXT NOT NULL, payload_json TEXT NOT NULL);
		INSERT INTO tasks VALUES ('task-1','job-1','video.assemble.slice.v1','READY',NULL,0,'2026-09-27T00:00:00Z');
		INSERT INTO task_specs VALUES ('task-1',1,'old-hash','{"runtime_finalize_status":"QUEUED","runtime_finalize_request":{"idempotency_key":"f-1"}}');`)
	if err != nil {
		t.Fatal(err)
	}
	repo := NewSQLiteTaskRepository(&SQLiteStore{db: db})
	results := make(chan bool, 2)
	errorsFound := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			claimed, claimErr := repo.ClaimRuntimeFinalization(context.Background(), "task-1")
			results <- claimed
			errorsFound <- claimErr
		}()
	}
	wg.Wait()
	close(results)
	close(errorsFound)
	claimCount := 0
	for claimed := range results {
		if claimed {
			claimCount++
		}
	}
	for claimErr := range errorsFound {
		if claimErr != nil {
			t.Fatalf("concurrent claim failed: %v", claimErr)
		}
	}
	if claimCount != 1 {
		t.Fatalf("successful concurrent claims=%d, want exactly 1", claimCount)
	}
	var state, payload, hash string
	if err := db.QueryRow(`SELECT json_extract(payload_json,'$.runtime_finalize_status'),payload_json,spec_hash FROM task_specs WHERE task_id='task-1'`).Scan(&state, &payload, &hash); err != nil {
		t.Fatal(err)
	}
	if state != "RUNNING" || hash == "" || hash == "old-hash" {
		t.Fatalf("claimed state/hash = %q/%q", state, hash)
	}
	if !strings.Contains(payload, `"idempotency_key":"f-1"`) {
		t.Fatalf("claim dropped the durable request: %s", payload)
	}
}
