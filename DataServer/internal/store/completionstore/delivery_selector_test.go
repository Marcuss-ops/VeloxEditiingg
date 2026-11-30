package completionstore

import (
	"context"
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestCompletionDeliverySelectorTreatsEmptySelectorsAsAbsent(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.Exec(`
		CREATE TABLE artifacts (id TEXT PRIMARY KEY, job_id TEXT, status TEXT, output_kind TEXT, type TEXT);
		CREATE TABLE tasks (job_id TEXT, status TEXT);
		CREATE TABLE job_delivery_plans (job_id TEXT, destination_id TEXT, publication_id TEXT, retry_budget INTEGER, metadata_json TEXT, enabled INTEGER);
		CREATE TABLE job_deliveries (
			delivery_id TEXT PRIMARY KEY, artifact_id TEXT, publication_id TEXT, destination_id TEXT,
			status TEXT, max_attempts INTEGER, idempotency_key TEXT, created_at TEXT, updated_at TEXT,
			UNIQUE(artifact_id, publication_id, destination_id)
		);
		INSERT INTO artifacts (id, job_id, status, output_kind, type) VALUES ('artifact-1', 'job-1', 'READY', 'final_video', 'final_video');
		INSERT INTO job_delivery_plans (job_id, destination_id, publication_id, retry_budget, metadata_json, enabled)
		VALUES ('job-1', 'destination-1', 'pub-1', 0, '{"output_variant_id":""}', 1);
	`)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := (&sqliteCompletionTx{tx: tx}).InsertCompletionDeliveries(context.Background(), "job-1", "2026-11-30T12:00:00Z"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var budget int
	if err := db.QueryRow(`SELECT max_attempts FROM job_deliveries WHERE artifact_id='artifact-1'`).Scan(&budget); err != nil {
		t.Fatal(err)
	}
	if budget != 0 {
		t.Fatalf("retry budget = %d, want explicit 0", budget)
	}
}
