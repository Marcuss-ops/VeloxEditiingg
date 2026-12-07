package artifactsstore

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"velox-server/internal/deliveries"

	_ "github.com/mattn/go-sqlite3"
)

func mediaProbeContractDB(t *testing.T, requestJSON string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.Exec(`
		CREATE TABLE media_probe_jobs (
			id INTEGER PRIMARY KEY, status TEXT, actual_audio_streams INTEGER,
			duration_ms INTEGER, lease_id TEXT, lease_until TEXT, completed_at TEXT,
			updated_at TEXT, last_error TEXT
		);
		CREATE TABLE artifacts (
			id TEXT PRIMARY KEY, job_id TEXT, status TEXT, duration_ms INTEGER,
			duration_seconds REAL, verified_at TEXT, output_kind TEXT, type TEXT
		);
		CREATE TABLE jobs (
			job_id TEXT PRIMARY KEY, request_json TEXT, status TEXT,
			updated_at TEXT, completed_at TEXT, revision INTEGER
		);
		CREATE TABLE job_delivery_plans (
			job_id TEXT, destination_id TEXT, publication_id TEXT,
			retry_budget INTEGER, metadata_json TEXT, priority INTEGER, enabled INTEGER
		);
		CREATE TABLE job_deliveries (
			delivery_id TEXT PRIMARY KEY, artifact_id TEXT, publication_id TEXT,
			destination_id TEXT, status TEXT, max_attempts INTEGER,
			idempotency_key TEXT, created_at TEXT, updated_at TEXT,
			UNIQUE(artifact_id, publication_id, destination_id)
		);
		INSERT INTO media_probe_jobs (id, status, lease_id) VALUES (1, 'RUNNING', 'lease-1');
		INSERT INTO artifacts (id, job_id, status, output_kind, type) VALUES ('artifact-1', 'job-1', 'VERIFYING', 'final_video', 'final_video');
		INSERT INTO jobs (job_id, request_json, status, revision) VALUES ('job-1', ?, 'AWAITING_ARTIFACT', 1);
	`, requestJSON)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func TestMediaProbeAcceptsRenderOnlyWithOtherRequestFields(t *testing.T) {
	db := mediaProbeContractDB(t, `{"job_type":"video.render.v2","render_only":true}`)
	job := MediaProbeJob{ID: 1, ArtifactID: "artifact-1", LeaseID: "lease-1"}
	if err := NewSQLiteMediaProbeRepository(db, deliveries.NewSQLiteDeliveryPlanResolver(db)).CompleteMediaProbe(context.Background(), job, 1, 2000, time.Now()); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.QueryRow(`SELECT status FROM jobs WHERE job_id='job-1'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "SUCCEEDED" {
		t.Fatalf("job status = %q, want SUCCEEDED", status)
	}
}

func TestMediaProbePreservesExplicitZeroRetryBudget(t *testing.T) {
	db := mediaProbeContractDB(t, `{"render_only":false}`)
	if _, err := db.Exec(`INSERT INTO job_delivery_plans
		(job_id, destination_id, publication_id, retry_budget, metadata_json, priority, enabled)
		VALUES ('job-1', 'destination-1', 'pub-1', 0, '{}', 0, 1)`); err != nil {
		t.Fatal(err)
	}
	job := MediaProbeJob{ID: 1, ArtifactID: "artifact-1", LeaseID: "lease-1"}
	if err := NewSQLiteMediaProbeRepository(db, deliveries.NewSQLiteDeliveryPlanResolver(db)).CompleteMediaProbe(context.Background(), job, 1, 2000, time.Now()); err != nil {
		t.Fatal(err)
	}
	var attempts int
	if err := db.QueryRow(`SELECT max_attempts FROM job_deliveries WHERE artifact_id='artifact-1'`).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 0 {
		t.Fatalf("max_attempts = %d, want explicit 0", attempts)
	}
}
