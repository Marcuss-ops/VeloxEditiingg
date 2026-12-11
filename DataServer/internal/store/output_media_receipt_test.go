package store

import (
	"context"
	"testing"
)

func TestGetVerifiedOutputMediaMetadataForJobBindsToSuccessfulSHA(t *testing.T) {
	db, err := NewSQLiteStore(t.TempDir() + "/output-media.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.DB().ExecContext(ctx, `
		INSERT INTO tasks(task_id,job_id,created_at,updated_at) VALUES('task-1','job-1','now','now');
		INSERT INTO task_attempts(id,task_id,status,created_at,updated_at) VALUES('attempt-1','task-1','SUCCEEDED','now','now');
		INSERT INTO task_output_artifacts(task_id,attempt_id,artifact_id,artifact_type,declared_sha256,metadata_json)
		VALUES('task-1','attempt-1','artifact-1','video/mp4','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
		'{"media_metadata":{"frame_count":123,"video_duration_us":5000000}}');`); err != nil {
		t.Fatal(err)
	}
	got, err := db.GetVerifiedOutputMediaMetadataForJob(ctx, "job-1", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || got["frame_count"] != float64(123) || got["video_duration_us"] != float64(5_000_000) {
		t.Fatalf("metadata = %#v", got)
	}
	other, err := db.GetVerifiedOutputMediaMetadataForJob(ctx, "job-1", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	if err != nil {
		t.Fatal(err)
	}
	if other != nil {
		t.Fatalf("metadata for different SHA = %#v", other)
	}
}
