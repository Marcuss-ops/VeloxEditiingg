package store

import (
	"context"
	"strings"
	"testing"
)

func TestPrefetchDiagnosticQueriesReturnJobAndAssetAliases(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/prefetch-diagnostic.db")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	const jobID = "job-prefetch-diagnostic"
	if _, err := s.DB().Exec(`INSERT INTO jobs (job_id, status, created_at, migrated_at, request_json) VALUES (?, ?, ?, ?, ?)`,
		jobID, "RUNNING", "2026-12-01T10:00:00Z", "2026-12-01T10:00:00Z", `{"runtime_assets_pending":true,"runtime_assets":[{"asset_id":"drive-file-1","asset_key":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","kind":"video","role":"stock","size_bytes":1024,"duration_ms":5000}]}`); err != nil {
		t.Fatalf("insert job: %v", err)
	}
	contentHash := strings.Repeat("a", 64)
	if _, err := s.DB().Exec(`INSERT INTO asset_identity_catalog (asset_id, sha256, size_bytes, verified_at, worker_id) VALUES (?, ?, ?, ?, ?)`,
		"drive-file-1", contentHash, 1024, "2026-12-01T10:00:00Z", "worker-1"); err != nil {
		t.Fatalf("insert asset identity: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO worker_asset_downloads (worker_id, asset_key, asset_id, state, attempt, bytes_downloaded, bytes_total, error_code, error_detail, received_at, http_status, content_range) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"worker-1", "cache-key-1", contentHash, "FAILED", 2, 128, 1024, "HTTP_503", "upstream unavailable", "2026-12-01T10:00:02Z", 503, "bytes 0-127/1024"); err != nil {
		t.Fatalf("insert download: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO job_asset_refs (job_id, worker_id, asset_key, asset_id, created_at) VALUES (?, ?, ?, ?, ?)`,
		jobID, "worker-1", "cache-key-1", "drive-file-1", "2026-12-01T10:00:00Z"); err != nil {
		t.Fatalf("insert job asset ref: %v", err)
	}

	job, err := s.GetPrefetchDiagnosticJob(context.Background(), jobID)
	if err != nil {
		t.Fatalf("GetPrefetchDiagnosticJob: %v", err)
	}
	if job == nil || job.Status != "RUNNING" || !job.RuntimeAssetsPending || len(job.Assets) != 1 || job.Assets[0].AssetID != "drive-file-1" {
		t.Fatalf("job projection = %+v", job)
	}
	rows, err := s.ListPrefetchDownloadRecords(context.Background(), jobID)
	if err != nil {
		t.Fatalf("ListPrefetchDownloadRecords: %v", err)
	}
	if len(rows) != 1 || rows[0].AssetID != contentHash || rows[0].SourceAssetID != "drive-file-1" || rows[0].State != "FAILED" || rows[0].Attempt != 2 || rows[0].HTTPStatus != 503 || rows[0].ContentRange != "bytes 0-127/1024" {
		t.Fatalf("download records = %+v", rows)
	}
}
