package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"velox-shared/contract"
)

func TestPrefetchDiagnosticQueriesReturnJobAndAssetAliases(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/prefetch-diagnostic.db")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	const jobID = "job-prefetch-diagnostic"
	if _, err := s.DB().Exec(`INSERT INTO jobs (job_id, status, created_at, migrated_at, request_json) VALUES (?, ?, ?, ?, ?)`,
		jobID, "RUNNING", "2026-12-01T10:00:00Z", "2026-12-01T10:00:00Z", `{"runtime_assets_pending":true,"runtime_assets":[{"asset_id":"drive-file-1","asset_key":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_uri":"https://objects.example/clip.mp4?sig=redacted","kind":"video","role":"stock","size_bytes":1024,"duration_ms":5000}]}`); err != nil {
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
	if _, err := s.DB().Exec(`INSERT INTO tasks(task_id,job_id,executor_id,status,created_at,updated_at,depends_on) VALUES('task-prefetch-diagnostic',?,'video.assemble.copy.v1','READY',?,?,'[]')`, jobID, "2026-12-01T10:00:00Z", "2026-12-01T10:00:00Z"); err != nil {
		t.Fatalf("insert task: %v", err)
	}
	planJSON := retryTestPlan(t)
	planHash := sha256.Sum256([]byte(planJSON))
	taskPayload, err := json.Marshal(map[string]interface{}{
		"runtime_assets_pending":                  true,
		"runtime_assets":                          []interface{}{map[string]interface{}{"asset_id": "drive-file-1"}},
		contract.PayloadKeyCompiledRenderPlanJSON: planJSON,
		contract.PayloadKeyCompiledRenderPlanSHA:  hex.EncodeToString(planHash[:]),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`INSERT INTO task_specs(task_id,executor_id,payload_json,created_at) VALUES('task-prefetch-diagnostic','video.assemble.copy.v1',?,?)`, string(taskPayload), "2026-12-01T10:00:00Z"); err != nil {
		t.Fatalf("insert task spec: %v", err)
	}

	job, err := s.GetPrefetchDiagnosticJob(context.Background(), jobID)
	if err != nil {
		t.Fatalf("GetPrefetchDiagnosticJob: %v", err)
	}
	if job == nil || job.Status != "RUNNING" || !job.RuntimeAssetsPending || len(job.Assets) != 1 || job.Assets[0].AssetID != "drive-file-1" || job.Assets[0].SHA256 != contentHash || job.Assets[0].SourceURI == "" {
		t.Fatalf("job projection = %+v", job)
	}
	if job.Task == nil || job.Task.TaskID != "task-prefetch-diagnostic" || job.Task.RuntimeAssetsCount != 1 || job.Task.CompiledPlanAssetsCount != 2 || job.Task.CompiledPlanSHA256 == "" {
		t.Fatalf("task manifest projection = %+v", job.Task)
	}
	rows, err := s.ListPrefetchDownloadRecords(context.Background(), jobID)
	if err != nil {
		t.Fatalf("ListPrefetchDownloadRecords: %v", err)
	}
	// A job without a manifest row still exposes its transfer through the
	// job_asset_refs fallback: the manifest/logical asset id is the primary
	// identity and the physical content id is the source alias.
	if len(rows) != 1 || rows[0].AssetID != "drive-file-1" || rows[0].SourceAssetID != contentHash || rows[0].State != "FAILED" || rows[0].Attempt != 2 || rows[0].HTTPStatus != 503 || rows[0].ContentRange != "bytes 0-127/1024" {
		t.Fatalf("download records = %+v", rows)
	}
}

func TestPrefetchDownloadRecordsPreferManifestLogicalEvidence(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/prefetch-manifest.db")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()

	const jobID = "job-prefetch-manifest"
	contentHash := strings.Repeat("d", 64)
	if _, err := s.DB().Exec(`INSERT INTO jobs (job_id, status, created_at, migrated_at, request_json) VALUES (?, ?, ?, ?, ?)`,
		jobID, "RUNNING", "2026-12-21T10:00:00Z", "2026-12-21T10:00:00Z", `{"runtime_assets_pending":false}`); err != nil {
		t.Fatalf("insert job: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO job_required_assets (job_id, asset_id, sha256, size_bytes, kind, paths_json, manifest_sha256, created_at) VALUES (?, ?, ?, ?, ?, '[]', ?, ?)`,
		jobID, "scene-01-clip", contentHash, 2048, "video", strings.Repeat("e", 64), "2026-12-21T10:00:00Z"); err != nil {
		t.Fatalf("insert required asset: %v", err)
	}
	// Two logical asset ids can share one physical transfer; only the manifest
	// row that carries the logical id must appear here, once per logical asset.
	if _, err := s.DB().Exec(`INSERT INTO job_required_assets (job_id, asset_id, sha256, size_bytes, kind, paths_json, manifest_sha256, created_at) VALUES (?, ?, ?, ?, ?, '[]', ?, ?)`,
		jobID, "scene-12-clip", contentHash, 2048, "video", strings.Repeat("e", 64), "2026-12-21T10:00:00Z"); err != nil {
		t.Fatalf("insert second required asset: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO asset_identity_catalog (asset_id, sha256, size_bytes, verified_at, worker_id, asset_revision, kind, duration_us, media_metadata_json, media_metadata_verified, verification_status) VALUES (?, ?, ?, ?, ?, ?, 'video', 1000000, '{}', 1, 'MEDIA_VERIFIED')`,
		"scene-01-clip", contentHash, 2048, "2026-12-21T10:00:00Z", "worker-1", contentHash); err != nil {
		t.Fatalf("insert asset identity: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO job_required_asset_transfers (job_id, asset_id, worker_id, asset_key, transfer_id, matched_sha256, created_at, evidence_source, verified_at, transfer_generation, job_revision, task_id) VALUES (?, ?, 'worker-1', 'sha256:key', '', ?, ?, 'cache_hit', ?, 0, 0, '')`,
		jobID, "scene-01-clip", contentHash, "2026-12-21T10:00:00Z", "2026-12-21T10:00:02Z"); err != nil {
		t.Fatalf("insert logical cache-hit evidence: %v", err)
	}
	// A ref for the same logical id must not duplicate the manifest row.
	if _, err := s.DB().Exec(`INSERT INTO job_asset_refs (job_id, worker_id, asset_key, asset_id, created_at) VALUES (?, 'worker-1', 'sha256:key', ?, ?)`,
		jobID, "scene-01-clip", "2026-12-21T10:00:00Z"); err != nil {
		t.Fatalf("insert job asset ref: %v", err)
	}

	rows, err := s.ListPrefetchDownloadRecords(ctx, jobID)
	if err != nil {
		t.Fatalf("ListPrefetchDownloadRecords: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("download records = %+v, want one row per logical manifest asset", rows)
	}
	byID := map[string]PrefetchDownloadRecord{}
	for _, row := range rows {
		byID[row.AssetID] = row
	}
	cacheHit, ok := byID["scene-01-clip"]
	if !ok || cacheHit.State != "CACHE_HIT" || cacheHit.SourceAssetID != contentHash || cacheHit.UpdatedAt == "" {
		t.Fatalf("cache-hit logical row = %+v", cacheHit)
	}
	shared, ok := byID["scene-12-clip"]
	if !ok || shared.SourceAssetID != contentHash {
		t.Fatalf("shared-content logical row = %+v", shared)
	}

	summary, err := s.PrefetchAssetEvidence(ctx, jobID)
	if err != nil {
		t.Fatalf("PrefetchAssetEvidence: %v", err)
	}
	if summary.RequiredLogical != 2 || summary.UniqueContent != 1 || summary.VerifiedLogical != 1 || summary.MissingEvidence != 1 {
		t.Fatalf("evidence summary = %+v", summary)
	}
	if len(summary.MissingAssetIDs) != 1 || summary.MissingAssetIDs[0] != "scene-12-clip" {
		t.Fatalf("missing asset ids = %v", summary.MissingAssetIDs)
	}
}

func TestPreparedAssetEventCreatesJobScopedEvidenceForExactManifestItem(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/prefetch-prepared-evidence.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	const jobID, taskID, workerID = "job-prepared-evidence", "task-prepared-evidence", "worker-57"
	const assetID = "scene-47-clip"
	contentHash := strings.Repeat("f", 64)
	const manifestRevision = 3
	now := "2026-12-21T16:18:14Z"
	if _, err := s.DB().Exec(`INSERT INTO jobs (job_id,status,created_at,migrated_at,request_json) VALUES (?,'RUNNING',?,?, '{}')`, jobID, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`INSERT INTO tasks (task_id,job_id,executor_id,status,revision,created_at,updated_at,depends_on) VALUES (?,?,'video.assemble.copy.v1','READY',?,?,?,'[]')`, taskID, jobID, manifestRevision, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`INSERT INTO job_required_assets (job_id,asset_id,sha256,size_bytes,kind,paths_json,manifest_sha256,created_at) VALUES (?,?,?,4096,'video','[]',?,?)`, jobID, assetID, contentHash, strings.Repeat("a", 64), now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`INSERT INTO asset_identity_catalog (asset_id,sha256,size_bytes,verified_at,worker_id,asset_revision,kind,duration_us,media_metadata_json,media_metadata_verified,verification_status) VALUES (?,?,4096,?,?,?,'video',1000000,'{}',1,'MEDIA_VERIFIED')`, assetID, contentHash, now, workerID, contentHash); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordPreparedJobAssetEvidence(ctx, jobID, taskID, workerID, assetID, "sha256:"+contentHash, contentHash, 4096, manifestRevision); err != nil {
		t.Fatalf("RecordPreparedJobAssetEvidence: %v", err)
	}
	summary, err := s.PrefetchAssetEvidence(ctx, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if summary.RequiredLogical != 1 || summary.VerifiedLogical != 1 || summary.MissingEvidence != 0 || summary.ActualDownloads != 0 {
		t.Fatalf("evidence summary = %+v, want one prepared logical asset and zero new downloads", summary)
	}
	rows, err := s.ListPrefetchDownloadRecords(ctx, jobID)
	if err != nil || len(rows) != 1 || rows[0].State != "PREPARED" {
		t.Fatalf("prepared evidence row = %+v, err=%v", rows, err)
	}
	if err := s.RecordPreparedJobAssetEvidence(ctx, jobID, "another-job-task", workerID, assetID, "sha256:"+contentHash, contentHash, 4096, manifestRevision); err == nil {
		t.Fatal("prepared event from a task owned by another job was accepted")
	}
}
