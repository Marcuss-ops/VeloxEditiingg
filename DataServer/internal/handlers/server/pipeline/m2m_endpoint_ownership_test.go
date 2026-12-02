package pipeline

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"velox-server/internal/config"
	"velox-server/internal/forwardingcontract"
	"velox-server/internal/store"

	"github.com/gin-gonic/gin"
)

func requestJSON(t *testing.T, r http.Handler, method, path string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode %s %s response: %v; body=%s", method, path, err, w.Body.String())
	}
	return w.Code, body
}

// TestGetSubmittedJob_OwnerSeesScopedEnrichment pins the strictly
// client-scoped enrichment of GET /api/v1/jobs/:id: the owner sees the
// canonical jobs.Status and the artifact URL, while a cross-client or
// missing job is indistinguishable 404 job_not_found.
func TestGetSubmittedJob_OwnerSeesScopedEnrichment(t *testing.T) {
	db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
	if err != nil {
		t.Fatalf("sqlite store: %v", err)
	}
	ctx := context.Background()
	const (
		jobID  = "job-scoped-enrichment"
		client = "client-enrichment"
	)
	if _, err := db.Forwarding().InsertCreatorForwarding(ctx, &forwardingcontract.CreatorForwarding{
		ForwardingID:     "cf-scoped-enrichment",
		ExternalClientID: client,
		SourceProvider:   ExternalAPISourceProvider,
		SourceJobID:      "idem-scoped-enrichment",
		TargetExecutorID: JobSubmitTargetExecutorID,
		TargetJobID:      jobID,
		Status:           string(forwardingcontract.CFStatusForwarded),
	}); err != nil {
		t.Fatalf("seed forwarding: %v", err)
	}
	createdAt := time.Date(2026, 11, 1, 8, 20, 3, 123456789, time.UTC).Format(time.RFC3339Nano)
	leaseAt := time.Date(2026, 11, 1, 8, 20, 41, 0, time.UTC).Format(time.RFC3339Nano)
	workerStarted := time.Date(2026, 11, 1, 8, 20, 43, 500000000, time.UTC).Format(time.RFC3339Nano)
	finishedAt := time.Date(2026, 11, 1, 8, 25, 39, 900000000, time.UTC).Format(time.RFC3339Nano)
	completedAt := time.Date(2026, 11, 1, 8, 25, 40, 987654321, time.UTC).Format(time.RFC3339Nano)
	if _, err := db.DB().ExecContext(ctx,
		`INSERT INTO jobs (job_id, status, revision, max_retries, created_at, started_at, completed_at, updated_at, migrated_at)
		 VALUES (?, 'SUCCEEDED', 0, 3, ?, ?, ?, ?, ?)`, jobID, createdAt, leaseAt, completedAt, completedAt, completedAt); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO worker_runtime_snapshots
		(snapshot_id,worker_id,session_id,worker_name,git_sha,worker_version,bundle_version,bundle_hash,engine_version,ffmpeg_version,docker_image_digest,config_hash,protocol_version)
		VALUES ('snapshot-enrichment','velox-worker-523925eb','session-enrichment','render-worker-a','worker-git-123','worker-v7','bundle-v4','bundle-hash','chronon-v2','ffmpeg-7','sha256:image-digest','config-hash','protocol-v3')`); err != nil {
		t.Fatalf("seed worker runtime snapshot: %v", err)
	}
	if err := db.InsertArtifact(&store.Artifact{
		ID: "artifact-scoped", JobID: jobID, Type: "video/mp4",
		StorageURL: "https://cdn.example/scoped.mp4", SHA256: strings.Repeat("a", 64), SizeBytes: 42, Status: "READY",
	}); err != nil {
		t.Fatalf("seed artifact: %v", err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO task_attempts
		(id,task_id,job_id,attempt_number,worker_id,worker_snapshot_id,lease_id,status,started_at,completed_at,created_at,updated_at)
		VALUES ('attempt-enrichment','task-enrichment',? ,1,'velox-worker-523925eb','snapshot-enrichment','lease-enrichment','SUCCEEDED',?,?,?,?)`,
		jobID, workerStarted, finishedAt, leaseAt, completedAt); err != nil {
		t.Fatalf("seed task attempt: %v", err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO task_attempt_metrics
		(attempt_id,engine_asset_download_ms,engine_audio_download_ms,engine_mux_audio_ms,frames_encoded)
		VALUES ('attempt-enrichment',1200,0,900,6550)`); err != nil {
		t.Fatalf("seed attempt metrics: %v", err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO task_phase_timings
		(attempt_id,phase,duration_ms,component,action)
		VALUES ('attempt-enrichment','decode',3400,'engine.video','decode'),
		       ('attempt-enrichment','composite',182000,'engine.video','composite'),
		       ('attempt-enrichment','upload',14800,'worker.upload','transfer')`); err != nil {
		t.Fatalf("seed attempt phases: %v", err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO task_attempt_segment_timings
		(attempt_id,job_id,ffmpeg_encode_ms,frames_encoded,status)
		VALUES ('attempt-enrichment',?,96000,6550,'ok')`, jobID); err != nil {
		t.Fatalf("seed segment timing: %v", err)
	}

	h := &Handlers{store: db, cfg: &config.Config{ControlPlane: config.ControlPlaneEndpoints{
		RESTPublic: "http://51.91.11.36:8000",
	}}}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/api/v1/jobs/:id", func(c *gin.Context) {
		c.Set(m2mCtxKeyClientID, c.GetHeader("X-Test-M2M-Client"))
		h.GetSubmittedJob()(c)
	})
	request := func(clientID, requestedJobID string) (int, map[string]any) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/"+requestedJobID, nil)
		req.Header.Set("X-Test-M2M-Client", clientID)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode response: %v; body=%s", err, w.Body.String())
		}
		return w.Code, body
	}

	ownerStatus, ownerBody := request(client, jobID)
	if ownerStatus != http.StatusOK {
		t.Fatalf("owner status = %d, want 200; body=%v", ownerStatus, ownerBody)
	}
	if ownerBody["status"] != "SUCCEEDED" {
		t.Fatalf("owner status = %v, want SUCCEEDED (jobs.Status wins over forwarding.Status)", ownerBody["status"])
	}
	if ownerBody["artifact_url"] != "http://51.91.11.36:8000/api/v1/jobs/"+jobID+"/artifact" {
		t.Fatalf("owner artifact_url = %v, want scoped URL", ownerBody["artifact_url"])
	}
	if ownerBody["artifact_size_bytes"] != float64(42) {
		t.Fatalf("owner artifact_size_bytes = %v, want 42", ownerBody["artifact_size_bytes"])
	}
	if ownerBody["worker_id"] != "velox-worker-523925eb" || ownerBody["sha256"] != strings.Repeat("a", 64) {
		t.Fatalf("worker/artifact identity = %v/%v", ownerBody["worker_id"], ownerBody["sha256"])
	}
	runtime, ok := ownerBody["worker_runtime"].(map[string]any)
	if !ok {
		t.Fatalf("worker_runtime = %T, want object", ownerBody["worker_runtime"])
	}
	for field, want := range map[string]any{
		"snapshot_id": "snapshot-enrichment", "name": "render-worker-a", "git_sha": "worker-git-123",
		"worker_version": "worker-v7", "bundle_version": "bundle-v4", "bundle_hash": "bundle-hash",
		"engine_version": "chronon-v2", "ffmpeg_version": "ffmpeg-7", "docker_image_digest": "sha256:image-digest",
		"config_hash": "config-hash", "protocol_version": "protocol-v3",
	} {
		if runtime[field] != want {
			t.Errorf("worker_runtime.%s = %v, want %v", field, runtime[field], want)
		}
	}
	if ownerBody["created_at"] != createdAt || ownerBody["started_at"] != leaseAt || ownerBody["completed_at"] != completedAt {
		t.Fatalf("top-level timestamps = created:%v leased:%v completed:%v", ownerBody["created_at"], ownerBody["started_at"], ownerBody["completed_at"])
	}
	if ownerBody["finalized_at"] != nil || ownerBody["queue_ms"] != float64(37876) {
		t.Fatalf("ordinary job queue boundary = finalized:%v queue_ms:%v, want null/37876", ownerBody["finalized_at"], ownerBody["queue_ms"])
	}
	timing, ok := ownerBody["worker_timing"].(map[string]any)
	if !ok {
		t.Fatalf("worker_timing = %T, want object", ownerBody["worker_timing"])
	}
	for field, want := range map[string]any{
		"leased_at": leaseAt, "started_at": workerStarted, "finished_at": finishedAt,
		"download_ms": float64(1200), "decode_ms": float64(3400), "compose_ms": float64(182000),
		"encode_ms": float64(96000), "mux_ms": float64(900), "upload_ms": float64(14800), "frames": float64(6550),
	} {
		if timing[field] != want {
			t.Errorf("worker_timing.%s = %v, want %v", field, timing[field], want)
		}
	}

	otherStatus, otherBody := request("client-other", jobID)
	missingStatus, missingBody := request("client-other", "job-does-not-exist")
	if otherStatus != http.StatusNotFound || missingStatus != http.StatusNotFound {
		t.Fatalf("cross-client/missing = %d/%d, want 404/404", otherStatus, missingStatus)
	}
	if otherBody["error"] != "job_not_found" || missingBody["error"] != "job_not_found" {
		t.Fatalf("cross-client/missing errors = %v/%v, want job_not_found", otherBody["error"], missingBody["error"])
	}
	if otherBody["message"] != missingBody["message"] {
		t.Fatalf("cross-client/missing messages differ: %v vs %v", otherBody["message"], missingBody["message"])
	}
}

func TestM2MQueueMSUsesFinalizeBoundaryForSplitJobs(t *testing.T) {
	created := "2026-12-02T12:37:50Z"
	finalized := "2026-12-02T12:40:50Z"
	leased := "2026-12-02T12:40:55Z"
	if got := m2mQueueMS(created, finalized, leased, true); got != int64(5000) {
		t.Fatalf("split queue_ms = %v, want 5000 (FINALIZE→lease)", got)
	}
	if got := m2mQueueMS(created, "", leased, true); got != nil {
		t.Fatalf("split queue_ms without finalized_at = %v, want null", got)
	}
	if got := m2mQueueMS(created, "", leased, false); got != int64(185000) {
		t.Fatalf("ordinary queue_ms = %v, want 185000 (submit→lease)", got)
	}
}

func TestGetSubmittedJobReportsMissingPhaseTimingsAsNull(t *testing.T) {
	db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	const jobID, clientID = "job-missing-timing", "client-timing"
	if _, err := db.Forwarding().InsertCreatorForwarding(ctx, &forwardingcontract.CreatorForwarding{
		ForwardingID: "cf-missing-timing", ExternalClientID: clientID, SourceProvider: ExternalAPISourceProvider,
		SourceJobID: "idem-missing-timing", TargetExecutorID: JobSubmitTargetExecutorID,
		TargetJobID: jobID, Status: string(forwardingcontract.CFStatusForwarded),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO jobs (job_id,status,revision,max_retries,created_at,updated_at,migrated_at) VALUES (?,'RUNNING',0,3,'2026-12-01T10:00:00Z','2026-12-01T10:00:00Z','2026-12-01T10:00:00Z')`, jobID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO task_attempts (id,task_id,job_id,attempt_number,worker_id,status,created_at,updated_at) VALUES ('attempt-missing-timing','task-missing-timing',?,1,'worker-timing','RUNNING','2026-12-01T10:00:00Z','2026-12-01T10:00:00Z')`, jobID); err != nil {
		t.Fatal(err)
	}
	// Legacy metric rows materialize absent values as zero because the scorecard
	// columns are NOT NULL DEFAULT 0. A row by itself is not evidence that a
	// worker measured each phase.
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO task_attempt_metrics
		(attempt_id,engine_asset_download_ms,engine_audio_download_ms,engine_mux_audio_ms,frames_encoded)
		VALUES ('attempt-missing-timing',0,0,0,0)`); err != nil {
		t.Fatal(err)
	}
	h := &Handlers{store: db, cfg: &config.Config{ControlPlane: config.ControlPlaneEndpoints{RESTPublic: "http://master.example"}}}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/api/v1/jobs/:id", func(c *gin.Context) { c.Set(m2mCtxKeyClientID, clientID); h.GetSubmittedJob()(c) })
	status, body := requestJSON(t, r, http.MethodGet, "/api/v1/jobs/"+jobID)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%v", status, body)
	}
	timing, ok := body["worker_timing"].(map[string]any)
	if !ok {
		t.Fatalf("worker_timing=%T, want object", body["worker_timing"])
	}
	for _, field := range []string{"download_ms", "decode_ms", "compose_ms", "encode_ms", "mux_ms", "upload_ms", "frames", "encode_fps"} {
		if value, exists := timing[field]; !exists || value != nil {
			t.Errorf("worker_timing.%s=%v (exists=%t), want null for unmeasured phase", field, value, exists)
		}
	}

	// An explicit zero-duration event is a measured zero. A certified stream-
	// copy attempt also has zero encoded frames and zero encode time, even when
	// the legacy metric columns themselves contain only their default values.
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO task_phase_timings
		(attempt_id,phase,duration_ms,component,action)
		VALUES ('attempt-missing-timing','decode',0,'engine.video','decode'),
		       ('attempt-missing-timing','upload',0,'worker.upload','transfer')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `UPDATE task_attempt_metrics SET final_concat_stream_copy=1, segments_total=4, segments_packet_copy=4 WHERE attempt_id='attempt-missing-timing'`); err != nil {
		t.Fatal(err)
	}
	status, body = requestJSON(t, r, http.MethodGet, "/api/v1/jobs/"+jobID)
	if status != http.StatusOK {
		t.Fatalf("measured-zero status=%d body=%v", status, body)
	}
	timing, ok = body["worker_timing"].(map[string]any)
	if !ok {
		t.Fatalf("measured-zero worker_timing=%T, want object", body["worker_timing"])
	}
	for field, want := range map[string]any{"decode_ms": float64(0), "encode_ms": float64(0), "upload_ms": float64(0), "frames": float64(0)} {
		if timing[field] != want {
			t.Errorf("worker_timing.%s=%v, want measured zero", field, timing[field])
		}
	}
	for _, field := range []string{"download_ms", "compose_ms", "mux_ms", "encode_fps"} {
		if value, exists := timing[field]; !exists || value != nil {
			t.Errorf("worker_timing.%s=%v (exists=%t), want null while unmeasured", field, value, exists)
		}
	}
}
