package store

// COMPATIBILITY:
// Owner:        P0.4 store-facade migration
// Remove after: 2026-12-31 (sunset extended by the 2026-09 facade-migration audit: these
// shims are pure delegation with zero logic drift risk; re-audit at the
// 2026-Q4 sweep — see docs/adr/0008-soft-deprecate-vs-remove-pivot.md)
// Read-only:    yes — Artifact is a repository contract alias; attempt read behavior remains here.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"velox-server/internal/repository"
)

// --- Job Attempts ---
//
// cleanup/remove-job-attempts-runtime: the runtime writer surface
// (`InsertJobAttempt`, `InsertJobAttemptTx`, `UpdateJobAttemptStatus`)
// was removed. Per-attempt identity now lives in `task_attempts`
// (canonical layer; task_attempts_writer), so any caller attempting
// to insert / update a row on `job_attempts` is a regression — the
// scan_test guard in `internal/artifacts/scan_test.go::TestNoJobAttemptsWriter`
// enforces this at CI time. Any future reintroduction will trip
// that test on the next CI run.
//
// The READ surface (`GetJobAttempts`, `GetLatestJobAttempt`,
// `JobAttempt` struct) is preserved as a thin compatibility shim
// (RequeueExpiredLeases path is being decommissioned alongside PR-07 /
// job protocol removal).
type JobAttempt struct {
	ID            int    `json:"id"`
	JobID         string `json:"job_id"`
	AttemptNumber int    `json:"attempt_number"`
	WorkerID      string `json:"worker_id"`
	LeaseID       string `json:"lease_id"`
	Status        string `json:"status"`
	StartedAt     string `json:"started_at,omitempty"`
	FinishedAt    string `json:"finished_at,omitempty"`
	ErrorCode     string `json:"error_code,omitempty"`
	EngineVersion string `json:"engine_version,omitempty"`
	BundleHash    string `json:"bundle_hash,omitempty"`
	CreatedAt     string `json:"created_at"`
}

func (s *SQLiteStore) GetJobAttempts(jobID string, limit int) ([]JobAttempt, error) {
	if limit <= 0 {
		limit = 10
	}
	rows, err := s.db.Query(
		`SELECT id, job_id, attempt_number, worker_id, lease_id, status,
		        COALESCE(started_at,''), COALESCE(finished_at,''),
		        COALESCE(error_code,''), COALESCE(engine_version,''), COALESCE(bundle_hash,''),
		        created_at
		 FROM job_attempts WHERE job_id=? ORDER BY attempt_number DESC LIMIT ?`,
		jobID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var attempts []JobAttempt
	for rows.Next() {
		var a JobAttempt
		if err := rows.Scan(&a.ID, &a.JobID, &a.AttemptNumber, &a.WorkerID, &a.LeaseID,
			&a.Status, &a.StartedAt, &a.FinishedAt, &a.ErrorCode, &a.EngineVersion,
			&a.BundleHash, &a.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan job attempt: %w", err)
		}
		attempts = append(attempts, a)
	}
	return attempts, rows.Err()
}

func (s *SQLiteStore) GetLatestJobAttempt(jobID string) (*JobAttempt, error) {
	attempts, err := s.GetJobAttempts(jobID, 1)
	if err != nil {
		return nil, err
	}
	if len(attempts) == 0 {
		return nil, nil
	}
	return &attempts[0], nil
}

// --- Artifacts ---

// Artifact represents a produced output (video, audio, etc.) with storage abstraction.
// Artifact is re-exported from the repository leaf package.
type Artifact = repository.Artifact

func (s *SQLiteStore) InsertArtifact(artifact *Artifact) error {
	now := nowRFC3339()
	if artifact.CreatedAt == "" {
		artifact.CreatedAt = now
	}
	if artifact.ID == "" {
		artifact.ID = fmt.Sprintf("artifact_%d", time.Now().UnixNano())
	}
	if artifact.Status == "" {
		artifact.Status = "pending"
	}
	if artifact.StorageProvider == "" {
		artifact.StorageProvider = "local"
	}

	_, err := s.db.Exec(
		`INSERT INTO artifacts (id, job_id, attempt_id, type, storage_provider, storage_key,
	                        storage_url, local_path, sha256, size_bytes, duration_seconds,
	                        duration_ms, mime_type, verified_at, status, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		artifact.ID, artifact.JobID, nullInt(artifact.AttemptID), artifact.Type,
		artifact.StorageProvider, artifact.StorageKey, artifact.StorageURL,
		artifact.LocalPath, artifact.SHA256, artifact.SizeBytes,
		artifact.DurationSeconds, artifact.DurationMs,
		nullIfEmpty(artifact.MimeType), nullIfEmpty(artifact.VerifiedAt),
		artifact.Status, artifact.CreatedAt,
	)
	return err
}

func (s *SQLiteStore) GetArtifact(id string) (*Artifact, error) {
	row := s.db.QueryRow(
		`SELECT id, job_id, COALESCE(attempt_id,0), type, storage_provider,
		        COALESCE(storage_key,''), COALESCE(storage_url,''), COALESCE(local_path,''),
		        COALESCE(sha256,''), COALESCE(size_bytes,0), COALESCE(duration_seconds,0.0),
		        COALESCE(duration_ms,0), COALESCE(mime_type,''), COALESCE(verified_at,''),
		        status, created_at
		 FROM artifacts WHERE id=?`, id,
	)
	var a Artifact
	err := row.Scan(&a.ID, &a.JobID, &a.AttemptID, &a.Type, &a.StorageProvider,
		&a.StorageKey, &a.StorageURL, &a.LocalPath, &a.SHA256,
		&a.SizeBytes, &a.DurationSeconds,
		&a.DurationMs, &a.MimeType, &a.VerifiedAt,
		&a.Status, &a.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &a, nil
}

// TaskAttemptSnapshot carries the identity fields from task_attempts
// needed by polling consumers (smoke_one.sh, perf_matrix.sh).
// Lightweight — no attemptmetrics / taskattempts import needed.
type TaskAttemptSnapshot struct {
	TaskID            string `json:"task_id"`
	AttemptID         string `json:"attempt_id"`
	JobID             string `json:"job_id"`
	WorkerID          string `json:"worker_id"`
	WorkerSnapshotID  string `json:"worker_snapshot_id,omitempty"`
	WorkerName        string `json:"worker_name,omitempty"`
	WorkerGitSHA      string `json:"worker_git_sha,omitempty"`
	WorkerVersion     string `json:"worker_version,omitempty"`
	BundleVersion     string `json:"bundle_version,omitempty"`
	BundleHash        string `json:"bundle_hash,omitempty"`
	EngineVersion     string `json:"engine_version,omitempty"`
	FFmpegVersion     string `json:"ffmpeg_version,omitempty"`
	DockerImageDigest string `json:"docker_image_digest,omitempty"`
	ConfigHash        string `json:"config_hash,omitempty"`
	ProtocolVersion   string `json:"protocol_version,omitempty"`
	LeaseID           string `json:"lease_id"`
	AttemptNumber     int    `json:"attempt_number"`
	// Status/Error fields expose the attempt's terminal state so M2M
	// polling clients can see WHY an attempt failed without operator
	// shell access. Empty status = attempt not yet materialized.
	Status       string                `json:"status,omitempty"`
	ErrorCode    string                `json:"error_code,omitempty"`
	ErrorMessage string                `json:"error_message,omitempty"`
	LeasedAt     string                `json:"leased_at,omitempty"`
	StartedAt    string                `json:"started_at,omitempty"`
	FinishedAt   string                `json:"finished_at,omitempty"`
	DownloadMS   *float64              `json:"download_ms,omitempty"`
	DecodeMS     *float64              `json:"decode_ms,omitempty"`
	ComposeMS    *float64              `json:"compose_ms,omitempty"`
	EncodeMS     *float64              `json:"encode_ms,omitempty"`
	MuxMS        *float64              `json:"mux_ms,omitempty"`
	UploadMS     *float64              `json:"upload_ms,omitempty"`
	Frames       *int64                `json:"frames,omitempty"`
	Telemetry    *TaskAttemptTelemetry `json:"telemetry,omitempty"`
}

// GetLatestTaskAttemptForJob returns the most recent task_attempts row
// for jobID, or (nil, nil) if no attempt exists yet.
func (s *SQLiteStore) GetLatestTaskAttemptForJob(ctx context.Context, jobID string) (*TaskAttemptSnapshot, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT task_id, id, job_id, worker_id, lease_id, attempt_number,
		        status, error_code, error_message
		 FROM task_attempts WHERE job_id = ?
		 ORDER BY created_at DESC LIMIT 1`, jobID)
	var snap TaskAttemptSnapshot
	err := row.Scan(&snap.TaskID, &snap.AttemptID, &snap.JobID,
		&snap.WorkerID, &snap.LeaseID, &snap.AttemptNumber,
		&snap.Status, &snap.ErrorCode, &snap.ErrorMessage)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get latest task attempt for job %s: %w", jobID, err)
	}
	return &snap, nil
}

func (s *SQLiteStore) GetArtifactsByJob(jobID string, limit int) ([]Artifact, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.Query(
		`SELECT id, job_id, COALESCE(attempt_id,0), type, storage_provider,
		        COALESCE(storage_key,''), COALESCE(storage_url,''), COALESCE(local_path,''),
		        COALESCE(sha256,''), COALESCE(size_bytes,0), COALESCE(duration_seconds,0.0),
		        COALESCE(duration_ms,0), COALESCE(mime_type,''), COALESCE(verified_at,''),
		        status, created_at
		 FROM artifacts WHERE job_id=? ORDER BY created_at DESC LIMIT ?`,
		jobID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var artifacts []Artifact
	for rows.Next() {
		var a Artifact
		if err := rows.Scan(&a.ID, &a.JobID, &a.AttemptID, &a.Type, &a.StorageProvider,
			&a.StorageKey, &a.StorageURL, &a.LocalPath, &a.SHA256,
			&a.SizeBytes, &a.DurationSeconds,
			&a.DurationMs, &a.MimeType, &a.VerifiedAt,
			&a.Status, &a.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan artifact: %w", err)
		}
		artifacts = append(artifacts, a)
	}
	return artifacts, rows.Err()
}

// --- Integration helpers (event logging) ---

// LogJobEvent inserts a structured event into job_events with automatic raw_json.
func (s *SQLiteStore) LogJobEvent(jobID, eventType string, extra map[string]interface{}) error {
	now := nowRFC3339()
	payload := map[string]interface{}{
		"event":     eventType,
		"job_id":    jobID,
		"timestamp": now,
	}
	for k, v := range extra {
		payload[k] = v
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal job event: %w", err)
	}
	return s.InsertJobEvent(now, jobID, eventType, string(raw))
}

// UpdateArtifactStorageKey updates the storage_key and storage_url/local_path
// after an artifact has been promoted from staging to final storage.
func (s *SQLiteStore) UpdateArtifactStorageKey(ctx context.Context, artifactID, storageKey, localPath string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE artifacts SET storage_key=?, local_path=? WHERE id=?`,
		storageKey, localPath, artifactID,
	)
	return err
}

func nullInt(v int) interface{} {
	if v == 0 {
		return nil
	}
	return v
}
