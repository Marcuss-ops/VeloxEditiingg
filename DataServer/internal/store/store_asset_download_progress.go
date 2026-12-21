package store

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// AssetDownloadJobRef preserves per-job ownership metadata for a shared transfer.
type AssetDownloadJobRef struct {
	JobID    string
	TaskID   string
	Revision int
	SceneIDs []string
}

// AssetDownloadProgressRecord is the master-side representation of one worker checkpoint.
type AssetDownloadProgressRecord struct {
	WorkerID           string
	TransferID         string
	AssetKey           string
	AssetID            string
	Role               string
	State              string
	BytesDownloaded    int64
	BytesTotal         int64
	BytesPerSecond     float64
	ETASeconds         int64
	Attempt            int
	SharedWaiters      int
	CacheHit           bool
	QueuedAt           time.Time
	StartedAt          time.Time
	UpdatedAt          time.Time
	CompletedAt        time.Time
	TaskID             string
	JobIDs             []string
	JobRefs            []AssetDownloadJobRef
	SceneIDs           []string
	MIMEType           string
	SHA256             string
	ErrorCode          string
	ErrorDetail        string
	HTTPStatus         int
	ContentRange       string
	HashVerified       bool
	DownloadWorkMS     int64
	HashVerifyMS       int64
	CheckpointSequence int64
	TransferGeneration int64
	ReceivedAt         time.Time
}

// RecordPreparedJobAssetEvidence persists the job-scoped link carried by a
// per-asset prefetch_prepared event. The event proves that this worker has the
// exact manifest bytes locally and has completed the required media probe;
// unlike transfer progress it does not claim that a new download occurred.
func (s *SQLiteStore) RecordPreparedJobAssetEvidence(ctx context.Context, jobID, taskID, workerID, assetID, assetKey, sha256 string, sizeBytes int64, taskRevision int) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("prepared asset evidence: store is not initialized")
	}
	jobID, taskID, workerID = strings.TrimSpace(jobID), strings.TrimSpace(taskID), strings.TrimSpace(workerID)
	assetID, assetKey = strings.TrimSpace(assetID), strings.TrimSpace(assetKey)
	sha256 = strings.ToLower(strings.TrimSpace(sha256))
	if jobID == "" || taskID == "" || workerID == "" || assetID == "" || assetKey == "" || sizeBytes <= 0 || len(sha256) != 64 || taskRevision < 0 {
		return fmt.Errorf("prepared asset evidence: incomplete job/task/worker/asset identity")
	}
	if _, err := hex.DecodeString(sha256); err != nil {
		return fmt.Errorf("prepared asset evidence: malformed SHA-256")
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	result, err := s.db.ExecContext(ctx, `INSERT INTO job_required_asset_transfers
		(job_id,asset_id,worker_id,asset_key,transfer_id,matched_sha256,created_at,evidence_source,verified_at,transfer_generation,job_revision,task_id)
		SELECT r.job_id,r.asset_id,?,?, '',LOWER(r.sha256),?,'prefetch_prepared',?,0,?,?
		  FROM job_required_assets r
	  JOIN tasks t ON t.task_id=? AND t.job_id=r.job_id
	  JOIN jobs j ON j.job_id=r.job_id
		 WHERE r.job_id=? AND r.asset_id=? AND LOWER(r.sha256)=LOWER(?) AND r.size_bytes=?
		   AND t.revision=? AND t.status IN ('READY','LEASED','RUNNING') AND j.status='RUNNING'
		   AND EXISTS (SELECT 1 FROM asset_identity_catalog i
		                WHERE i.asset_id=r.asset_id AND LOWER(i.sha256)=LOWER(r.sha256)
		                  AND i.size_bytes=r.size_bytes AND i.worker_id=?
		                  AND i.verification_status='MEDIA_VERIFIED' AND i.media_metadata_verified=1)
		ON CONFLICT(job_id,asset_id,worker_id,asset_key) DO UPDATE SET
			matched_sha256=excluded.matched_sha256,created_at=excluded.created_at,
			transfer_id=CASE WHEN job_required_asset_transfers.evidence_source IN ('download','cache_hit') THEN job_required_asset_transfers.transfer_id ELSE excluded.transfer_id END,
			evidence_source=CASE WHEN job_required_asset_transfers.evidence_source IN ('download','cache_hit') THEN job_required_asset_transfers.evidence_source ELSE excluded.evidence_source END,
			verified_at=excluded.verified_at,transfer_generation=CASE WHEN job_required_asset_transfers.evidence_source IN ('download','cache_hit') THEN job_required_asset_transfers.transfer_generation ELSE excluded.transfer_generation END,
			job_revision=CASE WHEN job_required_asset_transfers.evidence_source IN ('download','cache_hit') THEN job_required_asset_transfers.job_revision ELSE excluded.job_revision END,
			task_id=CASE WHEN job_required_asset_transfers.evidence_source IN ('download','cache_hit') THEN job_required_asset_transfers.task_id ELSE excluded.task_id END
		WHERE LOWER(excluded.matched_sha256)=LOWER(job_required_asset_transfers.matched_sha256)
		  AND excluded.job_revision>=job_required_asset_transfers.job_revision`,
		workerID, assetKey, now, now, taskRevision, taskID, taskID,
		jobID, assetID, sha256, sizeBytes, taskRevision, workerID)
	if err != nil {
		return fmt.Errorf("prepared asset evidence: persist job=%s asset=%s: %w", jobID, assetID, err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("prepared asset evidence: rows affected: %w", err)
	}
	if changed != 1 {
		return fmt.Errorf("prepared asset evidence: job/task/manifest identity mismatch or stale revision (job=%s task=%s asset=%s)", jobID, taskID, assetID)
	}
	return nil
}

// IngestAssetDownloadProgress atomically upserts the latest physical transfer
// state and replaces its job projection. Lower checkpoint sequences are ignored;
// terminal states dominate non-terminal updates even if an old checkpoint arrives.
func (s *SQLiteStore) IngestAssetDownloadProgress(ctx context.Context, p AssetDownloadProgressRecord) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("asset download progress: store not initialized")
	}
	if p.WorkerID == "" || p.AssetKey == "" {
		return fmt.Errorf("asset download progress: worker_id and asset_key are required")
	}
	if p.ReceivedAt.IsZero() {
		p.ReceivedAt = time.Now().UTC()
	}
	if p.BytesDownloaded < 0 || p.BytesTotal < 0 {
		return fmt.Errorf("asset download progress: byte counters must be non-negative")
	}
	if p.BytesTotal > 0 && p.BytesDownloaded > p.BytesTotal {
		p.BytesDownloaded = p.BytesTotal
	}
	jobRefs := normalizeAssetJobRefs(p.JobRefs, p.JobIDs, p.TaskID, p.SceneIDs)
	scenes, err := json.Marshal(uniqueNonEmptyStrings(p.SceneIDs))
	if err != nil {
		return fmt.Errorf("asset download progress: encode scene_ids: %w", err)
	}
	now := p.ReceivedAt.UTC().Format(time.RFC3339Nano)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("asset download progress: begin: %w", err)
	}
	defer tx.Rollback()

	queuedAt := formatProgressTime(p.QueuedAt)
	startedAt := formatProgressTime(p.StartedAt)
	updatedAt := formatProgressTime(p.UpdatedAt)
	completedAt := formatProgressTime(p.CompletedAt)
	result, err := tx.ExecContext(ctx, `
		INSERT INTO worker_asset_downloads (
			worker_id, asset_key, transfer_id, asset_id, role, state,
			bytes_downloaded, bytes_total, bytes_per_second, eta_seconds,
			attempt, shared_waiters, cache_hit, queued_at, started_at,
			updated_at, completed_at, task_id, scene_ids_json, mime_type,
			sha256, error_code, error_detail, checkpoint_sequence, transfer_generation, received_at,
			http_status, hash_verified, download_work_ms, hash_verify_ms, content_range
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(worker_id, asset_key) DO UPDATE SET
			transfer_id=excluded.transfer_id, asset_id=excluded.asset_id,
			role=excluded.role, state=excluded.state,
			bytes_downloaded=excluded.bytes_downloaded, bytes_total=excluded.bytes_total,
			bytes_per_second=excluded.bytes_per_second, eta_seconds=excluded.eta_seconds,
			attempt=excluded.attempt, shared_waiters=excluded.shared_waiters,
			cache_hit=excluded.cache_hit, queued_at=excluded.queued_at,
			started_at=excluded.started_at, updated_at=excluded.updated_at,
			completed_at=excluded.completed_at, task_id=excluded.task_id,
			scene_ids_json=excluded.scene_ids_json, mime_type=excluded.mime_type,
			sha256=excluded.sha256, error_code=excluded.error_code,
			error_detail=excluded.error_detail,
			checkpoint_sequence=excluded.checkpoint_sequence,
			transfer_generation=excluded.transfer_generation,
			received_at=excluded.received_at, http_status=excluded.http_status,
			hash_verified=excluded.hash_verified,
			download_work_ms=excluded.download_work_ms,
			hash_verify_ms=excluded.hash_verify_ms,
			content_range=excluded.content_range
		WHERE (excluded.transfer_generation > worker_asset_downloads.transfer_generation)
		   OR (excluded.transfer_generation = worker_asset_downloads.transfer_generation
		       AND worker_asset_downloads.state NOT IN ('READY','FAILED','CANCELLED')
		       AND (excluded.checkpoint_sequence > worker_asset_downloads.checkpoint_sequence
		            OR excluded.state IN ('READY','FAILED','CANCELLED')))
		   OR (excluded.transfer_generation = worker_asset_downloads.transfer_generation
		       AND worker_asset_downloads.state IN ('READY','FAILED','CANCELLED')
		       AND excluded.state IN ('READY','FAILED','CANCELLED')
		       AND excluded.checkpoint_sequence > worker_asset_downloads.checkpoint_sequence)`,
		p.WorkerID, p.AssetKey, p.TransferID, p.AssetID, p.Role, p.State,
		p.BytesDownloaded, p.BytesTotal, p.BytesPerSecond, p.ETASeconds,
		p.Attempt, p.SharedWaiters, boolToSQLite(p.CacheHit), queuedAt, startedAt,
		updatedAt, completedAt, p.TaskID, string(scenes), p.MIMEType, p.SHA256,
		p.ErrorCode, p.ErrorDetail, p.CheckpointSequence, p.TransferGeneration, now,
		p.HTTPStatus, boolToSQLite(p.HashVerified), p.DownloadWorkMS, p.HashVerifyMS, p.ContentRange,
	)
	if err != nil {
		return fmt.Errorf("asset download progress: upsert latest: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("asset download progress: rows affected: %w", err)
	}
	if changed == 0 {
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("asset download progress: commit stale checkpoint: %w", err)
		}
		return nil
	}

	for _, ref := range jobRefs {
		refScenes, err := json.Marshal(uniqueNonEmptyStrings(ref.SceneIDs))
		if err != nil {
			return fmt.Errorf("asset download progress: encode job scenes: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO job_asset_refs (
				job_id, worker_id, asset_key, transfer_id, asset_id, role,
				scene_ids_json, task_id, created_at, transfer_generation
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(job_id, worker_id, asset_key) DO UPDATE SET
				transfer_id=excluded.transfer_id, asset_id=excluded.asset_id,
				role=excluded.role, scene_ids_json=excluded.scene_ids_json,
				task_id=excluded.task_id, transfer_generation=excluded.transfer_generation
			WHERE excluded.transfer_generation >= job_asset_refs.transfer_generation`,
			ref.JobID, p.WorkerID, p.AssetKey, p.TransferID, p.AssetID, p.Role,
			string(refScenes), ref.TaskID, now, p.TransferGeneration,
		); err != nil {
			return fmt.Errorf("asset download progress: upsert job ref %s: %w", ref.JobID, err)
		}
		if p.SHA256 != "" && p.HashVerified && (strings.EqualFold(p.State, "READY") || strings.EqualFold(p.State, "CACHE_HIT")) {
			evidenceSource := "download"
			if p.CacheHit {
				evidenceSource = "cache_hit"
			}
			logicalResult, err := tx.ExecContext(ctx, `INSERT INTO job_required_asset_transfers
				(job_id,asset_id,worker_id,asset_key,transfer_id,matched_sha256,created_at,evidence_source,verified_at,transfer_generation,job_revision,task_id)
				SELECT r.job_id,r.asset_id,?,?,?,LOWER(r.sha256),?,?,?,?,?,?
				  FROM job_required_assets r
			  JOIN tasks t ON t.job_id=r.job_id AND t.task_id=?
				 WHERE r.job_id=? AND LOWER(r.sha256)=LOWER(?)
				   AND (?=0 OR EXISTS (SELECT 1 FROM asset_identity_catalog i
				     WHERE i.asset_id=r.asset_id AND LOWER(i.sha256)=LOWER(r.sha256) AND i.size_bytes=r.size_bytes
				       AND i.worker_id=? AND i.verification_status='MEDIA_VERIFIED' AND i.media_metadata_verified=1))
				ON CONFLICT(job_id,asset_id,worker_id,asset_key) DO UPDATE SET
					transfer_id=excluded.transfer_id,created_at=excluded.created_at,evidence_source=excluded.evidence_source,
					verified_at=excluded.verified_at,transfer_generation=excluded.transfer_generation,job_revision=excluded.job_revision,task_id=excluded.task_id
				WHERE excluded.matched_sha256=job_required_asset_transfers.matched_sha256
				  AND excluded.transfer_generation>=job_required_asset_transfers.transfer_generation`,
				p.WorkerID, p.AssetKey, p.TransferID, now, evidenceSource, now, p.TransferGeneration, ref.Revision, ref.TaskID,
				ref.TaskID, ref.JobID, p.SHA256, boolToSQLite(!p.CacheHit), p.WorkerID)
			if err != nil {
				return fmt.Errorf("asset download progress: upsert logical asset refs for job %s: %w", ref.JobID, err)
			}
			changed, err := logicalResult.RowsAffected()
			if err != nil {
				return fmt.Errorf("asset download progress: logical asset rows affected: %w", err)
			}
			if changed == 0 {
				var conflicting int
				if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM job_required_assets r JOIN job_required_asset_transfers x ON x.job_id=r.job_id AND x.asset_id=r.asset_id WHERE r.job_id=? AND LOWER(r.sha256)=LOWER(?) AND LOWER(x.matched_sha256)<>LOWER(r.sha256)`, ref.JobID, p.SHA256).Scan(&conflicting); err != nil {
					return fmt.Errorf("asset download progress: inspect logical identity conflict: %w", err)
				}
				if conflicting > 0 {
					return fmt.Errorf("asset download progress: asset_transfer_identity_conflict job=%s", ref.JobID)
				}
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("asset download progress: commit: %w", err)
	}
	return nil
}

func normalizeAssetJobRefs(refs []AssetDownloadJobRef, jobIDs []string, taskID string, sceneIDs []string) []AssetDownloadJobRef {
	if len(refs) == 0 {
		refs = make([]AssetDownloadJobRef, 0, len(jobIDs))
		for _, jobID := range uniqueNonEmptyStrings(jobIDs) {
			refs = append(refs, AssetDownloadJobRef{JobID: jobID, TaskID: taskID, SceneIDs: sceneIDs})
		}
	}
	seen := make(map[string]struct{}, len(refs))
	out := make([]AssetDownloadJobRef, 0, len(refs))
	for _, ref := range refs {
		if ref.JobID == "" {
			continue
		}
		if _, ok := seen[ref.JobID]; ok {
			continue
		}
		seen[ref.JobID] = struct{}{}
		ref.SceneIDs = uniqueNonEmptyStrings(ref.SceneIDs)
		out = append(out, ref)
	}
	return out
}

func formatProgressTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func boolToSQLite(v bool) int {
	if v {
		return 1
	}
	return 0
}

func uniqueNonEmptyStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}
