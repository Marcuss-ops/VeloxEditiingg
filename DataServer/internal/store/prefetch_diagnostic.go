package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"velox-shared/contract"
)

// PrefetchDiagnosticJob is the read projection required by the prefetch
// diagnostic endpoint. Persistence details stay behind SQLiteStore.
type PrefetchDiagnosticJob struct {
	Status               string
	CreatedAt            string
	StartedAt            string
	AssignedAt           string
	WorkerName           string
	RuntimeAssetsPending bool
	Assets               []PrefetchDiagnosticAsset
	Task                 *PrefetchDiagnosticTask
}

type PrefetchDiagnosticTask struct {
	TaskID                  string `json:"task_id"`
	Status                  string `json:"status"`
	Revision                int    `json:"revision"`
	ExecutorID              string `json:"executor_id"`
	RuntimeAssetsPending    bool   `json:"runtime_assets_pending"`
	RuntimeAssetsCount      int    `json:"runtime_assets_count"`
	CompiledPlanAssetsCount int    `json:"compiled_plan_assets_count"`
	CompiledPlanSHA256      string `json:"compiled_plan_sha256,omitempty"`
	SpecError               string `json:"spec_error,omitempty"`
}

type PrefetchDiagnosticAsset struct {
	AssetID    string `json:"asset_id"`
	AssetKey   string `json:"asset_key"`
	SHA256     string `json:"sha256,omitempty"`
	SourceURI  string `json:"source_uri,omitempty"`
	Kind       string `json:"kind"`
	Role       string `json:"role"`
	SizeBytes  int64  `json:"size_bytes"`
	DurationMS int64  `json:"duration_ms"`
}

type PrefetchDownloadRecord struct {
	AssetID         string
	SourceAssetID   string
	State           string
	Attempt         int
	BytesDownloaded int64
	BytesTotal      int64
	ErrorCode       string
	ErrorDetail     string
	WorkerID        string
	UpdatedAt       string
	HTTPStatus      int
	ContentRange    string
}

type PrefetchAssetEvidenceSummary struct {
	RequiredLogical int      `json:"required_logical"`
	VerifiedLogical int      `json:"verified_logical"`
	UniqueContent   int      `json:"unique_content"`
	MissingEvidence int      `json:"missing_evidence"`
	ActualDownloads int      `json:"actual_downloads"`
	MissingAssetIDs []string `json:"missing_asset_ids"`
	Conflicts       []string `json:"conflicts"`
}

func (s *SQLiteStore) PrefetchAssetEvidence(ctx context.Context, jobID string) (PrefetchAssetEvidenceSummary, error) {
	if s == nil || s.DB() == nil {
		return PrefetchAssetEvidenceSummary{}, fmt.Errorf("store: prefetch evidence database is unavailable")
	}
	rows, err := s.DB().QueryContext(ctx, `
		SELECT r.asset_id,r.sha256,logical.matched_sha256,logical.transfer_id,logical.evidence_source,
		       CASE WHEN logical.asset_id IS NOT NULL AND LOWER(logical.matched_sha256)=LOWER(r.sha256) AND (
		         (logical.evidence_source='download' AND d.hash_verified=1 AND d.state IN ('READY','CACHE_HIT') AND d.transfer_generation=logical.transfer_generation) OR
	         (logical.evidence_source IN ('cache_hit','prefetch_prepared') AND logical.verified_at<>'' AND i.verification_status='MEDIA_VERIFIED' AND i.media_metadata_verified=1 AND LOWER(i.sha256)=LOWER(r.sha256) AND i.size_bytes=r.size_bytes AND i.worker_id=logical.worker_id)
		       ) THEN 1 ELSE 0 END AS evidence_valid
		  FROM job_required_assets r
	  LEFT JOIN job_required_asset_transfers logical ON logical.job_id=r.job_id AND logical.asset_id=r.asset_id
	  LEFT JOIN worker_asset_downloads d ON d.worker_id=logical.worker_id AND d.asset_key=logical.asset_key AND d.task_id=logical.task_id AND d.transfer_generation=logical.transfer_generation
	  LEFT JOIN asset_identity_catalog i ON i.asset_id=r.asset_id
	 WHERE r.job_id=? ORDER BY r.asset_id`, jobID)
	if err != nil {
		return PrefetchAssetEvidenceSummary{}, fmt.Errorf("store: list logical asset evidence: %w", err)
	}
	defer rows.Close()
	type evidence struct {
		sha      string
		valid    bool
		transfer string
		source   string
		conflict bool
	}
	byAsset := map[string]evidence{}
	for rows.Next() {
		var assetID, requiredSHA string
		var matchedSHA, transferID, source sql.NullString
		var valid int
		if err := rows.Scan(&assetID, &requiredSHA, &matchedSHA, &transferID, &source, &valid); err != nil {
			return PrefetchAssetEvidenceSummary{}, fmt.Errorf("store: scan logical asset evidence: %w", err)
		}
		entry := byAsset[assetID]
		entry.sha = strings.ToLower(requiredSHA)
		entry.valid = entry.valid || valid == 1
		entry.conflict = entry.conflict || matchedSHA.Valid && !strings.EqualFold(matchedSHA.String, requiredSHA)
		if valid == 1 && entry.transfer == "" {
			entry.transfer, entry.source = transferID.String, source.String
		}
		byAsset[assetID] = entry
	}
	if err := rows.Err(); err != nil {
		return PrefetchAssetEvidenceSummary{}, fmt.Errorf("store: iterate logical asset evidence: %w", err)
	}
	summary := PrefetchAssetEvidenceSummary{RequiredLogical: len(byAsset), MissingAssetIDs: []string{}, Conflicts: []string{}}
	unique, transfers := map[string]struct{}{}, map[string]struct{}{}
	for assetID, entry := range byAsset {
		if entry.conflict {
			summary.Conflicts = append(summary.Conflicts, assetID)
		}
		if !entry.valid {
			if len(summary.MissingAssetIDs) < 50 {
				summary.MissingAssetIDs = append(summary.MissingAssetIDs, assetID)
			}
			continue
		}
		summary.VerifiedLogical++
		unique[entry.sha] = struct{}{}
		if entry.source == "download" && entry.transfer != "" {
			transfers[entry.transfer] = struct{}{}
		}
	}
	sort.Strings(summary.MissingAssetIDs)
	sort.Strings(summary.Conflicts)
	summary.UniqueContent = len(unique)
	summary.MissingEvidence = summary.RequiredLogical - summary.VerifiedLogical
	summary.ActualDownloads = len(transfers)
	return summary, nil
}

func (s *SQLiteStore) GetPrefetchDiagnosticJob(ctx context.Context, jobID string) (*PrefetchDiagnosticJob, error) {
	if s == nil || s.DB() == nil {
		return nil, fmt.Errorf("store: prefetch diagnostic database is unavailable")
	}
	var (
		job         PrefetchDiagnosticJob
		startedAt   sql.NullString
		assignedAt  sql.NullString
		workerName  sql.NullString
		requestJSON sql.NullString
		pending     sql.NullBool
	)
	err := s.DB().QueryRowContext(ctx,
		`SELECT status, created_at, started_at, assigned_at, worker_name, request_json,
		        json_extract(request_json, '$.runtime_assets_pending')
		   FROM jobs WHERE job_id = ?`, jobID,
	).Scan(&job.Status, &job.CreatedAt, &startedAt, &assignedAt, &workerName, &requestJSON, &pending)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("store: load prefetch diagnostic job: %w", err)
	}
	job.StartedAt = startedAt.String
	job.AssignedAt = assignedAt.String
	job.WorkerName = workerName.String
	job.RuntimeAssetsPending = pending.Bool
	if requestJSON.Valid {
		var payload struct {
			RuntimeAssets []PrefetchDiagnosticAsset `json:"runtime_assets"`
		}
		if err := json.Unmarshal([]byte(requestJSON.String), &payload); err != nil {
			return nil, fmt.Errorf("store: decode prefetch diagnostic job payload: %w", err)
		}
		job.Assets = payload.RuntimeAssets
	}
	job.Task, err = s.GetPrefetchDiagnosticTask(ctx, jobID)
	if err != nil {
		return nil, err
	}
	if job.Task != nil {
		// request_json is the original producer submission and can predate
		// FINALIZE. The assembly task spec is the dispatcher's current source
		// of truth for whether runtime assets are still pending.
		job.RuntimeAssetsPending = job.Task.RuntimeAssetsPending
	}
	return &job, nil
}

func (s *SQLiteStore) GetPrefetchDiagnosticTask(ctx context.Context, jobID string) (*PrefetchDiagnosticTask, error) {
	if s == nil || s.DB() == nil || strings.TrimSpace(jobID) == "" {
		return nil, fmt.Errorf("store: prefetch diagnostic task query is unavailable")
	}
	var task PrefetchDiagnosticTask
	var payloadJSON string
	err := s.DB().QueryRowContext(ctx, `
		SELECT t.task_id,t.status,t.revision,t.executor_id,COALESCE(s.payload_json,'{}')
		  FROM tasks t LEFT JOIN task_specs s ON s.task_id=t.task_id
		 WHERE t.job_id=?
		 ORDER BY CASE WHEN t.executor_id=? THEN 0 ELSE 1 END,
		          t.created_at DESC,t.task_id
		 LIMIT 1`, jobID, contract.VideoAssemblyCopyExecutorID).
		Scan(&task.TaskID, &task.Status, &task.Revision, &task.ExecutorID, &payloadJSON)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("store: load prefetch diagnostic task: %w", err)
	}
	var payload map[string]interface{}
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		task.SpecError = "task_spec_json_invalid"
		return &task, nil
	}
	if runtimeAssets, ok := payload["runtime_assets"].([]interface{}); ok {
		task.RuntimeAssetsCount = len(runtimeAssets)
	}
	task.RuntimeAssetsPending, _ = payload["runtime_assets_pending"].(bool)
	plan, err := contract.DecodeCompiledRenderPlanV2Payload(payload)
	if err != nil || plan == nil {
		task.SpecError = "compiled_render_plan_unavailable_or_invalid"
		return &task, nil
	}
	task.CompiledPlanAssetsCount = len(plan.Assets)
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		task.SpecError = "compiled_render_plan_canonicalization_failed"
		return &task, nil
	}
	hash := sha256.Sum256(canonical)
	task.CompiledPlanSHA256 = hex.EncodeToString(hash[:])
	return &task, nil
}

func (s *SQLiteStore) ListPrefetchDownloadRecords(ctx context.Context, jobID string) ([]PrefetchDownloadRecord, error) {
	if s == nil || s.DB() == nil {
		return nil, fmt.Errorf("store: prefetch diagnostic database is unavailable")
	}
	// The manifest is authoritative for required assets, while the logical
	// transfer table carries the richest evidence. A job that predates the
	// manifest-backed association still exposes its transfer through
	// job_asset_refs, so the fallback join keeps those rows visible.
	rows, err := s.DB().QueryContext(ctx, `
		SELECT r.asset_id,
		       COALESCE(NULLIF(d.asset_id,''), NULLIF(logical.matched_sha256,''), NULLIF(c.asset_id,''), r.sha256),
		       COALESCE(d.state, CASE logical.evidence_source WHEN 'cache_hit' THEN 'CACHE_HIT' WHEN 'prefetch_prepared' THEN 'PREPARED' ELSE '' END),
		       COALESCE(d.attempt,0), COALESCE(d.bytes_downloaded,0), COALESCE(d.bytes_total,0),
		       COALESCE(d.error_code,''), COALESCE(d.error_detail,''), COALESCE(d.worker_id,logical.worker_id,refs.worker_id,''),
		       COALESCE(d.updated_at,logical.verified_at,logical.created_at,''),
		       COALESCE(d.http_status,0), COALESCE(d.content_range,'')
		  FROM job_required_assets r
		  LEFT JOIN job_required_asset_transfers logical
		    ON logical.job_id=r.job_id AND logical.asset_id=r.asset_id
		   AND LOWER(logical.matched_sha256)=LOWER(r.sha256)
		  LEFT JOIN job_asset_refs refs
		    ON refs.job_id=r.job_id AND refs.asset_id=r.asset_id
		  LEFT JOIN worker_asset_downloads d
		    ON d.worker_id=COALESCE(NULLIF(logical.worker_id,''), refs.worker_id)
		   AND d.asset_key=COALESCE(NULLIF(logical.asset_key,''), refs.asset_key)
		   AND (NULLIF(logical.task_id,'') IS NULL OR d.task_id=logical.task_id)
		   AND d.transfer_generation=COALESCE(NULLIF(logical.transfer_generation,0), d.transfer_generation)
		  LEFT JOIN asset_identity_catalog c ON c.asset_id=r.asset_id
		 WHERE r.job_id = ?
		UNION ALL
		SELECT refs.asset_id, COALESCE(NULLIF(d.asset_id,''), NULLIF(refs.asset_id,'')),
		       COALESCE(d.state,''),
		       COALESCE(d.attempt,0), COALESCE(d.bytes_downloaded,0), COALESCE(d.bytes_total,0),
		       COALESCE(d.error_code,''), COALESCE(d.error_detail,''), COALESCE(d.worker_id,refs.worker_id,''),
		       COALESCE(d.updated_at,''), COALESCE(d.http_status,0), COALESCE(d.content_range,'')
		  FROM job_asset_refs refs
		  LEFT JOIN worker_asset_downloads d
		    ON d.worker_id=refs.worker_id AND d.asset_key=refs.asset_key
		 WHERE refs.job_id = ?
		   AND NOT EXISTS (SELECT 1 FROM job_required_assets r
		                    WHERE r.job_id=refs.job_id AND r.asset_id=refs.asset_id)
	 ORDER BY 10 DESC`, jobID, jobID)
	if err != nil {
		return nil, fmt.Errorf("store: list prefetch download records: %w", err)
	}
	defer rows.Close()
	var records []PrefetchDownloadRecord
	for rows.Next() {
		var (
			record          PrefetchDownloadRecord
			assetID         sql.NullString
			sourceID        sql.NullString
			state           sql.NullString
			errorCode       sql.NullString
			errorDetail     sql.NullString
			workerID        sql.NullString
			updatedAt       sql.NullString
			contentRange    sql.NullString
			attempt         sql.NullInt64
			httpStatus      sql.NullInt64
			bytesDownloaded sql.NullInt64
			bytesTotal      sql.NullInt64
		)
		if err := rows.Scan(&assetID, &sourceID, &state, &attempt, &bytesDownloaded, &bytesTotal,
			&errorCode, &errorDetail, &workerID, &updatedAt, &httpStatus, &contentRange); err != nil {
			return nil, fmt.Errorf("store: scan prefetch download record: %w", err)
		}
		record.AssetID = assetID.String
		record.SourceAssetID = sourceID.String
		record.State = state.String
		record.Attempt = int(attempt.Int64)
		record.BytesDownloaded = bytesDownloaded.Int64
		record.BytesTotal = bytesTotal.Int64
		record.ErrorCode = errorCode.String
		record.ErrorDetail = errorDetail.String
		record.WorkerID = workerID.String
		record.UpdatedAt = updatedAt.String
		record.HTTPStatus = int(httpStatus.Int64)
		record.ContentRange = contentRange.String
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate prefetch download records: %w", err)
	}
	return records, nil
}
