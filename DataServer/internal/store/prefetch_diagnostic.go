package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	rows, err := s.DB().QueryContext(ctx, `
		SELECT COALESCE(logical.asset_id, d.asset_id), c.asset_id AS source_asset_id,
		       d.state, d.attempt, d.bytes_downloaded, d.bytes_total,
		       d.error_code, d.error_detail, d.worker_id, d.updated_at,
		       d.http_status, d.content_range
		  FROM job_asset_refs refs
		  JOIN worker_asset_downloads d
		    ON d.worker_id = refs.worker_id AND d.asset_key = refs.asset_key
		  LEFT JOIN job_required_asset_transfers logical
		    ON logical.job_id = refs.job_id AND logical.worker_id = refs.worker_id AND logical.asset_key = refs.asset_key
		  LEFT JOIN asset_identity_catalog c
		    ON c.sha256 = d.asset_id
		 WHERE refs.job_id = ?
		 ORDER BY d.updated_at DESC`, jobID)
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
