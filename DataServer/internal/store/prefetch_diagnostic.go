package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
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
}

type PrefetchDiagnosticAsset struct {
	AssetID    string `json:"asset_id"`
	AssetKey   string `json:"asset_key"`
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
		if err == sql.ErrNoRows {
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
	return &job, nil
}

func (s *SQLiteStore) ListPrefetchDownloadRecords(ctx context.Context, jobID string) ([]PrefetchDownloadRecord, error) {
	if s == nil || s.DB() == nil {
		return nil, fmt.Errorf("store: prefetch diagnostic database is unavailable")
	}
	rows, err := s.DB().QueryContext(ctx, `
		SELECT d.asset_id, c.asset_id AS source_asset_id,
		       d.state, d.attempt, d.bytes_downloaded, d.bytes_total,
		       d.error_code, d.error_detail, d.worker_id, d.updated_at,
		       d.http_status, d.content_range
		  FROM job_asset_refs r
		  JOIN worker_asset_downloads d
		    ON d.worker_id = r.worker_id AND d.asset_key = r.asset_key
		  LEFT JOIN asset_identity_catalog c
		    ON c.sha256 = d.asset_id
		 WHERE r.job_id = ?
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
