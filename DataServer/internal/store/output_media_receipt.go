package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

// GetVerifiedOutputMediaMetadataForJob returns the ffprobe facts reported for
// the successful worker attempt whose declared SHA matches the Master-verified
// final artifact bytes. A metadata row for another output or attempt is never
// returned.
func (s *SQLiteStore) GetVerifiedOutputMediaMetadataForJob(ctx context.Context, jobID, sha256 string) (map[string]interface{}, error) {
	if s == nil || s.db == nil || jobID == "" || sha256 == "" {
		return nil, fmt.Errorf("output media receipt: store, job_id and sha256 are required")
	}
	var raw string
	err := s.db.QueryRowContext(ctx, `
		SELECT toa.metadata_json
		FROM task_output_artifacts toa
		JOIN tasks t ON t.task_id=toa.task_id AND t.job_id=?
		JOIN task_attempts ta ON ta.id=toa.attempt_id AND ta.task_id=toa.task_id AND ta.status='SUCCEEDED'
		WHERE LOWER(toa.declared_sha256)=LOWER(?)
		  AND toa.artifact_type IN ('video/mp4','final_video','render.output')
		ORDER BY toa.registered_at DESC, toa.id DESC LIMIT 1`, jobID, sha256).Scan(&raw)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("output media receipt query: %w", err)
	}
	var metadata map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &metadata); err != nil {
		return nil, fmt.Errorf("output media receipt decode: %w", err)
	}
	media, ok := metadata["media_metadata"].(map[string]interface{})
	if !ok || media == nil {
		return nil, nil
	}
	return media, nil
}
