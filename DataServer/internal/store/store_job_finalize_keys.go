package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

func (s *SQLiteStore) LookupFinalizeJobForClient(ctx context.Context, key, clientID string) (string, bool, error) {
	if s == nil || s.db == nil {
		return "", false, fmt.Errorf("finalize key lookup: store not initialized")
	}
	key, clientID = strings.TrimSpace(key), strings.TrimSpace(clientID)
	if key == "" || clientID == "" {
		return "", false, nil
	}
	var jobID string
	err := s.db.QueryRowContext(ctx, `SELECT k.job_id FROM job_finalize_keys k
		JOIN creator_forwardings f ON f.target_job_id=k.job_id AND f.external_client_id=?
		WHERE k.idempotency_key=? ORDER BY f.created_at DESC LIMIT 1`, clientID, key).Scan(&jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("finalize key lookup: %w", err)
	}
	return jobID, true, nil
}

func (s *SQLiteStore) LookupFinalizeJobAdmin(ctx context.Context, key string) (string, bool, error) {
	if s == nil || s.db == nil {
		return "", false, fmt.Errorf("finalize key lookup: store not initialized")
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return "", false, nil
	}
	var jobID string
	err := s.db.QueryRowContext(ctx, `SELECT job_id FROM job_finalize_keys WHERE idempotency_key=?`, key).Scan(&jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("finalize key lookup: %w", err)
	}
	return jobID, true, nil
}
