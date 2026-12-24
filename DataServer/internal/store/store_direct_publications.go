package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// DirectPublicationRecord is one workspace-scoped direct social publication
// response, used for M2M idempotency (ARCH-04).
type DirectPublicationRecord struct {
	PublicationID  string
	WorkspaceID    int64
	IdempotencyKey string
	RequestHash    string
	ResponseJSON   []byte
}

var (
	// ErrDirectPublicationConflict signals a reused idempotency key with a
	// different request payload hash.
	ErrDirectPublicationConflict = errors.New("direct publication idempotency conflict")
	// ErrDirectPublicationNotFound is returned when no row matches the lookup.
	ErrDirectPublicationNotFound = errors.New("direct publication not found")
)

// InsertDirectPublicationIdempotent inserts the publication or returns the
// stored request hash when workspace+idempotency key already exists. The
// INSERT and SELECT run in one transaction so two concurrent callers cannot
// observe a half-written idempotency decision.
func (s *SQLiteStore) InsertDirectPublicationIdempotent(ctx context.Context, rec DirectPublicationRecord, now time.Time) (string, error) {
	if s == nil || s.db == nil {
		return "", errors.New("direct publication store unavailable")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", fmt.Errorf("insert direct publication begin: %w", err)
	}
	defer tx.Rollback()
	stamp := now.UTC().Format(time.RFC3339Nano)
	if _, err := tx.ExecContext(ctx, `INSERT INTO direct_social_publications
		(publication_id, workspace_id, idempotency_key, request_hash, response_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(workspace_id, idempotency_key) DO NOTHING`,
		rec.PublicationID, rec.WorkspaceID, rec.IdempotencyKey, rec.RequestHash, string(rec.ResponseJSON), stamp, stamp); err != nil {
		return "", fmt.Errorf("insert direct publication: %w", err)
	}
	var stored string
	if err := tx.QueryRowContext(ctx, `SELECT request_hash FROM direct_social_publications WHERE workspace_id=? AND idempotency_key=?`, rec.WorkspaceID, rec.IdempotencyKey).Scan(&stored); err != nil {
		return "", fmt.Errorf("read direct publication idempotency record: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("insert direct publication commit: %w", err)
	}
	if stored != rec.RequestHash {
		return "", ErrDirectPublicationConflict
	}
	return stored, nil
}

// UpdateDirectPublicationResponse replaces the response JSON for an existing
// publication. Exactly one row must be affected.
func (s *SQLiteStore) UpdateDirectPublicationResponse(ctx context.Context, publicationID string, responseJSON []byte, now time.Time) error {
	if s == nil || s.db == nil {
		return errors.New("direct publication store unavailable")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE direct_social_publications SET response_json=?, updated_at=? WHERE publication_id=?`, string(responseJSON), now.UTC().Format(time.RFC3339Nano), publicationID)
	if err != nil {
		return fmt.Errorf("update direct publication: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("direct publication update affected check: %w", err)
	}
	if affected != 1 {
		if affected == 0 {
			return ErrDirectPublicationNotFound
		}
		return fmt.Errorf("direct publication update affected %d rows", affected)
	}
	return nil
}

// GetDirectPublication loads one publication response by workspace identity.
func (s *SQLiteStore) GetDirectPublication(ctx context.Context, workspaceID int64, publicationID string) (*DirectPublicationRecord, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("direct publication store unavailable")
	}
	var rec DirectPublicationRecord
	var body string
	err := s.db.QueryRowContext(ctx, `SELECT response_json FROM direct_social_publications WHERE workspace_id=? AND publication_id=?`, workspaceID, publicationID).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrDirectPublicationNotFound
	}
	if err != nil {
		return nil, err
	}
	rec.WorkspaceID = workspaceID
	rec.PublicationID = publicationID
	rec.ResponseJSON = []byte(body)
	return &rec, nil
}
