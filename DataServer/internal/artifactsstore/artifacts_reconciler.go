package artifactsstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"velox-server/internal/outbox"
	"velox-server/internal/storecore"
)

// ErrArtifactAlreadyQuarantined indicates that a concurrent reconciler or
// foreground transition already moved the artifact out of READY.
var ErrArtifactAlreadyQuarantined = errors.New("artifactsstore: artifact already quarantined")

// ReadyArtifact is the persistence projection used by the artifact reconciler
// to compare durable READY rows with final blobs on disk.
type ReadyArtifact struct {
	ArtifactID string
	StorageKey string
	VerifiedAt time.Time
}

// ArtifactReconcilerRepository owns the SQL used by the artifact cleanup
// orchestrator. It exposes domain-shaped projections and atomic/CAS methods;
// callers never receive *sql.Rows or *sql.Tx.
type ArtifactReconcilerRepository struct {
	db      *sql.DB
	gcStore *ArtifactGCStore
}

func NewArtifactReconcilerRepository(db *sql.DB) *ArtifactReconcilerRepository {
	if db == nil {
		panic("artifactsstore: NewArtifactReconcilerRepository requires a non-nil database")
	}
	return &ArtifactReconcilerRepository{db: db, gcStore: NewArtifactGCStore(db)}
}

// GCStore returns the typed artifact-GC gateway backed by the same database.
func (r *ArtifactReconcilerRepository) GCStore() *ArtifactGCStore { return r.gcStore }

func (r *ArtifactReconcilerRepository) ListReadyArtifacts(ctx context.Context) (map[string]ReadyArtifact, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT storage_key, id, COALESCE(verified_at, '')
		FROM artifacts
		WHERE status = 'READY'
		  AND storage_provider = 'local'
		  AND storage_key <> ''
		  AND verified_at IS NOT NULL AND verified_at <> ''`)
	if err != nil {
		return nil, fmt.Errorf("artifactsstore: list ready artifacts: %w", err)
	}
	defer rows.Close()

	out := make(map[string]ReadyArtifact, 1024)
	for rows.Next() {
		var key, id, verified string
		if err := rows.Scan(&key, &id, &verified); err != nil {
			return nil, fmt.Errorf("artifactsstore: list ready artifacts scan: %w", err)
		}
		var verifiedAt time.Time
		if verified != "" {
			parsed, err := time.Parse(time.RFC3339, verified)
			if err != nil {
				return nil, fmt.Errorf("artifactsstore: list ready artifacts parse verified_at: %w", err)
			}
			verifiedAt = parsed
		}
		out[key] = ReadyArtifact{ArtifactID: id, StorageKey: key, VerifiedAt: verifiedAt}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("artifactsstore: list ready artifacts rows: %w", err)
	}
	return out, nil
}

func (r *ArtifactReconcilerRepository) ListStuckArtifacts(ctx context.Context, olderThan time.Time, limit int) ([]string, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT id FROM artifacts
		WHERE status = 'STAGING'
		  AND created_at <> ''
		  AND created_at < ?
		ORDER BY created_at ASC
		LIMIT ?`, olderThan.UTC().Format(time.RFC3339), limit)
	if err != nil {
		return nil, fmt.Errorf("artifactsstore: list stuck artifacts: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("artifactsstore: list stuck artifacts scan: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("artifactsstore: list stuck artifacts rows: %w", err)
	}
	return ids, nil
}

func (r *ArtifactReconcilerRepository) EnqueueArtifactGC(ctx context.Context, artifactID, reason string, eligibleAt time.Time) error {
	var storageKey, localPath string
	if err := r.db.QueryRowContext(ctx, `SELECT COALESCE(storage_key,''), COALESCE(local_path,'') FROM artifacts WHERE id=?`, artifactID).Scan(&storageKey, &localPath); err != nil {
		return fmt.Errorf("artifactsstore: inspect artifact for GC: %w", err)
	}
	if storageKey == "" && localPath == "" {
		// A failed STAGING row without either path has no object to collect.
		return nil
	}
	return r.gcStore.EnqueueArtifactGCCandidate(ctx, artifactID, reason, eligibleAt)
}

func (r *ArtifactReconcilerRepository) MarkStuckArtifactFailed(ctx context.Context, artifactID string) (bool, error) {
	res, err := r.db.ExecContext(ctx, `
		UPDATE artifacts SET status = 'FAILED'
		WHERE id = ? AND status = 'STAGING'`, artifactID)
	if err != nil {
		return false, fmt.Errorf("artifactsstore: mark stuck artifact failed: %w", err)
	}
	n, err := storecore.ReadRowsAffected(res, "mark stuck artifact failed")
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// QuarantineReadyArtifact atomically changes READY -> QUARANTINED and records
// the quarantine time in the same transaction. The audit row is already
// processed because no dispatcher handler consumes quarantine events.
func (r *ArtifactReconcilerRepository) QuarantineReadyArtifact(ctx context.Context, artifactID, reason string, now time.Time) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("artifactsstore: quarantine begin: %w", err)
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx, `
		UPDATE artifacts SET status = 'QUARANTINED'
		WHERE id = ? AND status = 'READY'`, artifactID)
	if err != nil {
		return fmt.Errorf("artifactsstore: quarantine update: %w", err)
	}
	n, err := storecore.ReadRowsAffected(res, "quarantine ready artifact")
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrArtifactAlreadyQuarantined
	}

	payload, err := json.Marshal(map[string]string{
		"artifact_id": artifactID,
		"reason":      reason,
		"detected_at": now.UTC().Format(time.RFC3339),
	})
	if err != nil {
		return fmt.Errorf("artifactsstore: quarantine payload: %w", err)
	}
	auditStore := outbox.NewStore(r.db)
	auditStore.NowFn = func() time.Time { return now }
	eventID, err := auditStore.Insert(ctx, tx, outbox.InsertParams{
		AggregateType: "artifact",
		AggregateID:   artifactID,
		EventType:     "ARTIFACT_QUARANTINED",
		Payload:       payload,
		AvailableAt:   now,
	})
	if err != nil {
		return fmt.Errorf("artifactsstore: quarantine audit insert: %w", err)
	}
	// This row records the durable quarantine time for retention. There is no
	// dispatcher handler for it, so it must not enter the command queue.
	if _, err := tx.ExecContext(ctx, `UPDATE outbox_events SET status='PROCESSED', processed_at=? WHERE event_id=?`,
		now.UTC().Format(time.RFC3339Nano), eventID); err != nil {
		return fmt.Errorf("artifactsstore: quarantine audit status: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("artifactsstore: quarantine commit: %w", err)
	}
	return nil
}

var _ = (*ArtifactReconcilerRepository)(nil)
