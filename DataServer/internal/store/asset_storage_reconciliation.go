package store

import (
	"context"
	"database/sql"
	"fmt"
)

// AssetStorageRow is the repository projection used by the local asset
// storage reconciler. It keeps filesystem policy outside the store while the
// SQL read remains owned by this package.
type AssetStorageRow struct {
	AssetID     string
	Kind        string
	StorageKey  string
	SizeBytes   int64
	CreatedAt   string
	SourceTypes string
}

// AssetStorageReconciliation contains the compare-and-set transition and its
// audit record. Both writes commit together.
type AssetStorageReconciliation struct {
	AssetID        string
	StorageKey     string
	ProposedStatus string
	OccurredAt     string
	ActorID        string
	EventID        string
	BeforeHash     string
	AfterHash      string
	MetadataJSON   string
}

// CountReadyLocalAssets returns the exact number of locally stored READY
// assets with a non-empty storage key.
func (s *SQLiteStore) CountReadyLocalAssets(ctx context.Context) (int, error) {
	var count int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM assets WHERE status='READY' AND storage_provider='local' AND storage_key<>''`).Scan(&count)
	return count, err
}

// ListReadyLocalAssetRows returns one deterministic page of READY/local asset
// rows, including their distinct source types. Pass descending=true for the
// newest sample; otherwise afterCreated/afterID define the ascending cursor.
func (s *SQLiteStore) ListReadyLocalAssetRows(ctx context.Context, afterCreated, afterID string, limit int, descending bool) ([]AssetStorageRow, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("store: asset storage page limit must be positive")
	}
	query := `SELECT a.asset_id,a.kind,a.storage_key,a.size_bytes,a.created_at,
	 COALESCE((SELECT group_concat(DISTINCT source_type) FROM asset_sources WHERE asset_id=a.asset_id),'')
	 FROM assets a WHERE a.status='READY' AND a.storage_provider='local' AND a.storage_key<>''`
	args := []any{}
	if descending {
		query += ` ORDER BY a.created_at DESC,a.asset_id DESC LIMIT ?`
		args = append(args, limit)
	} else if afterCreated != "" {
		query += ` AND (a.created_at>? OR (a.created_at=? AND a.asset_id>?)) ORDER BY a.created_at ASC,a.asset_id ASC LIMIT ?`
		args = append(args, afterCreated, afterCreated, afterID, limit)
	} else {
		query += ` ORDER BY a.created_at ASC,a.asset_id ASC LIMIT ?`
		args = append(args, limit)
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	assets := make([]AssetStorageRow, 0, limit)
	for rows.Next() {
		var row AssetStorageRow
		if err := rows.Scan(&row.AssetID, &row.Kind, &row.StorageKey, &row.SizeBytes, &row.CreatedAt, &row.SourceTypes); err != nil {
			return nil, err
		}
		assets = append(assets, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return assets, nil
}

// ReconcileLocalAsset applies the READY -> QUARANTINED/DELETED CAS and writes
// the associated audit event atomically. A concurrent lifecycle transition
// returns changed=false without adding an audit row.
func (s *SQLiteStore) ReconcileLocalAsset(ctx context.Context, p AssetStorageReconciliation) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var result sql.Result
	if p.ProposedStatus == "DELETED" {
		result, err = tx.ExecContext(ctx, `UPDATE assets SET status='DELETED',deleted_at=? WHERE asset_id=? AND status='READY' AND storage_provider='local' AND storage_key=?`, p.OccurredAt, p.AssetID, p.StorageKey)
	} else if p.ProposedStatus == "QUARANTINED" {
		result, err = tx.ExecContext(ctx, `UPDATE assets SET status='QUARANTINED' WHERE asset_id=? AND status='READY' AND storage_provider='local' AND storage_key=?`, p.AssetID, p.StorageKey)
	} else {
		return false, fmt.Errorf("store: unsupported asset reconciliation status %q", p.ProposedStatus)
	}
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if changed != 1 {
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO audit_events (id,occurred_at,actor_type,actor_id,action,resource_type,resource_id,request_id,trace_id,before_hash,after_hash,metadata_json) VALUES (?,?,'operator',?,'ASSET_STORAGE_RECONCILED','asset',?,'','',?,?,?)`, p.EventID, p.OccurredAt, p.ActorID, p.AssetID, p.BeforeHash, p.AfterHash, p.MetadataJSON); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
