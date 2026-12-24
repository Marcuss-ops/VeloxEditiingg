package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

var _ interface {
	ActiveAssetQuarantine(context.Context, string, time.Time) (bool, string, error)
	RecordAssetAdmissionFailure(context.Context, string, string, time.Time, time.Duration, int, time.Duration) (bool, error)
	ReleaseAssetQuarantine(context.Context, string) (bool, error)
	PruneExpiredAssetQuarantine(context.Context, time.Time) (int64, error)
	CountActiveAssetQuarantine(context.Context, time.Time) (int, error)
} = (*SQLiteAssetRepository)(nil)

func formatQuarantineTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func (r *SQLiteAssetRepository) ActiveAssetQuarantine(ctx context.Context, assetID string, now time.Time) (bool, string, error) {
	if r.store == nil || r.store.db == nil {
		return false, "", nil
	}
	var reason, expires string
	err := r.store.db.QueryRowContext(ctx,
		`SELECT reason, expires_at FROM asset_quarantine WHERE asset_id = ?`, assetID).
		Scan(&reason, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return false, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("read asset quarantine: %w", err)
	}
	exp, parseErr := time.Parse(time.RFC3339Nano, expires)
	if parseErr != nil {
		exp, parseErr = time.Parse(time.RFC3339, expires)
	}
	if parseErr != nil || !exp.After(now.UTC()) {
		return false, "", nil
	}
	return true, reason, nil
}

func (r *SQLiteAssetRepository) RecordAssetAdmissionFailure(ctx context.Context, assetID, issue string, now time.Time, window time.Duration, threshold int, ttl time.Duration) (bool, error) {
	if r.store == nil || r.store.db == nil {
		return false, nil
	}
	if threshold <= 0 {
		threshold = 3
	}
	if window <= 0 {
		window = 15 * time.Minute
	}
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	now = now.UTC()
	tx, err := r.store.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin asset quarantine tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var failures int
	var firstFailed, expiresAt string
	err = tx.QueryRowContext(ctx,
		`SELECT failures, first_failed_at, expires_at FROM asset_quarantine WHERE asset_id = ?`, assetID).
		Scan(&failures, &firstFailed, &expiresAt)
	quarantined := false
	switch {
	case errors.Is(err, sql.ErrNoRows):
		failures = 1
		first := formatQuarantineTime(now)
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO asset_quarantine(asset_id, reason, failures, first_failed_at, quarantined_at, expires_at)
			 VALUES (?, ?, 1, ?, '', '')`, assetID, issue, first); err != nil {
			return false, fmt.Errorf("insert asset quarantine: %w", err)
		}
	case err != nil:
		return false, fmt.Errorf("read asset quarantine for update: %w", err)
	default:
		first, parseErr := time.Parse(time.RFC3339Nano, firstFailed)
		if parseErr != nil {
			first, parseErr = time.Parse(time.RFC3339, firstFailed)
		}
		if parseErr != nil || now.Sub(first) > window {
			failures = 1
			firstFailed = formatQuarantineTime(now)
		} else {
			failures++
		}
		if failures >= threshold {
			quarantined = true
			exp := formatQuarantineTime(now.Add(ttl))
			if _, err := tx.ExecContext(ctx,
				`UPDATE asset_quarantine SET reason=?, failures=?, first_failed_at=?, quarantined_at=?, expires_at=? WHERE asset_id=?`,
				issue, failures, firstFailed, formatQuarantineTime(now), exp, assetID); err != nil {
				return false, fmt.Errorf("quarantine asset: %w", err)
			}
			if _, err := tx.ExecContext(ctx,
				`UPDATE assets SET status = 'QUARANTINED' WHERE asset_id = ? AND status IN ('READY','PENDING')`, assetID); err != nil {
				return false, fmt.Errorf("mark asset quarantined: %w", err)
			}
		} else {
			if _, err := tx.ExecContext(ctx,
				`UPDATE asset_quarantine SET reason=?, failures=?, first_failed_at=? WHERE asset_id=?`,
				issue, failures, firstFailed, assetID); err != nil {
				return false, fmt.Errorf("update asset quarantine failures: %w", err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit asset quarantine: %w", err)
	}
	return quarantined, nil
}

func (r *SQLiteAssetRepository) ReleaseAssetQuarantine(ctx context.Context, assetID string) (bool, error) {
	if r.store == nil || r.store.db == nil {
		return false, nil
	}
	tx, err := r.store.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `DELETE FROM asset_quarantine WHERE asset_id = ?`, assetID)
	if err != nil {
		return false, fmt.Errorf("delete asset quarantine: %w", err)
	}
	n, _ := res.RowsAffected()
	if _, err := tx.ExecContext(ctx,
		`UPDATE assets SET status = 'READY' WHERE asset_id = ? AND status = 'QUARANTINED'`, assetID); err != nil {
		return false, fmt.Errorf("restore quarantined asset: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return n > 0, nil
}

func (r *SQLiteAssetRepository) PruneExpiredAssetQuarantine(ctx context.Context, now time.Time) (int64, error) {
	if r.store == nil || r.store.db == nil {
		return 0, nil
	}
	nowStr := formatQuarantineTime(now)
	res, err := r.store.db.ExecContext(ctx,
		`DELETE FROM asset_quarantine WHERE expires_at != '' AND expires_at < ?`, nowStr)
	if err != nil {
		return 0, fmt.Errorf("prune asset quarantine: %w", err)
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		if _, err := r.store.db.ExecContext(ctx,
			`UPDATE assets SET status = 'READY' WHERE status = 'QUARANTINED' AND asset_id NOT IN (SELECT asset_id FROM asset_quarantine WHERE expires_at != '' AND expires_at >= ?)`, nowStr); err != nil {
			return n, fmt.Errorf("restore expired quarantine assets: %w", err)
		}
	}
	return n, nil
}

func (r *SQLiteAssetRepository) CountActiveAssetQuarantine(ctx context.Context, now time.Time) (int, error) {
	if r.store == nil || r.store.db == nil {
		return 0, nil
	}
	var count int
	err := r.store.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM asset_quarantine WHERE expires_at != '' AND expires_at >= ?`, formatQuarantineTime(now)).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count asset quarantine: %w", err)
	}
	return count, nil
}
