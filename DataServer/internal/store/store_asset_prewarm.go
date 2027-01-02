package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

var ErrAssetPrewarmIdempotencyConflict = errors.New("asset prewarm request id reused with different identity")
var ErrAssetPrewarmRequestExpired = errors.New("asset prewarm request expired")

const assetPrewarmRequestTTL = 45 * time.Minute

type AssetPrewarmRequestCreate struct {
	RequestID, WorkerID, OwnerClientID, RequestHash string
	Items                                           []AssetPrewarmRequestItemCreate
}

type AssetPrewarmRequestItemCreate struct {
	SHA256, Kind string
	SizeBytes    int64
	CertifyVideo bool
}

type AssetPrewarmRequestView struct {
	RequestID string                        `json:"request_id"`
	WorkerID  string                        `json:"worker_id"`
	State     string                        `json:"state"`
	CreatedAt string                        `json:"created_at"`
	UpdatedAt string                        `json:"updated_at"`
	ExpiresAt string                        `json:"expires_at"`
	Items     []AssetPrewarmRequestItemView `json:"items"`
}

type AssetPrewarmRequestItemView struct {
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
	Kind      string `json:"kind"`
	State     string `json:"state"`
	ErrorCode string `json:"error_code,omitempty"`
	UpdatedAt string `json:"updated_at"`
}

func (s *SQLiteStore) CreateAssetPrewarmRequest(ctx context.Context, req AssetPrewarmRequestCreate) (bool, error) {
	if s == nil || req.RequestID == "" || req.WorkerID == "" || req.OwnerClientID == "" || req.RequestHash == "" || len(req.Items) == 0 {
		return false, errors.New("asset prewarm request is incomplete")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin asset prewarm request: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	expiresAt := time.Now().UTC().Add(assetPrewarmRequestTTL).Format(time.RFC3339Nano)
	result, err := tx.ExecContext(ctx, `INSERT INTO asset_prewarm_requests (request_id, worker_id, owner_client_id, request_hash, state, item_count, created_at, updated_at, expires_at) VALUES (?, ?, ?, ?, 'QUEUED', ?, ?, ?, ?) ON CONFLICT(request_id) DO NOTHING`, req.RequestID, req.WorkerID, req.OwnerClientID, req.RequestHash, len(req.Items), now, now, expiresAt)
	if err != nil {
		return false, fmt.Errorf("insert asset prewarm request: %w", err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read asset prewarm request insert: %w", err)
	}
	if inserted == 0 {
		var workerID, ownerID, requestHash, state string
		var itemCount int
		if err := tx.QueryRowContext(ctx, `SELECT worker_id, owner_client_id, request_hash, item_count, state FROM asset_prewarm_requests WHERE request_id=?`, req.RequestID).Scan(&workerID, &ownerID, &requestHash, &itemCount, &state); err != nil {
			return false, fmt.Errorf("read existing asset prewarm request: %w", err)
		}
		if workerID != req.WorkerID || ownerID != req.OwnerClientID || requestHash != req.RequestHash || itemCount != len(req.Items) {
			return false, ErrAssetPrewarmIdempotencyConflict
		}
		if state == "FAILED" {
			var itemTotal, dispatchFailures int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*), SUM(CASE WHEN error_code='dispatch_failed' THEN 1 ELSE 0 END) FROM asset_prewarm_request_items WHERE request_id=? AND state='FAILED'`, req.RequestID).Scan(&itemTotal, &dispatchFailures); err != nil {
				return false, fmt.Errorf("read asset prewarm dispatch retry state: %w", err)
			}
			if itemTotal > 0 && itemTotal == dispatchFailures {
				if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_request_items SET state='QUEUED', error_code='', updated_at=? WHERE request_id=? AND state='FAILED' AND error_code='dispatch_failed'`, now, req.RequestID); err != nil {
					return false, fmt.Errorf("reset asset prewarm dispatch items: %w", err)
				}
				if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_requests SET state='QUEUED', updated_at=? WHERE request_id=? AND state='FAILED'`, now, req.RequestID); err != nil {
					return false, fmt.Errorf("reset asset prewarm dispatch request: %w", err)
				}
				if err := tx.Commit(); err != nil {
					return false, fmt.Errorf("commit asset prewarm dispatch retry: %w", err)
				}
				return true, nil
			}
		}
		return false, tx.Commit()
	}
	for _, item := range req.Items {
		if item.SHA256 == "" || item.SizeBytes <= 0 {
			return false, errors.New("asset prewarm item is incomplete")
		}
		certify := 0
		if item.CertifyVideo {
			certify = 1
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO asset_prewarm_request_items (request_id, asset_sha256, size_bytes, kind, certify_video, state, updated_at) VALUES (?, ?, ?, ?, ?, 'QUEUED', ?)`, req.RequestID, item.SHA256, item.SizeBytes, item.Kind, certify, now); err != nil {
			return false, fmt.Errorf("insert asset prewarm item: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit asset prewarm request: %w", err)
	}
	return true, nil
}

func (s *SQLiteStore) FailAssetPrewarmDispatch(ctx context.Context, requestID string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin asset prewarm dispatch failure: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_request_items SET state='FAILED', error_code='dispatch_failed', updated_at=? WHERE request_id=? AND state='QUEUED'`, now, requestID); err != nil {
		return fmt.Errorf("fail asset prewarm items: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_requests SET state='FAILED', updated_at=? WHERE request_id=? AND state='QUEUED'`, now, requestID); err != nil {
		return fmt.Errorf("fail asset prewarm request: %w", err)
	}
	return tx.Commit()
}

func (s *SQLiteStore) ApplyAssetPrewarmEvent(ctx context.Context, workerID, requestID, sha256 string, sizeBytes int64, eventType string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin asset prewarm event: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var expectedWorker, requestState string
	var expired int
	if err := tx.QueryRowContext(ctx, `SELECT worker_id,state,CASE WHEN expires_at!='' AND julianday(expires_at)<=julianday(?) THEN 1 ELSE 0 END FROM asset_prewarm_requests WHERE request_id=?`, time.Now().UTC().Format(time.RFC3339Nano), requestID).Scan(&expectedWorker, &requestState, &expired); err != nil {
		return fmt.Errorf("read asset prewarm event request: %w", err)
	}
	if expectedWorker != workerID {
		return errors.New("asset prewarm event worker mismatch")
	}
	if requestState == "EXPIRED" || expired == 1 {
		now := time.Now().UTC().Format(time.RFC3339Nano)
		if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_requests SET state='EXPIRED',updated_at=? WHERE request_id=? AND state IN ('QUEUED','RUNNING')`, now, requestID); err != nil {
			return fmt.Errorf("expire asset prewarm request: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_request_items SET state='EXPIRED',updated_at=? WHERE request_id=? AND state='QUEUED'`, now, requestID); err != nil {
			return fmt.Errorf("expire asset prewarm items: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit expired asset prewarm event: %w", err)
		}
		return ErrAssetPrewarmRequestExpired
	}
	itemState := ""
	switch eventType {
	case "asset_prewarm_started":
		itemState = "RUNNING"
	case "asset_prewarm_ready":
		itemState = "READY"
	case "asset_prewarm_failed":
		itemState = "FAILED"
	case "asset_prewarm_certified":
		itemState = "CERTIFIED"
	default:
		return errors.New("unsupported asset prewarm event")
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	var result sql.Result
	if itemState == "RUNNING" {
		// Item rows intentionally have no RUNNING state. Track the request-level
		// transition while preserving the item state until its result arrives.
		var current string
		if err := tx.QueryRowContext(ctx, `SELECT state FROM asset_prewarm_request_items WHERE request_id=? AND asset_sha256=? AND size_bytes=?`, requestID, sha256, sizeBytes).Scan(&current); err != nil {
			return fmt.Errorf("asset prewarm started item identity mismatch: %w", err)
		}
		if current != "QUEUED" && current != "READY" && current != "CERTIFIED" {
			return fmt.Errorf("asset prewarm event cannot transition %s to RUNNING", current)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_requests SET state='RUNNING',updated_at=? WHERE request_id=? AND state='QUEUED'`, now, requestID); err != nil {
			return fmt.Errorf("mark asset prewarm request running: %w", err)
		}
		return tx.Commit()
	} else if itemState == "READY" {
		result, err = tx.ExecContext(ctx, `UPDATE asset_prewarm_request_items SET state='READY', error_code='', updated_at=? WHERE request_id=? AND asset_sha256=? AND size_bytes=? AND state='QUEUED'`, now, requestID, sha256, sizeBytes)
	} else if itemState == "FAILED" {
		result, err = tx.ExecContext(ctx, `UPDATE asset_prewarm_request_items SET state='FAILED', error_code='worker_reported_failure', updated_at=? WHERE request_id=? AND asset_sha256=? AND size_bytes=? AND state IN ('QUEUED','READY')`, now, requestID, sha256, sizeBytes)
	} else {
		// The worker emits only the certified event for a certified request;
		// that event also proves the cache download and immutable bytes check
		// completed, so QUEUED may transition directly to CERTIFIED.
		result, err = tx.ExecContext(ctx, `UPDATE asset_prewarm_request_items SET state='CERTIFIED', error_code='', updated_at=? WHERE request_id=? AND asset_sha256=? AND size_bytes=? AND certify_video=1 AND state IN ('QUEUED','READY')`, now, requestID, sha256, sizeBytes)
	}
	if err != nil {
		return fmt.Errorf("apply asset prewarm item event: %w", err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read asset prewarm item event: %w", err)
	}
	if rowsAffected == 0 {
		var current string
		if err := tx.QueryRowContext(ctx, `SELECT state FROM asset_prewarm_request_items WHERE request_id=? AND asset_sha256=? AND size_bytes=?`, requestID, sha256, sizeBytes).Scan(&current); err != nil {
			return fmt.Errorf("asset prewarm event item identity mismatch: %w", err)
		}
		if current != itemState && !(itemState == "READY" && current == "CERTIFIED") {
			return fmt.Errorf("asset prewarm event cannot transition %s to %s", current, itemState)
		}
		return tx.Commit()
	}
	var failed, incomplete int
	if err := tx.QueryRowContext(ctx, `SELECT SUM(CASE WHEN state='FAILED' THEN 1 ELSE 0 END), SUM(CASE WHEN (certify_video=1 AND state!='CERTIFIED') OR (certify_video=0 AND state!='READY') THEN 1 ELSE 0 END) FROM asset_prewarm_request_items WHERE request_id=?`, requestID).Scan(&failed, &incomplete); err != nil {
		return fmt.Errorf("aggregate asset prewarm state: %w", err)
	}
	state := "RUNNING"
	if failed > 0 {
		state = "FAILED"
	} else if incomplete == 0 {
		state = "SUCCEEDED"
	}
	if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_requests SET state=?, updated_at=? WHERE request_id=? AND state!='FAILED'`, state, now, requestID); err != nil {
		return fmt.Errorf("update asset prewarm request state: %w", err)
	}
	return tx.Commit()
}

func (s *SQLiteStore) ExpireAssetPrewarmRequest(ctx context.Context, requestID string) error {
	if s == nil || s.db == nil || requestID == "" {
		return errors.New("asset prewarm expiry requires store and request id")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin asset prewarm expiry: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_request_items SET state='EXPIRED',updated_at=? WHERE request_id=? AND state='QUEUED' AND EXISTS (SELECT 1 FROM asset_prewarm_requests r WHERE r.request_id=? AND r.expires_at!='' AND julianday(r.expires_at)<=julianday(?))`, now, requestID, requestID, now); err != nil {
		return fmt.Errorf("expire asset prewarm items: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE asset_prewarm_requests SET state='EXPIRED',updated_at=? WHERE request_id=? AND state IN ('QUEUED','RUNNING') AND expires_at!='' AND julianday(expires_at)<=julianday(?)`, now, requestID, now); err != nil {
		return fmt.Errorf("expire asset prewarm request: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit asset prewarm expiry: %w", err)
	}
	return nil
}

func (s *SQLiteStore) GetAssetPrewarmRequestForClient(ctx context.Context, requestID, clientID string) (*AssetPrewarmRequestView, error) {
	if err := s.ExpireAssetPrewarmRequest(ctx, requestID); err != nil {
		return nil, err
	}
	var view AssetPrewarmRequestView
	err := s.db.QueryRowContext(ctx, `SELECT request_id, worker_id, state, created_at, updated_at, expires_at FROM asset_prewarm_requests WHERE request_id=? AND owner_client_id=?`, requestID, clientID).Scan(&view.RequestID, &view.WorkerID, &view.State, &view.CreatedAt, &view.UpdatedAt, &view.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get asset prewarm request: %w", err)
	}
	rows, err := s.db.QueryContext(ctx, `SELECT asset_sha256, size_bytes, kind, state, error_code, updated_at FROM asset_prewarm_request_items WHERE request_id=? ORDER BY asset_sha256`, requestID)
	if err != nil {
		return nil, fmt.Errorf("list asset prewarm request items: %w", err)
	}
	defer rows.Close()
	view.Items = make([]AssetPrewarmRequestItemView, 0)
	for rows.Next() {
		var item AssetPrewarmRequestItemView
		if err := rows.Scan(&item.SHA256, &item.SizeBytes, &item.Kind, &item.State, &item.ErrorCode, &item.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan asset prewarm request item: %w", err)
		}
		view.Items = append(view.Items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate asset prewarm request items: %w", err)
	}
	return &view, nil
}
