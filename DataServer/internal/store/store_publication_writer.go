package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"velox-server/internal/deliverystore"
	"velox-server/internal/storecore"
)

// PublicationWriter scopes publication mutations to a delivery lease.
type PublicationWriter struct {
	db    *sql.DB
	lease deliverystore.DeliveryLease
}

func (s *SQLiteStore) PublicationWriterForDelivery(lease deliverystore.DeliveryLease) PublicationWriter {
	return PublicationWriter{db: s.db, lease: lease}
}

func (w PublicationWriter) begin(ctx context.Context, publicationID string) (*sql.Tx, error) {
	// The only constructor binds a real delivery lease.
	if w.db == nil {
		return nil, errors.New("publication writer database is not configured")
	}
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	// Read the lease inside the write transaction. A concurrent reclaim that
	// changes the SQLite snapshot prevents this transaction from writing.
	var matched int
	err = tx.QueryRowContext(ctx, `
		SELECT 1 FROM job_deliveries
		WHERE delivery_id = ? AND locked_by = ? AND lease_id = ?
		  AND status = 'RUNNING' AND lease_expires_at >= ?
		  AND COALESCE(publication_id, '') IN ('', ?)`,
		w.lease.DeliveryID, w.lease.RunnerID, w.lease.LeaseID, nowRFC3339(), publicationID).Scan(&matched)
	if err != nil {
		_ = tx.Rollback()
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("publication delivery lease: %w", storecore.ErrLeaseLost)
		}
		return nil, err
	}
	return tx, nil
}
