package deliverystore

import (
	"context"
	"database/sql"
	"fmt"

	"velox-server/internal/deliverycontract"
	"velox-server/internal/storecore"
)

// InsertPendingJobDeliveryTx writes the canonical pending delivery projection
// inside the caller's transaction. Finalization, media-probe completion, and
// completion recovery share this contract so identity, retry budget, and
// idempotency behavior cannot drift between lifecycle paths.
func InsertPendingJobDeliveryTx(
	ctx context.Context,
	tx *sql.Tx,
	deliveryID, artifactID, publicationID, destinationID string,
	maxAttempts int,
	now string,
) error {
	if tx == nil {
		return fmt.Errorf("deliverystore: pending delivery transaction is nil")
	}
	if deliveryID == "" || artifactID == "" || destinationID == "" || now == "" {
		return fmt.Errorf("deliverystore: pending delivery identity and timestamp are required")
	}
	if maxAttempts < 0 {
		return fmt.Errorf("deliverystore: pending delivery max_attempts must be non-negative")
	}
	idempotencyKey := artifactID + "_" + publicationID + "_" + destinationID
	_, err := tx.ExecContext(ctx, `
		INSERT INTO job_deliveries
			(delivery_id, artifact_id, publication_id, destination_id, status,
			 max_attempts, idempotency_key, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(artifact_id, publication_id, destination_id) DO NOTHING`,
		deliveryID, artifactID, publicationID, destinationID,
		deliverycontract.DeliveryPending, maxAttempts, idempotencyKey, now, now)
	if err != nil {
		return storecore.WrapDBInfrastructure("InsertPendingJobDeliveryTx exec", err)
	}
	return nil
}
