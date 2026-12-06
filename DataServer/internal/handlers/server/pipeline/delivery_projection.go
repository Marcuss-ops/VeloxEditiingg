package pipeline

import (
	"context"

	"velox-server/internal/apiwire"
	"velox-server/internal/store"
)

// projectJobDeliveries builds the per-destination status view shared by the
// job polling response and the dedicated deliveries endpoint. The store query
// is scoped to the authenticated M2M client, and the projection contains no
// social credentials.
func projectJobDeliveries(ctx context.Context, db *store.SQLiteStore, jobID, clientID string) ([]apiwire.JobDeliveryStatus, error) {
	rows, err := db.ListJobDeliveriesByJobForClient(ctx, jobID, clientID)
	if err != nil {
		return nil, err
	}
	deliveries := make([]apiwire.JobDeliveryStatus, 0, len(rows))
	for _, row := range rows {
		deliveries = append(deliveries, apiwire.JobDeliveryStatus{
			DeliveryID:       row.DeliveryID,
			ArtifactID:       row.ArtifactID,
			PublicationID:    row.PublicationID,
			DestinationID:    row.DestinationID,
			Status:           string(row.Status),
			Attempt:          row.AttemptCount,
			MaxAttempts:      row.MaxAttempts,
			NextRetryAt:      row.NextAttemptAt,
			LastErrorCode:    row.LastError,
			LastErrorMessage: row.LastErrorMessage,
			PlatformMediaID:  row.RemoteID,
			PlatformURL:      row.RemoteURL,
			CompletedAt:      row.CompletedAt,
		})
	}
	return deliveries, nil
}
