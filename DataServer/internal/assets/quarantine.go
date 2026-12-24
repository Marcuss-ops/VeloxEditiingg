package assets

import (
	"context"
	"time"
)

// QuarantinePolicy drives the asset-level Andon (LEAN-09): repeated
// deterministic admission failures within a sliding window trip a quarantine
// that keeps the asset out of admission and prefetch until it expires or an
// operator releases it.
type QuarantinePolicy struct {
	Threshold int
	Window    time.Duration
	TTL       time.Duration
}

// DefaultQuarantinePolicy is the codified threshold: 3 failures within 15
// minutes put the asset aside for 15 minutes.
func DefaultQuarantinePolicy() QuarantinePolicy {
	return QuarantinePolicy{Threshold: 3, Window: 15 * time.Minute, TTL: 15 * time.Minute}
}

// AssetQuarantineRepository is the optional persistence surface for the
// asset failure ledger. Implemented by store.SQLiteAssetRepository.
type AssetQuarantineRepository interface {
	// ActiveAssetQuarantine reports whether the asset is quarantined at now.
	ActiveAssetQuarantine(ctx context.Context, assetID string, now time.Time) (bool, string, error)
	// RecordAssetAdmissionFailure bumps the sliding-window counter and
	// returns quarantined=true when the threshold trips.
	RecordAssetAdmissionFailure(ctx context.Context, assetID, issue string, now time.Time, window time.Duration, threshold int, ttl time.Duration) (bool, error)
	// ReleaseAssetQuarantine clears the ledger row and restores the asset row
	// to READY when it was marked QUARANTINED.
	ReleaseAssetQuarantine(ctx context.Context, assetID string) (bool, error)
	// PruneExpiredAssetQuarantine deletes rows whose expires_at is before now.
	PruneExpiredAssetQuarantine(ctx context.Context, now time.Time) (int64, error)
	// CountActiveAssetQuarantine returns the number of active quarantined assets.
	CountActiveAssetQuarantine(ctx context.Context, now time.Time) (int, error)
}
