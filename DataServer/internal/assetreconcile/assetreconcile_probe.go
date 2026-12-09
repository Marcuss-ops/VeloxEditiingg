package assetreconcile

import (
	"context"
	"fmt"
	"log"
	"time"
)

// DefaultProbeSample bounds the boot/periodic consistency probe so it
// stays a light read: newest 200 READY/local rows, not the whole registry.
const DefaultProbeSample = 200

// ProbeResult is the light-weight consistency probe emitted at boot and on
// every periodic tick. It never writes: a drifted registry is reported so
// an operator can run the explicit apply, not silently repaired.
type ProbeResult struct {
	GeneratedAt     string `json:"generated_at"`
	ReadyLocal      int    `json:"ready_local"`
	Sampled         int    `json:"sampled"`
	SampleMissing   int    `json:"sample_missing"`
	SampleSizeDrift int    `json:"sample_size_mismatch"`
	DriftDetected   bool   `json:"drift_detected"`
}

// Probe counts READY/local assets and checks the physical file of the
// newest sample. The count is exact; the drift signal is sampled, which is
// enough to make a silent registry/filesystem divergence visible without
// stat'ing the whole registry on every tick.
func (r *Reconciler) Probe(ctx context.Context, sample int) (ProbeResult, error) {
	if sample <= 0 {
		sample = DefaultProbeSample
	}
	result := ProbeResult{GeneratedAt: r.clock.Now().UTC().Format(time.RFC3339Nano)}
	if err := r.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM assets
		 WHERE status = 'READY' AND storage_provider = 'local' AND storage_key <> ''`,
	).Scan(&result.ReadyLocal); err != nil {
		return result, fmt.Errorf("assetreconcile: count ready local assets: %w", err)
	}

	rows, err := r.db.QueryContext(ctx, `
		SELECT a.asset_id, a.kind, a.storage_key, a.size_bytes, a.created_at,
		       COALESCE((SELECT group_concat(DISTINCT s.source_type)
		                   FROM asset_sources s WHERE s.asset_id = a.asset_id), '')
		  FROM assets a
		 WHERE a.status = 'READY'
		   AND a.storage_provider = 'local'
		   AND a.storage_key <> ''
		 ORDER BY a.created_at DESC, a.asset_id DESC
		 LIMIT ?`, sample)
	if err != nil {
		return result, fmt.Errorf("assetreconcile: probe ready local assets: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row assetRow
		if err := rows.Scan(&row.AssetID, &row.Kind, &row.StorageKey,
			&row.SizeBytes, &row.CreatedAt, &row.SourceTypes); err != nil {
			return result, fmt.Errorf("assetreconcile: probe scan: %w", err)
		}
		result.Sampled++
		finding, ok := r.inspect(row)
		if !ok {
			continue
		}
		if finding.Category == SizeMismatch {
			result.SampleSizeDrift++
		} else {
			result.SampleMissing++
		}
	}
	if err := rows.Err(); err != nil {
		return result, fmt.Errorf("assetreconcile: probe rows: %w", err)
	}
	result.DriftDetected = result.SampleMissing+result.SampleSizeDrift > 0
	return result, nil
}

// Run executes the probe at startup and then on every interval until the
// context is cancelled. It is deliberately read-only: the mutating path is
// the explicit `velox-admin reconcile-local-storage --apply` command.
func (r *Reconciler) Run(ctx context.Context, interval time.Duration, sample int) {
	if interval <= 0 {
		interval = 15 * time.Minute
	}
	probe := func(phase string) {
		probeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		result, err := r.Probe(probeCtx, sample)
		if err != nil {
			log.Printf("[ASSET-RECONCILE] %s probe failed: %v", phase, err)
			return
		}
		if result.DriftDetected {
			log.Printf("[ASSET-RECONCILE] %s probe: ready_local=%d sampled=%d missing=%d size_mismatch=%d — run `velox-admin reconcile-local-storage --apply`", phase, result.ReadyLocal, result.Sampled, result.SampleMissing, result.SampleSizeDrift)
			return
		}
		log.Printf("[ASSET-RECONCILE] %s probe: ready_local=%d sampled=%d no drift", phase, result.ReadyLocal, result.Sampled)
	}

	probe("startup")
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Printf("[ASSET-RECONCILE] stopping")
			return
		case <-ticker.C:
			probe("tick")
		}
	}
}
