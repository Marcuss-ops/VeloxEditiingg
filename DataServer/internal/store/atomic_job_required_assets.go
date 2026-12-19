package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"velox-shared/contract"
)

type requiredAssetManifestItem struct {
	assetID string
	sha256  string
	size    int64
	kind    string
	paths   []string
}

// persistJobRequiredAssetsTx stores the immutable required-asset manifest in
// the same transaction as Job+Task acceptance. Transfer telemetry remains a
// separate, worker-reported relation in job_asset_refs.
func persistJobRequiredAssetsTx(ctx context.Context, tx *sql.Tx, jobID, jobPayload, createdAt string) error {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal([]byte(jobPayload), &envelope); err != nil {
		return fmt.Errorf("required asset manifest: decode accepted job payload: %w", err)
	}
	rawPlan, hasPlan := envelope[contract.PayloadKeyCompiledRenderPlanJSON]
	if !hasPlan {
		// Jobs without a compiled V2 plan use the legacy task contract and have
		// no V2 asset manifest to persist.
		return nil
	}
	var planJSON string
	if err := json.Unmarshal(rawPlan, &planJSON); err != nil {
		return fmt.Errorf("required asset manifest: decode compiled plan field: %w", err)
	}
	if strings.TrimSpace(planJSON) == "" {
		return nil
	}
	var plan contract.CompiledRenderPlanV2
	if err := json.Unmarshal([]byte(planJSON), &plan); err != nil {
		return fmt.Errorf("required asset manifest: decode compiled plan: %w", err)
	}
	if err := contract.ValidateCompiledRenderPlanV2(&plan); err != nil {
		return fmt.Errorf("required asset manifest: invalid compiled plan: %w", err)
	}
	_, err := persistPlanRequiredAssetsTx(ctx, tx, jobID, &plan, createdAt)
	return err
}

func persistPlanRequiredAssetsTx(ctx context.Context, tx interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, jobID string, plan *contract.CompiledRenderPlanV2, createdAt string) (string, error) {
	if plan == nil {
		return "", fmt.Errorf("required asset manifest: compiled plan is required")
	}
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		return "", fmt.Errorf("required asset manifest: canonicalize compiled plan: %w", err)
	}
	manifestDigest := sha256.Sum256(canonical)
	manifestSHA := hex.EncodeToString(manifestDigest[:])
	items := make(map[string]*requiredAssetManifestItem, len(plan.Assets)+1)
	add := func(assetID, digest string, size int64, kind, path string) error {
		assetID, digest, kind = strings.TrimSpace(assetID), strings.ToLower(strings.TrimSpace(digest)), strings.ToLower(strings.TrimSpace(kind))
		if assetID == "" || len(digest) != 64 || size <= 0 || kind == "" {
			return fmt.Errorf("required asset manifest: incomplete asset identity at %s", path)
		}
		item := items[assetID]
		if item == nil {
			item = &requiredAssetManifestItem{assetID: assetID, sha256: digest, size: size, kind: kind}
			items[assetID] = item
		} else if item.sha256 != digest || item.size != size || item.kind != kind {
			return fmt.Errorf("required asset manifest: conflicting identity for %s", assetID)
		}
		item.paths = append(item.paths, path)
		return nil
	}
	for i, asset := range plan.Assets {
		if err := add(asset.AssetID, asset.SHA256, asset.SizeBytes, asset.Kind, fmt.Sprintf("compiled_render_plan.assets.%d", i)); err != nil {
			return "", err
		}
	}
	if err := add(plan.FinalAudio.AssetID, plan.FinalAudio.SHA256, plan.FinalAudio.SizeBytes, "final_audio", "compiled_render_plan.final_audio"); err != nil {
		return "", err
	}
	ids := make([]string, 0, len(items))
	for id := range items {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		item := items[id]
		pathsJSON, err := json.Marshal(item.paths)
		if err != nil {
			return "", fmt.Errorf("required asset manifest: encode paths for %s: %w", id, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO job_required_assets
			(job_id,asset_id,sha256,size_bytes,kind,paths_json,manifest_sha256,created_at)
			VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(job_id,asset_id) DO NOTHING`, jobID, item.assetID, item.sha256, item.size, item.kind, string(pathsJSON), manifestSHA, createdAt); err != nil {
			return "", fmt.Errorf("required asset manifest: persist %s: %w", id, err)
		}
	}
	return manifestSHA, nil
}
