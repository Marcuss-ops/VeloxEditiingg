package grpcserver

import (
	"context"
	"encoding/json"
	"sort"
	"strings"

	"velox-shared/assetref"
	"velox-shared/contract"
	"velox-shared/futureasset"
	"velox-shared/paths"
)

// futureAssetManifestsWithCatalog upgrades source-only Drive references with
// identities learned from an earlier verified prefetch. The payload remains
// authoritative when it already contains SHA-256 metadata.
func (h *Handler) futureAssetManifestsWithCatalog(ctx context.Context, payload []byte) []futureasset.AssetManifest {
	assets := futureAssetManifests(payload)
	if h == nil || h.dbStore == nil {
		return assets
	}
	for i := range assets {
		if assets[i].SHA256 != "" || assets[i].AssetID == "" {
			continue
		}
		identity, found, err := h.dbStore.LookupAssetIdentity(ctx, assets[i].AssetID)
		if err != nil || !found {
			continue
		}
		assets[i].SHA256 = identity.SHA256
		assets[i].SizeBytes = identity.SizeBytes
	}
	return assets
}

// futureAssetManifests extracts all referenced asset manifests from a task
// payload, walking nested JSON to collect {asset_key, sha256, size_bytes}
// triples. The returned list is sorted deterministically by AssetKey for
// stable placement decisions and cache comparisons.
func futureAssetManifests(payload []byte) []futureasset.AssetManifest {
	var root interface{}
	if len(payload) == 0 || json.Unmarshal(payload, &root) != nil {
		return nil
	}
	if object, ok := root.(map[string]interface{}); ok {
		if rawRequest, ok := object[contract.VideoPrepareWindowPayloadKey]; ok {
			encoded, err := json.Marshal(rawRequest)
			var request contract.VideoPrepareWindowV1
			if err == nil && json.Unmarshal(encoded, &request) == nil && request.Validate() == nil {
				source := request.Source
				key := source.AssetKey
				if key == "" {
					key = source.AssetID
				}
				if key == "" {
					return nil
				}
				uri := ""
				for _, raw := range asInterfaceSlice(object["runtime_assets"]) {
					binding, _ := raw.(map[string]interface{})
					id, _ := binding["asset_id"].(string)
					if id == "" {
						id, _ = binding["drive_file_id"].(string)
					}
					if id != source.AssetID && (source.DriveFileID == "" || id != source.DriveFileID) {
						continue
					}
					uri, _ = binding["source_uri"].(string)
					if strings.TrimSpace(uri) == "" {
						uri, _ = binding["url"].(string)
					}
					break
				}
				driveDeferred := strings.TrimSpace(source.DriveFileID) != "" || isDeferredDriveSourceURI(uri)
				if isDeferredDriveSourceURI(uri) {
					// Drive credentials remain on the Master. An empty locator tells
					// the worker to fetch this asset through its authenticated Master
					// bridge instead of downloading a Drive URL anonymously.
					uri = ""
				}
				if strings.TrimSpace(uri) != "" {
					uri = paths.NormalizeDriveURL(uri)
				}
				if source.SHA256 != "" && source.SizeBytes > 0 || driveDeferred && source.AssetID != "" && source.SizeBytes > 0 {
					return []futureasset.AssetManifest{{AssetKey: key, AssetID: source.AssetID, SHA256: source.SHA256, SizeBytes: source.SizeBytes, Role: "video_prepare_source", SourceURI: uri}}
				}
				return nil
			}
		}
	}
	seen := make(map[string]futureasset.AssetManifest)
	sourceURIs, planAssetKeys := futureAssetRuntimeBindings(root)
	var walk func(interface{})
	walk = func(value interface{}) {
		switch node := value.(type) {
		case []interface{}:
			for _, child := range node {
				walk(child)
			}
		case map[string]interface{}:
			// Drive stock-pool members are an executor input set, not preparation
			// dependencies. Prefetching the entire folder before the job can be
			// claimed turns a pool into a long blocking gate. The slice executor
			// resolves and verifies the selected pool files after it owns the task;
			// fixed overlays, clips and final audio still use normal preparation.
			if poolMember, _ := node["stock_pool_member"].(bool); poolMember {
				return
			}
			if rawPlan, ok := node[contract.PayloadKeyCompiledRenderPlanJSON].(string); ok {
				appendCompiledPlanAssetManifests(rawPlan, seen, sourceURIs)
			}
			// The canonical worker payload persists typed scenes in
			// scenes_json.  Keep manifest discovery recursive across that
			// boundary: otherwise stock assets survive in the task payload but
			// disappear from the future plan and are downloaded at runtime.
			if rawScenes, ok := node["scenes_json"].(string); ok && strings.TrimSpace(rawScenes) != "" {
				var scenes interface{}
				if err := json.Unmarshal([]byte(rawScenes), &scenes); err == nil {
					walk(scenes)
				}
			}
			key, _ := node["asset_key"].(string)
			assetID, _ := node["asset_id"].(string)
			if assetID == "" {
				assetID, _ = node["drive_file_id"].(string)
			}
			rawURL, _ := node["url"].(string)
			if strings.TrimSpace(rawURL) == "" {
				rawURL, _ = node["drive_link"].(string)
			}
			if assetID == "" {
				if driveID, err := assetref.ParseDriveFileID(rawURL); err == nil {
					assetID = driveID.String()
				}
			}
			sha, _ := node["sha256"].(string)
			if sha == "" {
				sha, _ = node["asset_sha256"].(string)
			}
			var size int64
			switch n := node["size_bytes"].(type) {
			case float64:
				size = int64(n)
			case int64:
				size = n
			}
			if key == "" {
				key = planAssetKeys[assetID]
			}
			if key == "" {
				key = assetID
			}
			sourceURI, _ := node["source_uri"].(string)
			if sourceURI == "" && (strings.HasPrefix(strings.ToLower(strings.TrimSpace(rawURL)), "https://") || strings.HasPrefix(strings.ToLower(strings.TrimSpace(rawURL)), "http://")) {
				sourceURI = strings.TrimSpace(rawURL)
			}
			if sourceURI == "" {
				if strings.HasPrefix(strings.ToLower(strings.TrimSpace(rawURL)), "velox-drive://") {
					sourceURI = strings.TrimSpace(rawURL)
				} else if driveID, err := assetref.ParseDriveFileID(rawURL); err == nil {
					sourceURI = "velox-drive://" + driveID.String()
				}
			}
			driveFileID, _ := node["drive_file_id"].(string)
			driveDeferred := strings.TrimSpace(driveFileID) != "" || isDeferredDriveSourceURI(sourceURI) || isDeferredDriveSourceURI(rawURL)
			if isDeferredDriveSourceURI(sourceURI) {
				// Do not put an unauthenticated Drive URL on the worker control
				// plane. A blank SourceURI selects the authenticated Master bridge.
				sourceURI = ""
			}
			if sourceURI != "" {
				sourceURI = paths.NormalizeDriveURL(sourceURI)
			}
			if key != "" && assetID == "" {
				assetID = key
			}
			// A deferred Drive manifest is intentionally not content-addressed
			// yet: the worker resolves it through the authenticated Master asset
			// bridge and computes the immutable SHA-256 before PREPARED.
			complete := sha != "" && size > 0
			deferred := (sourceURI != "" || driveDeferred) && assetID != "" && size > 0
			if key != "" && (complete || deferred) {
				role, _ := node["role"].(string)
				seen[key] = futureasset.AssetManifest{AssetKey: key, AssetID: assetID, SHA256: sha, SizeBytes: size, Role: role, SourceURI: sourceURI}
			}
			for _, child := range node {
				walk(child)
			}
		}
	}
	walk(root)
	out := make([]futureasset.AssetManifest, 0, len(seen))
	for _, asset := range seen {
		out = append(out, asset)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].AssetKey < out[j].AssetKey
	})
	return out
}

func isDeferredDriveSourceURI(raw string) bool {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return false
	}
	ref, err := assetref.Parse(raw)
	if err == nil && ref.IsDeferredDrive() {
		return true
	}
	_, err = assetref.ParseDriveFileID(raw)
	return err == nil
}

func asInterfaceSlice(value interface{}) []interface{} {
	items, _ := value.([]interface{})
	return items
}

// futureAssetRuntimeBindings joins trusted non-Drive byte locators to the
// producer-compiled plan by asset_id. Drive assets are omitted so the worker
// resolves them through the authenticated Master asset bridge.
func futureAssetRuntimeBindings(root interface{}) (map[string]string, map[string]string) {
	sourceURIs := make(map[string]string)
	planAssetKeys := make(map[string]string)
	var walk func(interface{})
	walk = func(value interface{}) {
		switch node := value.(type) {
		case []interface{}:
			for _, child := range node {
				walk(child)
			}
		case map[string]interface{}:
			if rawPlan, ok := node[contract.PayloadKeyCompiledRenderPlanJSON].(string); ok {
				if plan, err := contract.DecodeCompiledRenderPlanV2([]byte(rawPlan)); err == nil && plan != nil {
					for _, asset := range plan.Assets {
						key := asset.AssetKey
						if key == "" {
							key = asset.AssetID
						}
						if asset.AssetID != "" && key != "" {
							planAssetKeys[asset.AssetID] = key
						}
					}
				}
			}
			if runtimeAssets, ok := node["runtime_assets"].([]interface{}); ok {
				for _, raw := range runtimeAssets {
					asset, ok := raw.(map[string]interface{})
					if !ok {
						continue
					}
					id, _ := asset["asset_id"].(string)
					uri, _ := asset["source_uri"].(string)
					if strings.TrimSpace(uri) == "" {
						uri, _ = asset["url"].(string)
						lowerURI := strings.ToLower(strings.TrimSpace(uri))
						if !strings.HasPrefix(lowerURI, "https://") && !strings.HasPrefix(lowerURI, "http://") {
							uri = ""
						}
					}
					if isDeferredDriveSourceURI(uri) {
						continue
					}
					if strings.TrimSpace(id) != "" && strings.TrimSpace(uri) != "" {
						sourceURIs[strings.TrimSpace(id)] = strings.TrimSpace(uri)
					}
				}
			}
			for _, child := range node {
				walk(child)
			}
		}
	}
	walk(root)
	return sourceURIs, planAssetKeys
}

func appendCompiledPlanAssetManifests(raw string, seen map[string]futureasset.AssetManifest, sourceURIs map[string]string) {
	plan, err := contract.DecodeCompiledRenderPlanV2([]byte(raw))
	if err != nil || plan == nil {
		return
	}
	for _, asset := range plan.Assets {
		key := asset.AssetKey
		if key == "" {
			key = asset.AssetID
		}
		if key == "" || asset.SHA256 == "" || asset.SizeBytes <= 0 {
			continue
		}
		seen[key] = futureasset.AssetManifest{
			AssetKey: key, AssetID: asset.AssetID, SHA256: asset.SHA256,
			SizeBytes: asset.SizeBytes, MIMEType: asset.MIME, Role: asset.Kind,
			SourceURI: sourceURIs[asset.AssetID],
		}
	}
}
