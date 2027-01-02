package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"sync"

	"velox-shared/assetref"
	"velox-shared/contract"
	"velox-worker-agent/internal/runtimeassets"
)

// resolveCompiledRenderPlanAssets is an adapter/orchestrator around the
// canonical common asset resolver. It deliberately does not download bytes or
// write cache rows itself: resolveVerifiedAssetReference owns that verified path.
//
// V2 references are already typed, so this adapter uses the common resolver's
// typed single-reference entry point. Local paths are projected into
// runtimeassets.Bindings and never written back into the canonical plan JSON.
func (w *Worker) resolveCompiledRenderPlanAssets(ctx context.Context, jobID string, payload map[string]interface{}) (runtimeassets.Bindings, error) {
	if payload == nil {
		return nil, fmt.Errorf("compiled render plan v2: payload is required")
	}
	plan, err := contract.DecodeCompiledRenderPlanV2Payload(payload)
	if err != nil {
		return nil, fmt.Errorf("compiled render plan v2: decode: %w", err)
	}
	if plan == nil {
		if payload[contract.VideoSourceCertificationPayloadKey] != nil {
			return w.resolveVideoSourceCertificationSource(ctx, payload)
		}
		return nil, fmt.Errorf("compiled render plan v2: plan is required")
	}

	// This structure is an adapter input, not a replacement plan. The
	// resolver understands the existing asset envelope and returns verified
	// worker-local paths for each uri. AssetKey is the canonical cache/transfer
	// identity when supplied; AssetID remains the stable plan/binding identity.
	planAssets := append([]contract.AssetRefV2(nil), plan.Assets...)
	// Folder members are a Master-resolved runtime snapshot, not editorial
	// per-file assignments in the immutable plan. Resolve them through the same
	// verified cache path as every other V2 asset.
	var runtimePool []contract.StockPoolCandidateV2
	if raw, marshalErr := json.Marshal(payload["runtime_assets"]); marshalErr == nil {
		_ = json.Unmarshal(raw, &runtimePool)
	}
	if plan.StockPool != nil {
		selectedPool, err := contract.ResolveCompiledStockPoolMembers(plan, jobID, payload["runtime_stock_pool_snapshot"], runtimePool)
		if err != nil {
			return nil, err
		}
		for _, item := range selectedPool {
			planAssets = append(planAssets, contract.AssetRefV2{
				AssetID: "stockpool:" + item.DriveFileID, AssetKey: item.DriveFileID,
				SourceKind: "drive", DriveFileID: item.DriveFileID,
				Kind: "video", SizeBytes: item.SizeBytes,
			})
		}
	}
	assetCacheKeys := make([]string, 0, len(planAssets))
	sourceURLs := make([]string, 0, len(planAssets))
	assetReferences := make([]string, 0, len(planAssets))
	seenIdentities := make(map[string]string, len(planAssets))
	runtimeDriveIDs := compiledRuntimeDriveFileIDs(payload["runtime_assets"])
	runtimeDriveSources := compiledRuntimeDriveSourceURIs(payload["runtime_assets"])
	runtimeDirectSources, runtimeInvalidDirectSources := compiledRuntimeDirectSourceURIs(payload["runtime_assets"])
	for _, asset := range planAssets {
		identity := compiledAssetIdentity(asset)
		if identity == "" {
			return nil, fmt.Errorf("compiled render plan v2: asset %q has no canonical identity", asset.AssetID)
		}
		if previous, exists := seenIdentities[identity]; exists && previous != asset.AssetID {
			return nil, fmt.Errorf("compiled render plan v2: assets %q and %q share canonical identity %q", previous, asset.AssetID, identity)
		}
		seenIdentities[identity] = asset.AssetID
		uri := compiledAssetReference(asset)
		// sourceURL is the DIRECT transport locator pinned on this asset's
		// resolution context, so it only ever holds a vetted HTTPS source.
		// The internal velox-asset/velox-drive reference is a cache identity,
		// not a fetchable URL, and pinning it broke the bridge fallback.
		sourceURL := ""
		driveID := strings.TrimSpace(asset.DriveFileID)
		if driveID == "" {
			driveID = runtimeDriveIDs[strings.TrimSpace(asset.AssetID)]
		}
		if driveID == "" {
			driveID = runtimeDriveIDs[strings.TrimSpace(asset.AssetKey)]
		}
		if driveID == "" {
			driveID = runtimeDriveIDs[strings.TrimSpace(asset.SHA256)]
		}
		isDriveAsset := asset.SourceKind == "drive" || driveID != "" || strings.HasPrefix(strings.ToLower(strings.TrimSpace(asset.AssetID)), "drive:")
		if isDriveAsset {
			if driveID == "" && strings.HasPrefix(strings.ToLower(asset.AssetID), "drive:") {
				driveID = strings.TrimSpace(asset.AssetID[len("drive:"):])
			}
			if driveID == "" {
				return nil, fmt.Errorf("compiled render plan v2: Drive asset %q has no drive_file_id", asset.AssetID)
			}
			// Keep the plan's canonical asset identity as the cache key. The
			// Drive file ID is only a locator; replacing the identity with it
			// makes the later lease reserve a different row than the Master
			// certified under asset_id.
			uri = "velox-drive://" + identity
			sourceURI := firstNonBlank(
				runtimeDriveSources[strings.TrimSpace(asset.AssetID)],
				runtimeDriveSources[strings.TrimSpace(asset.AssetKey)],
				runtimeDriveSources[strings.TrimSpace(asset.SHA256)],
				runtimeDriveSources[driveID],
			)
			// Drive media is downloaded through the authenticated Master
			// asset bridge. The worker must not request Drive directly without
			// the Master-held credential.
			w.rememberSourceLocator(identity, sourceURI)
			if workerDirectSourceAllowed(sourceURI) {
				sourceURL = sourceURI
			}
		} else {
			// Prepared fragments carry their own Producer-signed HTTPS locator
			// in the runtime manifest. Selecting it here (and later pinning it
			// on this asset's resolution context) means a missed or reordered
			// FutureAssetPlan cannot silently send the fragment to the Master
			// asset bridge, which never had those local bytes.
			sourceURI := firstNonBlank(
				runtimeDirectSources[strings.TrimSpace(asset.AssetID)],
				runtimeDirectSources[strings.TrimSpace(asset.AssetKey)],
				runtimeDirectSources[strings.TrimSpace(asset.SHA256)],
			)
			if sourceURI == "" {
				if invalid := firstNonBlank(
					runtimeInvalidDirectSources[strings.TrimSpace(asset.AssetID)],
					runtimeInvalidDirectSources[strings.TrimSpace(asset.AssetKey)],
					runtimeInvalidDirectSources[strings.TrimSpace(asset.SHA256)],
				); invalid != "" {
					return nil, fmt.Errorf("compiled render plan v2: asset %q declares a non-HTTPS direct source or a host outside the worker allowlist: %q", asset.AssetID, invalid)
				}
			} else {
				w.rememberSourceLocator(identity, sourceURI)
				if workerDirectSourceAllowed(sourceURI) {
					sourceURL = sourceURI
				}
			}
		}
		assetCacheKeys = append(assetCacheKeys, identity)
		sourceURLs = append(sourceURLs, sourceURL)
		assetReferences = append(assetReferences, uri)
	}
	// Resolve typed plan items through the common single-reference path with a
	// fixed worker pool. This avoids generic envelope maps while keeping
	// validation, cache coalescing and integrity verification centralized.
	resolveCtx, cancelResolves := context.WithCancel(ctx)
	defer cancelResolves()
	resolvedAssets := make([]string, len(planAssets))
	sparseBindings := make(runtimeassets.Bindings)
	var sparseMu sync.Mutex
	keepSparse := false
	defer func() {
		if !keepSparse {
			cleanupSparsePlanBindings(sparseBindings)
		}
	}()

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	const maxConcurrentResolves = 8
	workerCount := min(maxConcurrentResolves, len(planAssets))
	jobs := make(chan int)
	for worker := 0; worker < workerCount; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				if resolveCtx.Err() != nil {
					return
				}
				if sparse, hit, sparseErr := w.resolveCertifiedSparseAsset(resolveCtx, plan, planAssets[index], sourceURLs[index]); sparseErr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = sparseErr
						cancelResolves()
					}
					errMu.Unlock()
					return
				} else if hit {
					sparseMu.Lock()
					sparseBindings[planAssets[index].AssetID] = sparse
					sparseMu.Unlock()
					continue
				}
				asset := planAssets[index]
				reference := assetReferences[index]
				metadata := assetMetadata{}
				if asset.SHA256 != "" && asset.SizeBytes > 0 {
					metadata.SHA256 = asset.SHA256
					metadata.SizeBytes = asset.SizeBytes
				}
				resolveAssetCtx := resolveCtx
				if sourceURL := strings.TrimSpace(sourceURLs[index]); sourceURL != "" {
					resolveAssetCtx = withAssetSourceURI(resolveCtx, sourceURL)
				}
				resolvedPath, resolveErr := w.resolveVerifiedAssetReferenceWithMetadata(
					withCacheAccessContext(resolveAssetCtx, "", cacheRole("assets[0].uri")),
					reference, metadata, "assets[0].uri")
				if resolveErr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("asset %d: %w", index, resolveErr)
						cancelResolves()
					}
					errMu.Unlock()
					return
				}
				resolvedAssets[index] = resolvedPath
			}
		}()
	}
	for index := range planAssets {
		select {
		case jobs <- index:
		case <-resolveCtx.Done():
			break
		}
		if resolveCtx.Err() != nil {
			break
		}
	}
	close(jobs)
	wg.Wait()
	if firstErr != nil {
		return nil, fmt.Errorf("compiled render plan v2: resolve assets: %w", firstErr)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bindings := make(runtimeassets.Bindings, len(planAssets))
	for index, asset := range planAssets {
		if binding, ok := sparseBindings[asset.AssetID]; ok {
			bindings[asset.AssetID] = binding
			continue
		}
		path := resolvedAssets[index]
		if strings.TrimSpace(path) == "" || strings.HasPrefix(path, "velox-") {
			return nil, fmt.Errorf("compiled render plan v2: assets[%d] did not resolve to a local path", index)
		}
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 {
			if err == nil {
				err = fmt.Errorf("file is empty or not regular")
			}
			return nil, fmt.Errorf("compiled render plan v2: assets[%d] local path invalid: %w", index, err)
		}
		sha := strings.TrimPrefix(strings.TrimSpace(asset.SHA256), "sha256:")
		size := asset.SizeBytes
		if info.Size() > 0 {
			size = info.Size()
		}
		isDriveAsset := asset.SourceKind == "drive" || strings.HasPrefix(strings.ToLower(strings.TrimSpace(asset.AssetID)), "drive:")
		if isDriveAsset && (sha == "" || asset.SizeBytes <= 0) {
			computedSHA, computedSize, hashErr := hashLocalAsset(path)
			if hashErr != nil {
				return nil, fmt.Errorf("compiled render plan v2: assets[%d] could not verify downloaded Drive bytes: %w", index, hashErr)
			}
			sha, size = computedSHA, computedSize
			if expectedSHA := strings.TrimPrefix(strings.TrimSpace(asset.SHA256), "sha256:"); expectedSHA != "" && !strings.EqualFold(sha, expectedSHA) {
				return nil, fmt.Errorf("compiled render plan v2: assets[%d] downloaded Drive SHA-256 does not match the plan", index)
			}
			if asset.SizeBytes > 0 && size != asset.SizeBytes {
				return nil, fmt.Errorf("compiled render plan v2: assets[%d] downloaded Drive size does not match the plan", index)
			}
		}
		if sha == "" || size <= 0 {
			return nil, fmt.Errorf("compiled render plan v2: assets[%d] did not produce worker-verified SHA-256/size", index)
		}
		bindings[asset.AssetID] = runtimeassets.Binding{
			AssetID:  asset.AssetID,
			CacheKey: assetCacheKeys[index],
			Path:     path,
			SHA256:   sha,
			Size:     size,
			Verified: true,
		}
	}
	keepSparse = true
	return bindings, nil
}

func (w *Worker) resolveVideoSourceCertificationSource(ctx context.Context, payload map[string]interface{}) (runtimeassets.Bindings, error) {
	raw, ok := payload[contract.VideoSourceCertificationPayloadKey]
	if !ok || raw == nil {
		return nil, fmt.Errorf("video.source.certify.v1: %q is required", contract.VideoSourceCertificationPayloadKey)
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("video.source.certify.v1: encode request: %w", err)
	}
	var request contract.VideoSourceCertificationV1
	if err := json.Unmarshal(encoded, &request); err != nil {
		return nil, fmt.Errorf("video.source.certify.v1: decode request: %w", err)
	}
	if err := request.Validate(); err != nil {
		return nil, err
	}
	return w.resolveSingleVideoSource(ctx, payload, request.Source, request.Source.SHA256 == "", "video.source.certify.v1")
}

func (w *Worker) resolveSingleVideoSource(ctx context.Context, payload map[string]interface{}, asset contract.AssetRefV2, discovery bool, operation string) (runtimeassets.Bindings, error) {
	identity := compiledAssetIdentity(asset)
	if identity == "" {
		return nil, fmt.Errorf("%s: source cache identity is required", operation)
	}
	uri := compiledAssetReference(asset)
	if asset.SourceKind == "drive" || strings.TrimSpace(asset.DriveFileID) != "" {
		driveID := strings.TrimSpace(asset.DriveFileID)
		if driveID == "" {
			driveID = compiledRuntimeDriveFileIDs(payload["runtime_assets"])[asset.AssetID]
		}
		if driveID == "" {
			driveID = compiledRuntimeDriveFileIDs(payload["runtime_assets"])[asset.AssetKey]
		}
		if driveID == "" {
			driveID = compiledRuntimeDriveFileIDs(payload["runtime_assets"])[asset.SHA256]
		}
		if driveID == "" {
			return nil, fmt.Errorf("%s: Drive source %q has no drive_file_id", operation, asset.AssetID)
		}
		sourceURI := compiledRuntimeDriveSourceURIs(payload["runtime_assets"])[driveID]
		w.rememberSourceLocator(identity, sourceURI)
		uri = "velox-drive://" + identity
	} else {
		// Source-certification tasks carry the producer-signed ObjectStore
		// locator in runtime_assets. Consume that task-scoped locator directly;
		// otherwise a content-addressed asset falls back to velox-asset:// and
		// the Master bridge is asked for bytes it never stored.
		directSources, invalidSources := compiledRuntimeDirectSourceURIs(payload["runtime_assets"])
		sourceURI := firstNonBlank(directSources[asset.AssetID], directSources[asset.AssetKey], directSources[asset.SHA256])
		if sourceURI == "" {
			invalid := firstNonBlank(invalidSources[asset.AssetID], invalidSources[asset.AssetKey], invalidSources[asset.SHA256])
			if invalid != "" {
				return nil, fmt.Errorf("%s: source %q declares an unusable direct locator %q", operation, asset.AssetID, invalid)
			}
		} else {
			ctx = withAssetSourceURI(ctx, sourceURI)
		}
	}
	resolvedPayload, err := w.resolveCommonAssetPayloadMutable(ctx, map[string]interface{}{
		"assets": []interface{}{map[string]interface{}{
			"asset_id": identity, "uri": uri, "kind": asset.Kind,
			"sha256": asset.SHA256, "size_bytes": asset.SizeBytes,
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("%s: resolve source: %w", operation, err)
	}
	items, ok := resolvedPayload["assets"].([]interface{})
	if !ok || len(items) != 1 {
		return nil, fmt.Errorf("%s: source resolver returned an invalid result", operation)
	}
	resolved, ok := items[0].(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("%s: source resolver returned %T, want object", operation, items[0])
	}
	path, _ := resolved["uri"].(string)
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 {
		if err == nil {
			err = fmt.Errorf("resolved source is empty or not a regular file")
		}
		return nil, fmt.Errorf("%s: local source invalid: %w", operation, err)
	}
	sha, _ := resolved["sha256"].(string)
	sha = strings.TrimPrefix(strings.TrimSpace(sha), "sha256:")
	if sha == "" {
		sha = strings.TrimSpace(asset.SHA256)
	}
	if discovery {
		// A Drive asset may already be present in the worker cache under its
		// Drive file ID, while that cache binding has no content digest. The
		// bytes are already local and verified by the common resolver; hash
		// that same file to complete identity discovery without re-downloading
		// or changing the Drive source.
		if !isLowerHexSHA256(sha) {
			sha, err = discoverLocalAssetSHA256(path, asset.SizeBytes)
			if err != nil {
				return nil, fmt.Errorf("%s: source identity discovery failed: %w", operation, err)
			}
		}
		if !isLowerHexSHA256(sha) || info.Size() != asset.SizeBytes {
			return nil, fmt.Errorf("%s: source identity discovery failed (sha=%s size=%d)", operation, sha, info.Size())
		}
	} else if sha != asset.SHA256 || info.Size() != asset.SizeBytes {
		return nil, fmt.Errorf("%s: resolved source identity changed (sha=%s size=%d)", operation, sha, info.Size())
	}
	chunks, _ := readVideoSourceChunks(path, sha, info.Size())
	return runtimeassets.Bindings{asset.AssetID: {
		AssetID: asset.AssetID, CacheKey: identity, Path: path,
		SHA256: sha, Size: info.Size(), Verified: true, SourceChunks: chunks,
	}}, nil
}

func isLowerHexSHA256(value string) bool {
	if len(value) != 64 || strings.ToLower(value) != value {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 32
}

func firstNonBlank(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func discoverLocalAssetSHA256(path string, expectedSize int64) (string, error) {
	sha, size, err := hashLocalAsset(path)
	if err != nil {
		return "", err
	}
	if size != expectedSize {
		return "", fmt.Errorf("source size changed while discovering identity: got %d want %d", size, expectedSize)
	}
	return sha, nil
}

func hashLocalAsset(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	size, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	if size <= 0 {
		return "", 0, fmt.Errorf("downloaded file is empty")
	}
	return hex.EncodeToString(h.Sum(nil)), size, nil
}

// compiledRuntimeDriveFileIDs joins the Producer's runtime transport manifest
// to immutable V2 plan identities. The plan SHA remains untouched; the
// runtime manifest supplies only the Drive file locator used to fetch it.
func compiledRuntimeDriveFileIDs(raw interface{}) map[string]string {
	encoded, err := json.Marshal(raw)
	if err != nil || len(encoded) == 0 || string(encoded) == "null" {
		return nil
	}
	var assets []struct {
		AssetID     string `json:"asset_id"`
		AssetKey    string `json:"asset_key"`
		DriveFileID string `json:"drive_file_id"`
		SHA256      string `json:"sha256"`
		SourceSHA   string `json:"source_sha256"`
		AssetSHA    string `json:"asset_sha256"`
		URL         string `json:"url"`
		SourceURI   string `json:"source_uri"`
	}
	if err := json.Unmarshal(encoded, &assets); err != nil {
		return nil
	}
	byIdentity := make(map[string]string, len(assets)*2)
	for _, asset := range assets {
		fileID := strings.TrimSpace(asset.DriveFileID)
		if fileID == "" {
			for _, locator := range []string{asset.URL, asset.SourceURI} {
				u, parseErr := url.Parse(strings.TrimSpace(locator))
				if parseErr != nil || !strings.EqualFold(u.Scheme, "velox-drive") {
					continue
				}
				fileID = strings.TrimSpace(u.Host)
				if fileID == "" {
					fileID = strings.TrimPrefix(strings.TrimSpace(u.Path), "/")
				}
				if fileID != "" {
					break
				}
			}
		}
		if fileID == "" {
			continue
		}
		for _, identity := range []string{asset.AssetID, asset.AssetKey, asset.SHA256, asset.SourceSHA, asset.AssetSHA} {
			if identity = strings.TrimSpace(identity); identity != "" {
				byIdentity[identity] = fileID
			}
		}
	}
	return byIdentity
}

// compiledRuntimeDriveSourceURIs joins the runtime transport manifest to the
// canonical plan identities without changing those identities. The
// downloader applies its HTTPS host allowlist and redirect checks when the
// locator is consumed.
func compiledRuntimeDriveSourceURIs(raw interface{}) map[string]string {
	encoded, err := json.Marshal(raw)
	if err != nil || len(encoded) == 0 || string(encoded) == "null" {
		return nil
	}
	var assets []struct {
		AssetID     string `json:"asset_id"`
		AssetKey    string `json:"asset_key"`
		DriveFileID string `json:"drive_file_id"`
		SHA256      string `json:"sha256"`
		SourceSHA   string `json:"source_sha256"`
		AssetSHA    string `json:"asset_sha256"`
		SourceURI   string `json:"source_uri"`
	}
	if err := json.Unmarshal(encoded, &assets); err != nil {
		return nil
	}
	byIdentity := make(map[string]string, len(assets)*3)
	for _, asset := range assets {
		sourceURI := strings.TrimSpace(asset.SourceURI)
		if sourceURI == "" || isDeferredDriveSourceURI(sourceURI) {
			continue
		}
		for _, identity := range []string{asset.AssetID, asset.AssetKey, asset.DriveFileID, asset.SHA256, asset.SourceSHA, asset.AssetSHA} {
			if identity = strings.TrimSpace(identity); identity != "" {
				byIdentity[identity] = sourceURI
			}
		}
	}
	return byIdentity
}

// compiledRuntimeDirectSourceURIs joins the runtime transport manifest to the
// plan identities for every non-Drive asset. The Producer already requires an
// HTTPS source_uri on each runtime asset; the worker must consume that field
// per task instead of relying on a worker-wide locator map populated by an
// out-of-band prefetch message. A locator that is present but not HTTPS is
// reported separately so the plan resolver can fail closed instead of asking
// the Master bridge for bytes it never had.
func compiledRuntimeDirectSourceURIs(raw interface{}) (map[string]string, map[string]string) {
	encoded, err := json.Marshal(raw)
	if err != nil || len(encoded) == 0 || string(encoded) == "null" {
		return nil, nil
	}
	var assets []struct {
		AssetID     string `json:"asset_id"`
		AssetKey    string `json:"asset_key"`
		DriveFileID string `json:"drive_file_id"`
		SHA256      string `json:"sha256"`
		SourceSHA   string `json:"source_sha256"`
		AssetSHA    string `json:"asset_sha256"`
		SourceURI   string `json:"source_uri"`
		URL         string `json:"url"`
	}
	if err := json.Unmarshal(encoded, &assets); err != nil {
		return nil, nil
	}
	valid := make(map[string]string, len(assets)*2)
	invalid := make(map[string]string, len(assets))
	for _, asset := range assets {
		sourceURI := strings.TrimSpace(asset.SourceURI)
		if sourceURI == "" {
			sourceURI = strings.TrimSpace(asset.URL)
		}
		if sourceURI == "" || isDeferredDriveSourceURI(sourceURI) {
			// Drive locators stay on the authenticated bridge path and are
			// handled by compiledRuntimeDriveSourceURIs.
			continue
		}
		identities := []string{strings.TrimSpace(asset.AssetID), strings.TrimSpace(asset.AssetKey), strings.TrimSpace(asset.SHA256), strings.TrimSpace(asset.SourceSHA), strings.TrimSpace(asset.AssetSHA)}
		// The transfer policy is the sole authority for what the worker may
		// fetch (HTTPS, port 443, exact host allowlist). A declared locator
		// outside it is a contract violation, not a reason to fall back to the
		// Master bridge.
		if !workerDirectSourceAllowed(sourceURI) {
			for _, identity := range identities {
				if identity != "" {
					invalid[identity] = sourceURI
				}
			}
			continue
		}
		for _, identity := range identities {
			if identity != "" {
				valid[identity] = sourceURI
			}
		}
	}
	return valid, invalid
}

// compiledAssetIdentity is the one V2-to-cache identity rule. AssetKey is
// optional for backwards-compatible plans; when omitted, AssetID is the
// canonical cache key as well as the runtime binding key.
func compiledAssetIdentity(asset contract.AssetRefV2) string {
	identity := strings.TrimSpace(asset.AssetKey)
	if identity == "" {
		identity = strings.TrimSpace(asset.AssetID)
	}
	if wireID, ok := assetref.WireAssetID(identity); ok {
		return wireID
	}
	return identity
}

func compiledAssetReference(asset contract.AssetRefV2) string {
	raw := strings.TrimSpace(asset.AssetKey)
	if raw == "" {
		raw = strings.TrimSpace(asset.AssetID)
	}
	if _, ok := assetref.WireAssetID(raw); ok {
		return raw
	}
	return assetref.SchemeVeloxAsset + "://" + compiledAssetIdentity(asset)
}
