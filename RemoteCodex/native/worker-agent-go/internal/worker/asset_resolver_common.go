package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"

	"velox-shared/assetref"
)

// assetMetadata carries optional integrity hints. Folder-backed Drive assets
// are allowed to arrive with only their canonical asset ID; the worker still
// validates that the response is non-empty/media-like and computes the SHA
// while writing it to the persistent cache.
type assetMetadata struct {
	ID        string
	URI       string
	Kind      assetref.RefKind
	SHA256    string
	SizeBytes int64
}

type assetMetadataIndex map[string]assetMetadata

// resolveCommonAssetPayload is the one worker-side resolver for media assets.
// It covers video, voiceover, music, effects, subtitles/captions, images and
// nested render-manifest asset envelopes. The index is built before walking
// the payload so a manifest asset declaration can provide integrity metadata
// for a reference used elsewhere in the timeline.
func (w *Worker) resolveCommonAssetPayload(ctx context.Context, payload map[string]interface{}) (map[string]interface{}, error) {
	if payload == nil {
		return nil, nil
	}
	copyPayload, err := deepCopyAssetValue(payload)
	if err != nil {
		return nil, fmt.Errorf("common asset resolver: deep copy payload: %w", err)
	}
	object, ok := copyPayload.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("common asset resolver: payload is not an object")
	}
	return w.resolveCommonAssetPayloadMutable(ctx, object)
}

// resolveCommonAssetPayloadMutable resolves a payload in place. Callers must
// provide an owned, mutable object. Keeping this core separate lets an
// orchestrator perform one defensive copy at its boundary while adapters
// that already built an isolated payload avoid a second marshal/unmarshal
// round-trip.
func (w *Worker) resolveCommonAssetPayloadMutable(ctx context.Context, payload map[string]interface{}) (map[string]interface{}, error) {
	if payload == nil {
		return nil, nil
	}
	index := make(assetMetadataIndex)
	if err := collectAssetMetadata(payload, index); err != nil {
		return nil, err
	}
	resolved, err := w.resolveCommonAssetValue(ctx, payload, index, &assetPath{}, false)
	if err != nil {
		return nil, err
	}
	result, ok := resolved.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("common asset resolver: payload is not an object")
	}
	return result, nil
}

type assetPathPart struct {
	field   string
	index   int
	isIndex bool
}

type assetPath struct {
	parts []assetPathPart
}

func (p *assetPath) empty() bool {
	return p == nil || len(p.parts) == 0
}

func (p *assetPath) currentField() string {
	if p == nil {
		return ""
	}
	for i := len(p.parts) - 1; i >= 0; i-- {
		if !p.parts[i].isIndex {
			return p.parts[i].field
		}
	}
	return ""
}

func (p *assetPath) String() string {
	if p == nil || len(p.parts) == 0 {
		return ""
	}
	var builder strings.Builder
	for i, part := range p.parts {
		if part.isIndex {
			builder.WriteByte('[')
			builder.WriteString(strconv.Itoa(part.index))
			builder.WriteByte(']')
			continue
		}
		if i > 0 && !part.isIndex {
			builder.WriteByte('.')
		}
		builder.WriteString(part.field)
	}
	return builder.String()
}

func (p *assetPath) child(part assetPathPart) *assetPath {
	parts := append([]assetPathPart(nil), p.parts...)
	return &assetPath{parts: append(parts, part)}
}

// resolveAssetChildren fans out independent payload branches while keeping
// mutation on the owning goroutine. The downloader remains the byte-level
// concurrency gate; this layer only makes all references visible to it at
// once. Asset bytes are streamed to the worker cache, so fan-out does not
// retain one payload-sized buffer per asset in RAM.
func resolveAssetChildren(ctx context.Context, count int, resolve func(context.Context, int) (interface{}, error)) ([]interface{}, error) {
	if count == 0 {
		return nil, nil
	}
	childCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	values := make([]interface{}, count)
	var wg sync.WaitGroup
	var mu sync.Mutex
	errs := make([]error, 0, 1)
	for i := 0; i < count; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			value, err := resolve(childCtx, i)
			if err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
				cancel()
				return
			}
			values[i] = value
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	for _, err := range errs {
		if !errors.Is(err, context.Canceled) {
			return nil, err
		}
	}
	if len(errs) > 0 {
		return nil, errs[0]
	}
	return values, nil
}

// rememberRuntimeAssetLocator connects FINALIZE HTTPS locators to velox-asset identities.
func (w *Worker) rememberRuntimeAssetLocator(asset map[string]interface{}) {
	if w == nil || asset == nil {
		return
	}
	assetID, _ := asset["asset_id"].(string)
	sourceURI, _ := asset["source_uri"].(string)
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(sourceURI)), "https://") {
		w.rememberSourceLocator(assetID, sourceURI)
	}
}

func (w *Worker) resolveCommonAssetValue(ctx context.Context, value interface{}, index assetMetadataIndex, path *assetPath, mediaContext bool) (interface{}, error) {
	switch typed := value.(type) {
	case string:
		ref := strings.TrimSpace(typed)
		if ref == "" || !mediaContext {
			return value, nil
		}
		field := path.String()
		return w.resolveVerifiedAssetReference(withCacheAccessContext(ctx, "", cacheRole(field)), ref, index, field)
	case map[string]interface{}:
		// A stock-pool binding is a candidate locator, not a per-job asset
		// dependency. The compiled V2 plan selects the concrete pool members
		// after dispatch and resolves only those through the verified path.
		// Resolving every candidate here would download the whole folder before
		// the typed plan resolver gets a chance to select its inputs.
		if poolMember, _ := typed["stock_pool_member"].(bool); poolMember {
			return typed, nil
		}
		assetContext := mediaContext || isAssetEnvelope(typed)
		if assetContext {
			w.rememberRuntimeAssetLocator(typed)
		}
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		resolved, err := resolveAssetChildren(ctx, len(keys), func(childCtx context.Context, i int) (interface{}, error) {
			key := keys[i]
			item := typed[key]
			// `source` is also used as a top-level job provenance field
			// (for example, "script_generate_with_images"). It is a media
			// reference only inside a media envelope/context; treating the
			// provenance value as a file makes every canonical job fail before
			// rendering with "raw URL or local path rejected".
			if path.empty() && strings.EqualFold(key, "source") {
				return item, nil
			}
			childPath := path.child(assetPathPart{field: key})
			if strings.EqualFold(key, "scenes_json") {
				encoded, ok := item.(string)
				if ok && strings.TrimSpace(encoded) != "" {
					var decoded interface{}
					if err := json.Unmarshal([]byte(encoded), &decoded); err != nil {
						return nil, fmt.Errorf("common asset resolver: %s: invalid JSON: %w", childPath.String(), err)
					}
					resolved, err := w.resolveCommonAssetValue(childCtx, decoded, index, childPath, false)
					if err != nil {
						return nil, err
					}
					encodedResolved, err := json.Marshal(resolved)
					if err != nil {
						return nil, fmt.Errorf("common asset resolver: %s: encode JSON: %w", childPath.String(), err)
					}
					return string(encodedResolved), nil
				}
			}
			childMedia := (assetContext && isMediaValueField(key)) || isMediaContainerField(key) || isMediaReferenceField(key)
			return w.resolveCommonAssetValue(childCtx, item, index, childPath, childMedia)
		})
		if err != nil {
			return nil, err
		}
		for i, key := range keys {
			typed[key] = resolved[i]
		}
		return typed, nil
	case []interface{}:
		// A semantic scene list may contain plain text strings; only lists
		// whose field itself denotes media references are URI lists. Maps
		// inside scenes/tracks are still traversed and their media fields
		// are classified individually.
		listMedia := isMediaReferenceField(path.currentField())
		resolved, err := resolveAssetChildren(ctx, len(typed), func(childCtx context.Context, i int) (interface{}, error) {
			return w.resolveCommonAssetValue(childCtx, typed[i], index, path.child(assetPathPart{index: i, isIndex: true}), listMedia)
		})
		if err != nil {
			return nil, err
		}
		for i := range typed {
			typed[i] = resolved[i]
		}
		return typed, nil
	case []string:
		listMedia := isMediaReferenceField(path.currentField())
		resolved, err := resolveAssetChildren(ctx, len(typed), func(childCtx context.Context, i int) (interface{}, error) {
			return w.resolveCommonAssetValue(childCtx, typed[i], index, path.child(assetPathPart{index: i, isIndex: true}), listMedia)
		})
		if err != nil {
			return nil, err
		}
		for i := range typed {
			typed[i] = resolved[i].(string)
		}
		return typed, nil
	case []map[string]interface{}:
		resolved, err := resolveAssetChildren(ctx, len(typed), func(childCtx context.Context, i int) (interface{}, error) {
			return w.resolveCommonAssetValue(childCtx, typed[i], index, path.child(assetPathPart{index: i, isIndex: true}), mediaContext)
		})
		if err != nil {
			return nil, err
		}
		for i := range typed {
			mapValue, ok := resolved[i].(map[string]interface{})
			if !ok {
				return nil, fmt.Errorf("common asset resolver: %s[%d] is not an object", path.String(), i)
			}
			typed[i] = mapValue
		}
		return typed, nil
	default:
		return value, nil
	}
}

func (w *Worker) resolveVerifiedAssetReference(ctx context.Context, reference string, index assetMetadataIndex, field string) (string, error) {
	assetID, refKind, bridged := parseVeloxAssetReference(reference)
	if !bridged {
		return "", fmt.Errorf("common asset resolver: %s: raw URL or local path rejected; use velox-asset:// (local) or velox-drive:// (deferred Drive)", field)
	}
	if !validAssetReferenceID(assetID) {
		return "", fmt.Errorf("common asset resolver: %s: invalid velox asset reference", field)
	}
	metadata, _ := lookupAssetMetadata(index, reference, assetID)
	if metadata.ID == "" {
		metadata.ID = assetID
	}
	if metadata.Kind == "" {
		metadata.Kind = refKind
	}
	return w.resolveVerifiedAssetReferenceParsed(ctx, reference, assetID, refKind, metadata, field)
}

// resolveVerifiedAssetReferenceWithMetadata keeps typed callers on the same
// canonical scheme, integrity, cache and download path without manufacturing
// a generic JSON envelope and metadata index for a single already-typed asset.
func (w *Worker) resolveVerifiedAssetReferenceWithMetadata(ctx context.Context, reference string, metadata assetMetadata, field string) (string, error) {
	assetID, refKind, bridged := parseVeloxAssetReference(reference)
	if !bridged {
		return "", fmt.Errorf("common asset resolver: %s: raw URL or local path rejected; use velox-asset:// (local) or velox-drive:// (deferred Drive)", field)
	}
	if !validAssetReferenceID(assetID) {
		return "", fmt.Errorf("common asset resolver: %s: invalid velox asset reference", field)
	}
	return w.resolveVerifiedAssetReferenceParsed(ctx, reference, assetID, refKind, metadata, field)
}

func (w *Worker) resolveVerifiedAssetReferenceParsed(ctx context.Context, reference, assetID string,
	refKind assetref.RefKind, metadata assetMetadata, field string) (string, error) {
	if metadata.ID == "" {
		metadata.ID = assetID
	}
	// The self-sufficient wire scheme is the kind authority. Index
	// metadata (from manifest declarations) may carry a kind for the
	// same reference; it is consistent by construction today but kept
	// as the override so a future declaration surface cannot silently
	// downgrade a deferred Drive reference to local.
	kind := refKind
	if metadata.Kind != "" {
		kind = metadata.Kind
	}
	if kind != assetref.RefKindLocal && kind != assetref.RefKindDeferredDrive && kind != assetref.RefKindRemote {
		return "", fmt.Errorf("common asset resolver: %s: unknown asset reference kind %q", field, kind)
	}
	if kind == assetref.RefKindRemote {
		return "", fmt.Errorf("common asset resolver: %s: remote asset must be resolved before worker dispatch", field)
	}
	if kind == assetref.RefKindDeferredDrive {
		// Deferred Drive assets intentionally arrive without a local asset
		// row or eager integrity metadata. The master bridge materializes
		// and verifies the bytes in downloadVeloxAssetWithMetadata.
		metadata.SHA256 = strings.TrimSpace(metadata.SHA256)
	}
	if metadata.SHA256 != "" {
		canonical, err := assetref.ParseContentHash(metadata.SHA256)
		if err != nil {
			return "", fmt.Errorf("common asset resolver: %s: invalid SHA-256 for %s", field, reference)
		}
		metadata.SHA256 = canonical.String()
	}
	if metadata.SizeBytes < 0 {
		return "", fmt.Errorf("common asset resolver: %s: invalid size_bytes for %s", field, reference)
	}
	resolved, err := w.downloadVeloxAssetWithMetadata(ctx, assetID, metadata.SHA256, metadata.SizeBytes)
	if err != nil {
		return "", fmt.Errorf("common asset resolver: %s: %w", field, err)
	}
	return resolved, nil
}

func collectAssetMetadata(value interface{}, index assetMetadataIndex) error {
	switch typed := value.(type) {
	case map[string]interface{}:
		sha := expectedAssetSHA256(typed)
		size := expectedAssetSize(typed)
		for key, raw := range typed {
			if strings.EqualFold(key, "scenes_json") {
				if encoded, ok := raw.(string); ok && strings.TrimSpace(encoded) != "" {
					var decoded interface{}
					if err := json.Unmarshal([]byte(encoded), &decoded); err != nil {
						return fmt.Errorf("common asset resolver: scenes_json metadata: %w", err)
					}
					if err := collectAssetMetadata(decoded, index); err != nil {
						return err
					}
				}
				continue
			}
			ref, ok := raw.(string)
			if !ok || !isAssetReferenceField(key) {
				continue
			}
			if _, _, bridged := parseVeloxAssetReference(ref); !bridged {
				continue
			}
			if sha == "" || size <= 0 {
				// No-integrity references (deferred Drive, folder-backed
				// assets) resolve through the wire scheme alone at resolve
				// time — there is no annotation and nothing to index.
				continue
			}
			registerAssetMetadata(index, ref, typed, sha, size)
		}
		id := firstString(typed, "asset_id", "id")
		uri := firstString(typed, "uri", "url", "source_url")
		if id != "" && uri != "" && sha != "" && size > 0 {
			registerAssetMetadata(index, uri, typed, sha, size)
			registerAssetMetadata(index, "velox-asset://"+id, typed, sha, size)
		}
		for _, item := range typed {
			if err := collectAssetMetadata(item, index); err != nil {
				return err
			}
		}
	case []interface{}:
		for _, item := range typed {
			if err := collectAssetMetadata(item, index); err != nil {
				return err
			}
		}
	case []map[string]interface{}:
		for _, item := range typed {
			if err := collectAssetMetadata(item, index); err != nil {
				return err
			}
		}
	}
	return nil
}

func registerAssetMetadata(index assetMetadataIndex, reference string, fields map[string]interface{}, sha string, size int64) {
	ref := strings.TrimSpace(reference)
	assetID, kind, bridged := parseVeloxAssetReference(ref)
	if !bridged || ref == "" {
		return
	}
	canonicalRef := wireForKind(assetID, kind)
	metadata := assetMetadata{ID: assetID, URI: canonicalRef, Kind: kind, SHA256: strings.TrimSpace(sha), SizeBytes: size}
	index[ref] = metadata
	index[canonicalRef] = metadata
	if id := firstString(fields, "asset_id", "id"); id != "" {
		index[wireForKind(id, kind)] = metadata
	}
}

// wireForKind renders the canonical self-sufficient wire reference for a
// kind: velox-asset://<id> for local, velox-drive://<id> for deferred Drive.
func wireForKind(assetID string, kind assetref.RefKind) string {
	if kind == assetref.RefKindDeferredDrive {
		return assetref.SchemeVeloxDrive + "://" + assetID
	}
	return assetref.SchemeVeloxAsset + "://" + assetID
}

func lookupAssetMetadata(index assetMetadataIndex, reference, assetID string) (assetMetadata, bool) {
	if metadata, ok := index[reference]; ok {
		return metadata, true
	}
	_, kind, _ := parseVeloxAssetReference(reference)
	metadata, ok := index[wireForKind(assetID, kind)]
	return metadata, ok
}

func validAssetReferenceID(assetID string) bool {
	if assetID == "" || strings.ContainsAny(assetID, "\\\x00\r\n") {
		return false
	}
	for _, segment := range strings.Split(assetID, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

func isAssetEnvelope(fields map[string]interface{}) bool {
	kind := strings.ToLower(strings.TrimSpace(firstString(fields, "kind", "asset_kind", "role")))
	return kind == "video" || kind == "audio" || kind == "subtitle" || kind == "image" || kind == "music" || kind == "sfx" || kind == "captions" || kind == "voiceover"
}

func isMediaContainerField(field string) bool {
	switch strings.ToLower(strings.TrimSpace(field)) {
	case "scenes", "scene", "scenes_json", "items", "audio_tracks", "voiceover_paths", "voiceover_path", "audio_path", "video", "video_url", "video_path", "clip_segments", "clips", "stock", "images", "scene_image_paths", "voiceover", "voiceover_url", "music", "music_url", "music_path", "effects", "effect", "effect_url", "effect_path", "sfx", "sfx_url", "sfx_path", "subtitles", "subtitle_tracks", "subtitle_url", "subtitle_path", "captions", "caption_url", "caption_path", "tracks", "assets", "render_manifest":
		return true
	default:
		return false
	}
}

func isMediaValueField(field string) bool {
	return isMediaReferenceField(field) || isMediaContainerField(field)
}

func isMediaReferenceField(field string) bool {
	return isAssetReferenceField(field) || strings.HasSuffix(strings.ToLower(strings.TrimSpace(field)), "_paths") || strings.HasSuffix(strings.ToLower(strings.TrimSpace(field)), "_links")
}

func isAssetReferenceField(field string) bool {
	switch strings.ToLower(strings.TrimSpace(field)) {
	case "uri", "url", "source_url", "source", "audio_path", "video_url", "video_path", "voiceover_path", "voiceover", "voiceover_url", "voiceover_paths", "audio_url", "music", "music_path", "music_url", "effect", "effects", "effect_path", "effect_url", "sfx", "sfx_path", "sfx_url", "subtitle", "subtitles", "subtitle_path", "subtitle_url", "caption", "captions", "caption_path", "caption_url", "clip", "clips", "stock", "clip_link", "clip_links", "image", "images", "image_link", "image_links", "scene_image_paths":
		return true
	default:
		return false
	}
}

// parseVeloxAssetReference classifies a self-sufficient wire reference.
// The scheme IS the kind: velox-asset:// → local, velox-drive:// →
// deferred Drive. Returns (assetID, kind, bridged); bridged=false for
// anything that is not a canonical velox reference.
func parseVeloxAssetReference(reference string) (assetID string, kind assetref.RefKind, bridged bool) {
	trimmed := strings.TrimSpace(reference)
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, assetref.SchemeVeloxDrive+"://") {
		id := strings.TrimSpace(trimmed[len(assetref.SchemeVeloxDrive+"://"):])
		return id, assetref.RefKindDeferredDrive, id != ""
	}
	if strings.HasPrefix(lower, assetref.SchemeVeloxAsset+"://") {
		id := strings.TrimSpace(trimmed[len(assetref.SchemeVeloxAsset+"://"):])
		return id, assetref.RefKindLocal, id != ""
	}
	return "", "", false
}

func deepCopyAssetValue(value interface{}) (interface{}, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var copyValue interface{}
	if err := json.Unmarshal(data, &copyValue); err != nil {
		return nil, err
	}
	return copyValue, nil
}

func firstString(fields map[string]interface{}, keys ...string) string {
	for _, key := range keys {
		if value, ok := fields[key].(string); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
