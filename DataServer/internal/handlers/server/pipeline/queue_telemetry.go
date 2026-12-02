package pipeline

import (
	"encoding/json"
	"net/url"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"

	"velox-server/internal/store"
)

type queueAssetMetadata struct {
	ID       string
	AssetKey string
	Kind     string
	Source   string
	SHA256   string
	Size     int64
}

// buildQueueTelemetry composes only durable Master and worker observations.
// Missing boundaries stay null; the read model does not infer a queue phase
// from the job's total wall time.
func buildQueueTelemetry(status string, runtimeAssetsPending bool, taskPayload map[string]interface{}, events []store.JobEvent, progress []store.AssetDownloadProgressView, attempt *store.TaskAttemptSnapshot) gin.H {
	assets := map[string]*queueAssetMetadata{}
	assetAliases := map[string]string{}
	for _, meta := range runtimeAssetMetadata(taskPayload) {
		canonical := queueAssetCanonicalIdentity(meta)
		if canonical == "" {
			continue
		}
		copyMeta := meta
		assets[canonical] = &copyMeta
		aliasKeys := []string{meta.ID, meta.AssetKey}
		if sha := strings.TrimSpace(meta.SHA256); sha != "" {
			aliasKeys = append(aliasKeys, sha, strings.ToLower(sha), "sha256:"+strings.ToLower(sha))
		}
		for _, key := range aliasKeys {
			if key = strings.TrimSpace(key); key != "" {
				assetAliases[key] = canonical
				assets[key] = assets[canonical]
			}
		}
	}
	planned := map[string]bool{}
	states := map[string]string{}
	cacheHits := map[string]bool{}
	var enqueuedAt, startedAt, completedAt, offeredAt, acceptedAt string
	reservationCreated, planSent, prefetchPrepared := false, false, false
	targetTaskID := ""
	if attempt != nil {
		targetTaskID = strings.TrimSpace(attempt.TaskID)
	}
	assetErrors := map[string]gin.H{}
	// The event journal is chronological. Future asset plans are revisions of
	// one task reservation, not additive manifests: retain only the newest
	// revision for the active task/reservation before projecting asset keys.
	latestPlanIndex := -1
	latestPlanTask, latestPlanReservation := "", ""
	latestPlanVersion := int64(-1)
	for i, event := range events {
		if event.Event != "prefetch.future_plan_sent" {
			continue
		}
		var p map[string]interface{}
		if json.Unmarshal([]byte(event.RawJSON), &p) != nil {
			continue
		}
		taskID := queueString(p, "task_id")
		if targetTaskID != "" && taskID != "" && taskID != targetTaskID {
			continue
		}
		reservationID := queueString(p, "reservation_id")
		// The newest lifecycle identity selects the current reservation. Plan
		// revisions within that reservation are compared by version below.
		latestPlanIndex, latestPlanTask, latestPlanReservation = i, taskID, reservationID
	}
	if latestPlanIndex >= 0 {
		selectedIndex := latestPlanIndex
		latestPlanIndex, latestPlanVersion = -1, -1
		for i, event := range events {
			if event.Event != "prefetch.future_plan_sent" {
				continue
			}
			var p map[string]interface{}
			if json.Unmarshal([]byte(event.RawJSON), &p) != nil {
				continue
			}
			if queueString(p, "task_id") != latestPlanTask || queueString(p, "reservation_id") != latestPlanReservation {
				continue
			}
			version := queueInt64(p["plan_version"])
			if latestPlanIndex < 0 || version > latestPlanVersion || (version == latestPlanVersion && i > latestPlanIndex) {
				latestPlanIndex, latestPlanVersion = i, version
			}
		}
		if latestPlanIndex < 0 {
			latestPlanIndex = selectedIndex
		}
	}
	projectionTaskID := targetTaskID
	if projectionTaskID == "" {
		projectionTaskID = latestPlanTask
	}
	for eventIndex, event := range events {
		var p map[string]interface{}
		if err := json.Unmarshal([]byte(event.RawJSON), &p); err != nil {
			continue
		}
		if projectionTaskID != "" && queueString(p, "task_id") != "" && queueString(p, "task_id") != projectionTaskID {
			continue
		}
		if latestPlanIndex >= 0 && latestPlanReservation != "" && queueString(p, "reservation_id") != "" && queueString(p, "reservation_id") != latestPlanReservation {
			continue
		}
		switch event.Event {
		case "prefetch.reservation_created":
			reservationCreated = true
		case "prefetch.future_plan_sent":
			planSent = true
			if eventIndex == latestPlanIndex {
				enqueuedAt = firstQueueTimestamp(enqueuedAt, queueString(p, "plan_sent_at"), event.Timestamp)
				for _, key := range queueStringSlice(p["asset_keys"]) {
					canonical := canonicalQueueAssetKey(key, assetAliases)
					if canonical != "" {
						planned[canonical] = true
					}
				}
			}
		case "prefetch.future_plan_received":
			startedAt = firstQueueTimestamp(startedAt, event.Timestamp)
		case "prefetch.download_started":
			startedAt = firstQueueTimestamp(startedAt, queueString(p, "download_started_at"), event.Timestamp)
			key := queueString(p, "asset_key")
			if key != "" {
				states[canonicalQueueAssetKey(key, assetAliases)] = "DOWNLOADING"
			}
		case "prefetch.asset_ready":
			key := queueString(p, "asset_key")
			if key != "" {
				key = canonicalQueueAssetKey(key, assetAliases)
				if reason := queueString(p, "error_reason"); reason != "" {
					states[key] = "FAILED"
					assetErrors[key] = gin.H{"code": "ASSET_PREPARATION_FAILED", "message": sanitizeQueueError(reason)}
				} else {
					states[key] = "READY"
					cacheHits[key] = queueBool(p, "cache_hit")
				}
			}
		case "prefetch.asset_failed", "prefetch.prefetch_failed", "prefetch.prefetch_error":
			key := queueString(p, "asset_key")
			if key != "" {
				key = canonicalQueueAssetKey(key, assetAliases)
				code := firstQueueString(queueString(p, "error_code"), "ASSET_PREPARATION_FAILED")
				if isQueueIntentionalCancellation(code, queueString(p, "error_reason")) {
					states[key] = "CANCELLED"
				} else {
					states[key] = "FAILED"
					assetErrors[key] = gin.H{"code": code, "message": sanitizeQueueError(queueString(p, "error_reason"))}
				}
			}
		case "prefetch.prefetch_prepared":
			prefetchPrepared = true
			completedAt = firstQueueString(queueString(p, "prepared_at"), event.Timestamp)
		case "lease.offered":
			offeredAt = firstQueueString(queueString(p, "offered_at"), event.Timestamp)
		case "lease.accepted":
			acceptedAt = firstQueueString(queueString(p, "accepted_at"), event.Timestamp)
		}
	}
	progressByKey := make(map[string]store.AssetDownloadProgressView, len(progress))
	progressByAsset := make(map[string][]store.AssetDownloadProgressView, len(progress))
	currentPlanSelected := latestPlanIndex >= 0
	// Some plans carry only opaque asset keys while their progress rows later
	// reveal the verified content hash. Use that evidence to collapse aliases
	// only when the key belongs to the selected plan; stale progress cannot
	// rewrite the identity of an unrelated planned asset.
	progressIdentitySeen := make(map[string]bool, len(progress))
	for _, item := range progress {
		rawKey := strings.TrimSpace(item.AssetKey)
		sha := strings.ToLower(strings.TrimSpace(item.SHA256))
		if rawKey == "" || progressIdentitySeen[rawKey] || (projectionTaskID != "" && item.TaskID != "" && item.TaskID != projectionTaskID) {
			continue
		}
		progressIdentitySeen[rawKey] = true
		if sha == "" {
			continue
		}
		key := canonicalQueueAssetKey(rawKey, assetAliases)
		if currentPlanSelected && !planned[key] && !planned[rawKey] {
			continue
		}
		canonical := "sha256:" + sha
		existingMeta := assets[rawKey]
		if existingMeta != nil && strings.TrimSpace(existingMeta.SHA256) != "" && !strings.EqualFold(existingMeta.SHA256, sha) {
			// The manifest already binds this wire key to a different digest;
			// progress may be stale, so it cannot rewrite that identity.
			continue
		}
		assetAliases[sha] = canonical
		assetAliases[canonical] = canonical
		oldCanonical := canonicalQueueAssetKey(rawKey, assetAliases)
		assetAliases[rawKey] = canonical
		if planned[rawKey] {
			delete(planned, rawKey)
			planned[canonical] = true
		} else if oldCanonical != canonical && planned[oldCanonical] {
			delete(planned, oldCanonical)
			planned[canonical] = true
		}
		if assets[canonical] == nil {
			if existingMeta != nil {
				copyMeta := *existingMeta
				copyMeta.SHA256 = sha
				assets[canonical] = &copyMeta
			} else {
				assets[canonical] = &queueAssetMetadata{ID: firstQueueString(item.AssetID, rawKey), AssetKey: rawKey, Kind: item.Role, SHA256: sha, Source: "unknown", Size: item.BytesTotal}
			}
		} else if existingMeta != nil {
			if assets[canonical].ID == "" {
				assets[canonical].ID = existingMeta.ID
			}
			if assets[canonical].Kind == "" {
				assets[canonical].Kind = existingMeta.Kind
			}
			if assets[canonical].Source == "" {
				assets[canonical].Source = existingMeta.Source
			}
			if assets[canonical].Size <= 0 {
				assets[canonical].Size = existingMeta.Size
			}
		}
		assets[rawKey] = assets[canonical]
	}
	if currentPlanSelected {
		normalizedPlan := make(map[string]bool, len(planned))
		for key := range planned {
			normalizedPlan[canonicalQueueAssetKey(key, assetAliases)] = true
		}
		planned = normalizedPlan
		normalizedStates := make(map[string]string, len(states))
		for key, state := range states {
			canonical := canonicalQueueAssetKey(key, assetAliases)
			merged := mergeQueueAssetState(normalizedStates[canonical], state)
			if merged != "" {
				normalizedStates[canonical] = merged
			}
		}
		states = normalizedStates
		normalizedCacheHits := make(map[string]bool, len(cacheHits))
		for key, hit := range cacheHits {
			canonical := canonicalQueueAssetKey(key, assetAliases)
			normalizedCacheHits[canonical] = normalizedCacheHits[canonical] || hit
		}
		cacheHits = normalizedCacheHits
		normalizedErrors := make(map[string]gin.H, len(assetErrors))
		for key, issue := range assetErrors {
			canonical := canonicalQueueAssetKey(key, assetAliases)
			if normalizedErrors[canonical] == nil {
				normalizedErrors[canonical] = issue
			}
		}
		assetErrors = normalizedErrors
	}
	for _, item := range progress {
		rawKey := strings.TrimSpace(item.AssetKey)
		if rawKey == "" {
			continue
		}
		if projectionTaskID != "" && item.TaskID != "" && item.TaskID != projectionTaskID {
			continue
		}
		key := canonicalQueueAssetKey(rawKey, assetAliases)
		// Progress is a latest-state checkpoint and may outlive the plan
		// revision that produced it. Once a current plan is known, only merge
		// checkpoints for assets that plan still requests.
		if currentPlanSelected && !planned[key] {
			continue
		}
		// The store orders progress newest first. Keep the most recent record
		// for each wire key, but retain sibling aliases to account for duplicate
		// downloads when multiple keys resolve to the same content hash.
		if _, exists := progressByKey[rawKey]; exists {
			continue
		}
		progressByKey[rawKey] = item
		progressByAsset[key] = append(progressByAsset[key], item)
		planned[key] = true
		if _, hasState := states[key]; !hasState {
			if isQueueIntentionalCancellation(item.ErrorCode, item.ErrorDetail) {
				states[key] = "CANCELLED"
			} else if item.State != "" {
				states[key] = strings.ToUpper(item.State)
			}
		}
		cacheHits[key] = cacheHits[key] || item.CacheHit
		if assets[key] == nil {
			assets[key] = &queueAssetMetadata{ID: firstQueueString(item.AssetID, rawKey), AssetKey: rawKey, Kind: item.Role, SHA256: item.SHA256}
		}
		if assets[key].SHA256 == "" {
			assets[key].SHA256 = item.SHA256
		}
	}
	if attempt != nil {
		offeredAt = firstQueueString(attempt.LeasedAt, offeredAt)
		acceptedAt = firstQueueString(attempt.StartedAt, acceptedAt)
	}

	assetKeys := make([]string, 0, len(planned))
	for key := range planned {
		assetKeys = append(assetKeys, key)
	}
	sort.Strings(assetKeys)
	assetDetails := make([]gin.H, 0, len(assetKeys))
	ready, failed, cancelled := 0, 0, 0
	var bytesTotal, networkBytesDownloaded, cacheBytesReused, duplicateDownloadBytes int64
	downloadedBySHA := map[string]bool{}
	for _, key := range assetKeys {
		meta := assets[key]
		if meta == nil {
			// Keep the planned key visible, but make missing metadata explicit.
			meta = &queueAssetMetadata{ID: key, Kind: "unknown", Source: "unknown"}
		}
		if strings.TrimSpace(meta.Kind) == "" {
			meta.Kind = "unknown"
		}
		if strings.TrimSpace(meta.Source) == "" {
			meta.Source = "unknown"
		}
		state := states[key]
		if state == "" {
			state = "PLANNED"
		}
		if state == "READY" || state == "CACHE_HIT" {
			ready++
		}
		if state == "FAILED" {
			failed++
		}
		if state == "CANCELLED" {
			cancelled++
		}
		items := progressByAsset[key]
		var item store.AssetDownloadProgressView
		observed := len(items) > 0
		if observed {
			item = items[0]
		}
		if observed {
			uniqueSize := meta.Size
			if uniqueSize <= 0 {
				uniqueSize = item.BytesTotal
			}
			bytesTotal += uniqueSize
			if cacheHits[key] {
				cacheBytesReused += uniqueSize
			}
			for _, transfer := range items {
				if transfer.CacheHit {
					continue
				}
				networkBytesDownloaded += transfer.BytesDownloaded
				sha := strings.ToLower(strings.TrimSpace(firstQueueString(transfer.SHA256, meta.SHA256)))
				if sha != "" {
					if downloadedBySHA[sha] {
						duplicateDownloadBytes += transfer.BytesDownloaded
					} else {
						downloadedBySHA[sha] = true
					}
				}
			}
		} else if meta.Size > 0 {
			bytesTotal += meta.Size
		}
		detail := gin.H{
			"asset_id":  firstQueueString(meta.ID, key),
			"kind":      meta.Kind,
			"source":    meta.Source,
			"sha256":    firstQueueString(item.SHA256, meta.SHA256),
			"cache_hit": cacheHits[key],
			"state":     state,
		}
		if observed {
			detail["download_ms"] = item.DownloadWorkMS
			detail["verify_ms"] = item.HashVerifyMS
			if item.ErrorCode != "" && !isQueueIntentionalCancellation(item.ErrorCode, item.ErrorDetail) {
				detail["error"] = gin.H{"code": item.ErrorCode, "message": sanitizeQueueError(item.ErrorDetail)}
			}
		} else if state != "READY" && assetErrors[key] != nil {
			detail["error"] = assetErrors[key]
		}
		assetDetails = append(assetDetails, detail)
	}
	queueReason := queueReason(status, runtimeAssetsPending, planSent, prefetchPrepared, reservationCreated, offeredAt, acceptedAt)
	return gin.H{
		"prefetch_enqueued_at":     nullableQueueTimestamp(enqueuedAt),
		"prefetch_started_at":      nullableQueueTimestamp(startedAt),
		"prefetch_completed_at":    nullableQueueTimestamp(completedAt),
		"lease_offered_at":         nullableQueueTimestamp(offeredAt),
		"lease_accepted_at":        nullableQueueTimestamp(acceptedAt),
		"assets_total":             len(assetKeys),
		"assets_ready":             ready,
		"assets_failed":            failed,
		"assets_cancelled":         cancelled,
		"assets_bytes":             bytesTotal,
		"network_bytes_downloaded": networkBytesDownloaded,
		"cache_bytes_reused":       cacheBytesReused,
		"duplicate_download_bytes": duplicateDownloadBytes,
		"queue_reason":             queueReason,
		"assets":                   assetDetails,
	}
}

func isQueueIntentionalCancellation(code, message string) bool {
	value := strings.ToUpper(strings.TrimSpace(code) + " " + strings.TrimSpace(message))
	return strings.Contains(value, "TRANSFER_CANCELLED") || strings.Contains(value, "TRANSFER_CANCELED")
}

func queueAssetCanonicalIdentity(meta queueAssetMetadata) string {
	if sha := strings.ToLower(strings.TrimSpace(meta.SHA256)); sha != "" {
		return "sha256:" + sha
	}
	return firstQueueString(strings.TrimSpace(meta.ID), strings.TrimSpace(meta.AssetKey))
}

func canonicalQueueAssetKey(key string, aliases map[string]string) string {
	key = strings.TrimSpace(key)
	if key == "" {
		return ""
	}
	if canonical := aliases[key]; canonical != "" {
		return canonical
	}
	if strings.HasPrefix(strings.ToLower(key), "sha256:") {
		hash := strings.ToLower(strings.TrimSpace(key[len("sha256:"):]))
		if canonical := aliases[hash]; canonical != "" {
			return canonical
		}
		if canonical := aliases["sha256:"+hash]; canonical != "" {
			return canonical
		}
		return "sha256:" + hash
	}
	if isQueueSHA256(key) {
		if canonical := aliases[strings.ToLower(key)]; canonical != "" {
			return canonical
		}
		return "sha256:" + strings.ToLower(key)
	}
	return key
}

func isQueueSHA256(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, r := range value {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return true
}

func mergeQueueAssetState(current, incoming string) string {
	priority := func(state string) int {
		switch state {
		case "READY", "CACHE_HIT":
			return 5
		case "DOWNLOADING":
			return 4
		case "FAILED":
			return 3
		case "CANCELLED":
			return 2
		case "PLANNED":
			return 1
		default:
			return 0
		}
	}
	if priority(incoming) > priority(current) {
		return incoming
	}
	return current
}

func queueReason(status string, runtimeAssetsPending, planSent, prefetchPrepared, reservationCreated bool, offeredAt, acceptedAt string) string {
	if queueTerminal(status) {
		return "none"
	}
	if runtimeAssetsPending {
		return "validation"
	}
	if planSent && !prefetchPrepared {
		return "prefetch_wait"
	}
	if acceptedAt != "" {
		return "none"
	}
	if prefetchPrepared && offeredAt == "" {
		return "pin_wait"
	}
	if offeredAt != "" || prefetchPrepared {
		return "worker_unavailable"
	}
	return "unknown"
}

func queueTerminal(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "SUCCEEDED", "FAILED", "CANCELLED", "CANCELED", "REJECTED", "TIMED_OUT":
		return true
	default:
		return false
	}
}

func runtimeAssetMetadata(payload map[string]interface{}) []queueAssetMetadata {
	if payload == nil {
		return nil
	}
	var rawAssets []interface{}
	switch raw := payload["runtime_assets"].(type) {
	case []interface{}:
		rawAssets = raw
	case []map[string]interface{}:
		for _, item := range raw {
			rawAssets = append(rawAssets, item)
		}
	}
	out := make([]queueAssetMetadata, 0, len(rawAssets))
	for _, raw := range rawAssets {
		asset, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		meta := queueAssetMetadata{
			ID:       firstQueueString(queueString(asset, "asset_id"), queueString(asset, "drive_file_id"), queueString(asset, "asset_key")),
			AssetKey: queueString(asset, "asset_key"),
			Kind:     firstQueueString(queueString(asset, "kind"), queueString(asset, "role")),
			SHA256:   firstQueueString(queueString(asset, "sha256"), queueString(asset, "content_sha256")),
			Size:     queueInt64(asset["size_bytes"]),
		}
		meta.Source = queueAssetSource(asset)
		out = append(out, meta)
	}
	return out
}

func queueAssetSource(asset map[string]interface{}) string {
	if strings.TrimSpace(queueString(asset, "drive_file_id")) != "" || strings.HasPrefix(strings.ToLower(queueString(asset, "url")), "velox-drive:") {
		return "drive"
	}
	source := strings.ToLower(firstQueueString(queueString(asset, "source"), queueString(asset, "provider"), queueString(asset, "storage_provider")))
	if strings.Contains(source, "object") || strings.Contains(strings.ToLower(queueString(asset, "url")), "/objects/") {
		return "objectstore"
	}
	rawURL := firstQueueString(queueString(asset, "source_url"), queueString(asset, "url"))
	if parsed, err := url.Parse(rawURL); err == nil && parsed.Scheme == "https" {
		return "https"
	}
	if source == "drive" || source == "https" || source == "objectstore" {
		return source
	}
	return "unknown"
}

func queueString(payload map[string]interface{}, key string) string {
	value, _ := payload[key].(string)
	return strings.TrimSpace(value)
}

func queueStringSlice(value interface{}) []string {
	items, _ := value.([]interface{})
	out := make([]string, 0, len(items))
	for _, item := range items {
		if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
			out = append(out, strings.TrimSpace(s))
		}
	}
	return out
}

func queueBool(payload map[string]interface{}, key string) bool {
	value, _ := payload[key].(bool)
	return value
}

func queueInt64(value interface{}) int64 {
	switch v := value.(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	default:
		return 0
	}
}

func firstQueueString(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func firstQueueTimestamp(values ...string) string { return firstQueueString(values...) }

func nullableQueueTimestamp(raw string) interface{} {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	return nullableJobTimestamp(raw)
}

func sanitizeQueueError(raw string) string {
	if strings.Contains(strings.ToLower(raw), "https://") || strings.Contains(strings.ToLower(raw), "http://") {
		return "asset transfer failed; inspect the Master error log for the sanitized cause"
	}
	return raw
}
