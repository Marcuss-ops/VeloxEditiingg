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

// queueProjection is the working state of one queue telemetry projection. The
// fold is decomposed into single-purpose steps so each stage stays readable;
// the observable output is unchanged.
type queueProjection struct {
	assets      map[string]*queueAssetMetadata
	aliases     map[string]string
	planned     map[string]bool
	states      map[string]string
	cacheHits   map[string]bool
	assetErrors map[string]gin.H

	// progressByAsset retains every checkpoint that resolves to one canonical
	// asset so duplicate transfers are accounted, not collapsed.
	progressByAsset map[string][]store.AssetDownloadProgressView

	enqueuedAt  string
	startedAt   string
	completedAt string
	offeredAt   string
	acceptedAt  string

	reservationCreated bool
	planSent           bool
	prefetchPrepared   bool

	targetTaskID    string
	latestPlanIndex int
	latestPlanTask  string
	latestPlanResrv string
}

// buildQueueTelemetry composes only durable Master and worker observations.
// Missing boundaries stay null; the read model does not infer a queue phase
// from the job's total wall time.
func buildQueueTelemetry(status string, runtimeAssetsPending bool, taskPayload map[string]interface{}, events []store.JobEvent, progress []store.AssetDownloadProgressView, attempt *store.TaskAttemptSnapshot) gin.H {
	projection := newQueueProjection(taskPayload, attempt)
	projection.selectPlanRevision(events)
	projection.foldEvents(events)
	currentPlanSelected := projection.latestPlanIndex >= 0
	projection.reconcileProgressIdentity(progress)
	if currentPlanSelected {
		projection.normalizePlannedIdentities()
	}
	projection.mergeProgress(progress)
	if attempt != nil {
		projection.offeredAt = firstQueueString(attempt.LeasedAt, projection.offeredAt)
		projection.acceptedAt = firstQueueString(attempt.StartedAt, projection.acceptedAt)
	}
	assetKeys, assetDetails, totals := projection.summary()
	return gin.H{
		"prefetch_enqueued_at":     nullableQueueTimestamp(projection.enqueuedAt),
		"prefetch_started_at":      nullableQueueTimestamp(projection.startedAt),
		"prefetch_completed_at":    nullableQueueTimestamp(projection.completedAt),
		"lease_offered_at":         nullableQueueTimestamp(projection.offeredAt),
		"lease_accepted_at":        nullableQueueTimestamp(projection.acceptedAt),
		"assets_total":             len(assetKeys),
		"assets_ready":             totals.ready,
		"assets_failed":            totals.failed,
		"assets_cancelled":         totals.cancelled,
		"assets_bytes":             totals.bytesTotal,
		"network_bytes_downloaded": totals.networkBytesDownloaded,
		"cache_bytes_reused":       totals.cacheBytesReused,
		"duplicate_download_bytes": totals.duplicateDownloadBytes,
		"queue_reason":             queueReason(status, runtimeAssetsPending, projection.planSent, projection.prefetchPrepared, projection.reservationCreated, projection.offeredAt, projection.acceptedAt),
		"assets":                   assetDetails,
	}
}

func newQueueProjection(taskPayload map[string]interface{}, attempt *store.TaskAttemptSnapshot) *queueProjection {
	projection := &queueProjection{
		assets:          map[string]*queueAssetMetadata{},
		aliases:         map[string]string{},
		planned:         map[string]bool{},
		states:          map[string]string{},
		cacheHits:       map[string]bool{},
		assetErrors:     map[string]gin.H{},
		progressByAsset: map[string][]store.AssetDownloadProgressView{},
		latestPlanIndex: -1,
	}
	for _, meta := range runtimeAssetMetadata(taskPayload) {
		canonical := queueAssetCanonicalIdentity(meta)
		if canonical == "" {
			continue
		}
		copyMeta := meta
		projection.assets[canonical] = &copyMeta
		aliasKeys := []string{meta.ID, meta.AssetKey}
		if sha := strings.TrimSpace(meta.SHA256); sha != "" {
			aliasKeys = append(aliasKeys, sha, strings.ToLower(sha), "sha256:"+strings.ToLower(sha))
		}
		for _, key := range aliasKeys {
			if key = strings.TrimSpace(key); key != "" {
				projection.aliases[key] = canonical
				projection.assets[key] = projection.assets[canonical]
			}
		}
	}
	if attempt != nil {
		projection.targetTaskID = strings.TrimSpace(attempt.TaskID)
	}
	return projection
}

// selectPlanRevision keeps only the newest revision of the active task's
// reservation. Future asset plans are revisions of one task reservation, not
// additive manifests.
func (p *queueProjection) selectPlanRevision(events []store.JobEvent) {
	for index, event := range events {
		if event.Event != "prefetch.future_plan_sent" {
			continue
		}
		var payload map[string]interface{}
		if json.Unmarshal([]byte(event.RawJSON), &payload) != nil {
			continue
		}
		taskID := queueString(payload, "task_id")
		if p.targetTaskID != "" && taskID != "" && taskID != p.targetTaskID {
			continue
		}
		p.latestPlanIndex, p.latestPlanTask, p.latestPlanResrv = index, taskID, queueString(payload, "reservation_id")
	}
	if p.latestPlanIndex < 0 {
		return
	}
	// Plan revisions within the newest reservation are compared by version.
	selectedIndex := p.latestPlanIndex
	bestIndex, bestVersion := -1, int64(-1)
	for index, event := range events {
		if event.Event != "prefetch.future_plan_sent" {
			continue
		}
		var payload map[string]interface{}
		if json.Unmarshal([]byte(event.RawJSON), &payload) != nil {
			continue
		}
		if queueString(payload, "task_id") != p.latestPlanTask || queueString(payload, "reservation_id") != p.latestPlanResrv {
			continue
		}
		version := queueInt64(payload["plan_version"])
		if bestIndex < 0 || version > bestVersion || (version == bestVersion && index > bestIndex) {
			bestIndex, bestVersion = index, version
		}
	}
	if bestIndex < 0 {
		bestIndex = selectedIndex
	}
	p.latestPlanIndex = bestIndex
}

func (p *queueProjection) projectionTaskID() string {
	if p.targetTaskID != "" {
		return p.targetTaskID
	}
	return p.latestPlanTask
}

// foldEvents applies the durable event journal to the projection state.
func (p *queueProjection) foldEvents(events []store.JobEvent) {
	projectionTaskID := p.projectionTaskID()
	for eventIndex, event := range events {
		var payload map[string]interface{}
		if err := json.Unmarshal([]byte(event.RawJSON), &payload); err != nil {
			continue
		}
		if projectionTaskID != "" && queueString(payload, "task_id") != "" && queueString(payload, "task_id") != projectionTaskID {
			continue
		}
		if p.latestPlanIndex >= 0 && p.latestPlanResrv != "" && queueString(payload, "reservation_id") != "" && queueString(payload, "reservation_id") != p.latestPlanResrv {
			continue
		}
		switch event.Event {
		case "prefetch.reservation_created":
			p.reservationCreated = true
		case "prefetch.future_plan_sent":
			p.planSent = true
			if eventIndex == p.latestPlanIndex {
				p.enqueuedAt = firstQueueTimestamp(p.enqueuedAt, queueString(payload, "plan_sent_at"), event.Timestamp)
				for _, key := range queueStringSlice(payload["asset_keys"]) {
					canonical := canonicalQueueAssetKey(key, p.aliases)
					if canonical != "" {
						p.planned[canonical] = true
					}
				}
			}
		case "prefetch.future_plan_received":
			p.startedAt = firstQueueTimestamp(p.startedAt, event.Timestamp)
		case "prefetch.download_started":
			p.startedAt = firstQueueTimestamp(p.startedAt, queueString(payload, "download_started_at"), event.Timestamp)
			if key := queueString(payload, "asset_key"); key != "" {
				p.states[canonicalQueueAssetKey(key, p.aliases)] = "DOWNLOADING"
			}
		case "prefetch.asset_ready":
			key := queueString(payload, "asset_key")
			if key == "" {
				continue
			}
			key = canonicalQueueAssetKey(key, p.aliases)
			if reason := queueString(payload, "error_reason"); reason != "" {
				p.states[key] = "FAILED"
				p.assetErrors[key] = gin.H{"code": "ASSET_PREPARATION_FAILED", "message": sanitizeQueueError(reason)}
			} else {
				p.states[key] = "READY"
				p.cacheHits[key] = queueBool(payload, "cache_hit")
			}
		case "prefetch.asset_failed", "prefetch.prefetch_failed", "prefetch.prefetch_error":
			key := queueString(payload, "asset_key")
			if key == "" {
				continue
			}
			key = canonicalQueueAssetKey(key, p.aliases)
			code := firstQueueString(queueString(payload, "error_code"), "ASSET_PREPARATION_FAILED")
			if isQueueIntentionalCancellation(code, queueString(payload, "error_reason")) {
				p.states[key] = "CANCELLED"
			} else {
				p.states[key] = "FAILED"
				p.assetErrors[key] = gin.H{"code": code, "message": sanitizeQueueError(queueString(payload, "error_reason"))}
			}
		case "prefetch.prefetch_prepared":
			p.prefetchPrepared = true
			p.completedAt = firstQueueString(queueString(payload, "prepared_at"), event.Timestamp)
		case "lease.offered":
			p.offeredAt = firstQueueString(queueString(payload, "offered_at"), event.Timestamp)
		case "lease.accepted":
			p.acceptedAt = firstQueueString(queueString(payload, "accepted_at"), event.Timestamp)
		}
	}
}

// reconcileProgressIdentity binds progress rows to the verified content hash.
// Some plans carry only opaque asset keys while their progress rows later reveal
// the digest; that evidence may collapse aliases only when the key belongs to
// the selected plan, because stale progress cannot rewrite an unrelated asset.
func (p *queueProjection) reconcileProgressIdentity(progress []store.AssetDownloadProgressView) {
	projectionTaskID := p.projectionTaskID()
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
		key := canonicalQueueAssetKey(rawKey, p.aliases)
		if p.latestPlanIndex >= 0 && !p.planned[key] && !p.planned[rawKey] {
			continue
		}
		canonical := "sha256:" + sha
		existingMeta := p.assets[rawKey]
		if existingMeta != nil && strings.TrimSpace(existingMeta.SHA256) != "" && !strings.EqualFold(existingMeta.SHA256, sha) {
			// The manifest already binds this wire key to a different digest;
			// progress may be stale, so it cannot rewrite that identity.
			continue
		}
		p.aliases[sha] = canonical
		p.aliases[canonical] = canonical
		oldCanonical := canonicalQueueAssetKey(rawKey, p.aliases)
		p.aliases[rawKey] = canonical
		if p.planned[rawKey] {
			delete(p.planned, rawKey)
			p.planned[canonical] = true
		} else if oldCanonical != canonical && p.planned[oldCanonical] {
			delete(p.planned, oldCanonical)
			p.planned[canonical] = true
		}
		if p.assets[canonical] == nil {
			if existingMeta != nil {
				copyMeta := *existingMeta
				copyMeta.SHA256 = sha
				p.assets[canonical] = &copyMeta
			} else {
				p.assets[canonical] = &queueAssetMetadata{ID: firstQueueString(item.AssetID, rawKey), AssetKey: rawKey, Kind: item.Role, SHA256: sha, Source: "unknown", Size: item.BytesTotal}
			}
		} else if existingMeta != nil {
			if p.assets[canonical].ID == "" {
				p.assets[canonical].ID = existingMeta.ID
			}
			if p.assets[canonical].Kind == "" {
				p.assets[canonical].Kind = existingMeta.Kind
			}
			if p.assets[canonical].Source == "" {
				p.assets[canonical].Source = existingMeta.Source
			}
			if p.assets[canonical].Size <= 0 {
				p.assets[canonical].Size = existingMeta.Size
			}
		}
		p.assets[rawKey] = p.assets[canonical]
	}
}

// normalizePlannedIdentities rewrites every planned key, state, cache flag and
// error onto the canonical identity once the selected plan is known.
func (p *queueProjection) normalizePlannedIdentities() {
	normalizedPlan := make(map[string]bool, len(p.planned))
	for key := range p.planned {
		normalizedPlan[canonicalQueueAssetKey(key, p.aliases)] = true
	}
	p.planned = normalizedPlan
	normalizedStates := make(map[string]string, len(p.states))
	for key, state := range p.states {
		canonical := canonicalQueueAssetKey(key, p.aliases)
		merged := mergeQueueAssetState(normalizedStates[canonical], state)
		if merged != "" {
			normalizedStates[canonical] = merged
		}
	}
	p.states = normalizedStates
	normalizedCacheHits := make(map[string]bool, len(p.cacheHits))
	for key, hit := range p.cacheHits {
		canonical := canonicalQueueAssetKey(key, p.aliases)
		normalizedCacheHits[canonical] = normalizedCacheHits[canonical] || hit
	}
	p.cacheHits = normalizedCacheHits
	normalizedErrors := make(map[string]gin.H, len(p.assetErrors))
	for key, issue := range p.assetErrors {
		canonical := canonicalQueueAssetKey(key, p.aliases)
		if normalizedErrors[canonical] == nil {
			normalizedErrors[canonical] = issue
		}
	}
	p.assetErrors = normalizedErrors
}

// mergeProgress folds the latest download checkpoint per wire key. Progress is a
// latest-state checkpoint and may outlive the plan revision that produced it, so
// once a current plan is known only its requested assets are merged.
func (p *queueProjection) mergeProgress(progress []store.AssetDownloadProgressView) {
	projectionTaskID := p.projectionTaskID()
	currentPlanSelected := p.latestPlanIndex >= 0
	progressByKey := make(map[string]store.AssetDownloadProgressView, len(progress))
	for _, item := range progress {
		rawKey := strings.TrimSpace(item.AssetKey)
		if rawKey == "" {
			continue
		}
		if projectionTaskID != "" && item.TaskID != "" && item.TaskID != projectionTaskID {
			continue
		}
		key := canonicalQueueAssetKey(rawKey, p.aliases)
		if currentPlanSelected && !p.planned[key] {
			continue
		}
		if _, exists := progressByKey[rawKey]; exists {
			continue
		}
		progressByKey[rawKey] = item
		p.progressByAsset[key] = append(p.progressByAsset[key], item)
		p.planned[key] = true
		if _, hasState := p.states[key]; !hasState {
			if isQueueIntentionalCancellation(item.ErrorCode, item.ErrorDetail) {
				p.states[key] = "CANCELLED"
			} else if item.State != "" {
				p.states[key] = strings.ToUpper(item.State)
			}
		}
		p.cacheHits[key] = p.cacheHits[key] || item.CacheHit
		if p.assets[key] == nil {
			p.assets[key] = &queueAssetMetadata{ID: firstQueueString(item.AssetID, rawKey), AssetKey: rawKey, Kind: item.Role, SHA256: item.SHA256}
		}
		if p.assets[key].SHA256 == "" {
			p.assets[key].SHA256 = item.SHA256
		}
	}
}

type queueTotals struct {
	ready                  int
	failed                 int
	cancelled              int
	bytesTotal             int64
	networkBytesDownloaded int64
	cacheBytesReused       int64
	duplicateDownloadBytes int64
}

// summary materializes the sorted per-asset view and the byte accounting.
func (p *queueProjection) summary() ([]string, []gin.H, queueTotals) {
	assetKeys := make([]string, 0, len(p.planned))
	for key := range p.planned {
		assetKeys = append(assetKeys, key)
	}
	sort.Strings(assetKeys)
	assetDetails := make([]gin.H, 0, len(assetKeys))
	var totals queueTotals
	downloadedBySHA := map[string]bool{}
	for _, key := range assetKeys {
		meta := p.assets[key]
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
		state := p.states[key]
		if state == "" {
			state = "PLANNED"
		}
		if state == "READY" || state == "CACHE_HIT" {
			totals.ready++
		}
		if state == "FAILED" {
			totals.failed++
		}
		if state == "CANCELLED" {
			totals.cancelled++
		}
		detail := gin.H{
			"asset_id":  firstQueueString(meta.ID, key),
			"kind":      meta.Kind,
			"source":    meta.Source,
			"cache_hit": p.cacheHits[key],
			"state":     state,
		}
		items := p.progressByAsset[key]
		var item store.AssetDownloadProgressView
		observed := len(items) > 0
		if observed {
			item = items[0]
			uniqueSize := meta.Size
			if uniqueSize <= 0 {
				uniqueSize = item.BytesTotal
			}
			totals.bytesTotal += uniqueSize
			if p.cacheHits[key] {
				totals.cacheBytesReused += uniqueSize
			}
			for _, transfer := range items {
				if transfer.CacheHit {
					continue
				}
				totals.networkBytesDownloaded += transfer.BytesDownloaded
				sha := strings.ToLower(strings.TrimSpace(firstQueueString(transfer.SHA256, meta.SHA256)))
				if sha == "" {
					continue
				}
				if downloadedBySHA[sha] {
					totals.duplicateDownloadBytes += transfer.BytesDownloaded
				} else {
					downloadedBySHA[sha] = true
				}
			}
		} else if meta.Size > 0 {
			totals.bytesTotal += meta.Size
		}
		if observed {
			detail["sha256"] = firstQueueString(item.SHA256, meta.SHA256)
		} else {
			detail["sha256"] = meta.SHA256
		}
		if observed {
			detail["download_ms"] = item.DownloadWorkMS
			detail["verify_ms"] = item.HashVerifyMS
			if item.ErrorCode != "" && !isQueueIntentionalCancellation(item.ErrorCode, item.ErrorDetail) {
				detail["error"] = gin.H{"code": item.ErrorCode, "message": sanitizeQueueError(item.ErrorDetail)}
			}
		} else if state != "READY" && p.assetErrors[key] != nil {
			detail["error"] = p.assetErrors[key]
		}
		assetDetails = append(assetDetails, detail)
	}
	return assetKeys, assetDetails, totals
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
