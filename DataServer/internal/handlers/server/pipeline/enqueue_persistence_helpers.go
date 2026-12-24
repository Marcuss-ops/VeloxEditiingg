package pipeline

import (
	"context"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"velox-server/internal/store"
	"velox-shared/assetref"
)

func submittedJobBlockingReason(status string, runtimeAssetsPending bool, payload map[string]interface{}, dispatchStatus string) string {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "SUCCEEDED":
		return "succeeded"
	case "FAILED", "CANCELLED":
		return "failed"
	}
	if runtimeAssetsPending {
		key, _ := payload["runtime_finalize_idempotency_key"].(string)
		if strings.TrimSpace(key) == "" {
			return "awaiting_producer_finalize"
		}
		switch state, _ := payload[runtimeFinalizeStatusKey].(string); state {
		case runtimeFinalizeWaitingAssets:
			return "finalize_waiting_assets"
		case runtimeFinalizeRunning, runtimeFinalizeQueued, runtimeFinalizeRetryWait:
			return "worker_prefetch_in_progress"
		case runtimeFinalizeFailed:
			return "failed"
		default:
			return "finalize_queued"
		}
	}
	switch strings.ToLower(strings.TrimSpace(dispatchStatus)) {
	case "prefetch_queued":
		return "prefetch_queued"
	case "waiting_runtime_assets", "waiting_assets":
		return "waiting_runtime_assets"
	case "finalization_queued", "finalization_running", "finalization_retry_wait":
		return "finalize_queued"
	}
	if status == "READY" || status == "PENDING" || status == "RUNNING" {
		return "dispatch_pending"
	}
	return "dispatch_pending"
}

func logM2MPollEnrichmentFailure(field, jobID string, err error) {
	pipelineLog("M2M_POLL_ENRICHMENT_DEGRADED field=%s job_hash=%s err=%v",
		field, logHashShort(jobID), err)
}

// driveDeliveryReceipt projects the delivery state for the primary artifact.
// A Drive URL is consumable only after the matching delivery has completed
// successfully and returned a remote file identity. The Drive credential stays
// in the Master provider configuration and is never part of this receipt.
func driveDeliveryReceipt(ctx context.Context, db *store.SQLiteStore, jobID, clientID, artifactID, sha256 string, size int64) gin.H {
	if db == nil || artifactID == "" {
		return nil
	}
	deliveries, err := db.ListJobDeliveriesByJobForClient(ctx, jobID, clientID)
	if err != nil {
		logM2MPollEnrichmentFailure("delivery", jobID, err)
		return nil
	}
	var selected gin.H
	for _, delivery := range deliveries {
		if delivery.ArtifactID != artifactID {
			continue
		}
		destination, destErr := db.Delivery().GetDeliveryDestination(ctx, delivery.DestinationID)
		if destErr != nil || destination == nil || (strings.ToLower(destination.Provider) != "drive" && strings.ToLower(destination.Provider) != "google_drive") {
			continue
		}
		candidate := gin.H{"delivery_status": string(delivery.Status)}
		if string(delivery.Status) == "SUCCEEDED" && strings.TrimSpace(delivery.RemoteID) != "" && sha256 != "" && size > 0 {
			_, refErr := assetref.NewDeferredDrive(delivery.RemoteID)
			if refErr != nil {
				// A provider receipt with an invalid Drive identity cannot be
				// consumed by an M2M client as a published Drive artifact.
				selected = candidate
				continue
			}
			candidate["drive_file_id"] = delivery.RemoteID
			if remoteURL := strings.TrimSpace(delivery.RemoteURL); strings.HasPrefix(strings.ToLower(remoteURL), "https://") {
				// The Producer's final-artifact contract recognizes an already
				// published MP4 only when delivery_status + drive_file_id accompany
				// an HTTPS artifact_url. velox-drive:// is the input-asset locator;
				// returning it as artifact_url would make the Producer skip download
				// but also omit the final_video artifact from its manifest.
				candidate["artifact_url"] = remoteURL
			}
			candidate["sha256"] = sha256
			candidate["artifact_size_bytes"] = size
			return candidate
		}
		if selected == nil || string(delivery.Status) == "RUNNING" || string(delivery.Status) == "PENDING" {
			selected = candidate
		}
	}
	return selected
}

// cancelledByFromSource maps the persisted cancel_source onto the typed
// cancelled_by identity exposed to Producers. An unknown source passes
// through verbatim rather than disappearing.
func cancelledByFromSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "":
		return ""
	case "m2m_api":
		return "job_owner"
	case "admin", "operator":
		return "operator"
	default:
		return strings.TrimSpace(source)
	}
}

func nullableJobTimestamp(raw string) any {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return parsed.UTC().Format(time.RFC3339Nano)
	}
	for _, layout := range []string{"2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05"} {
		if parsed, err := time.ParseInLocation(layout, raw, time.UTC); err == nil {
			return parsed.UTC().Format(time.RFC3339Nano)
		}
	}
	return raw
}

// m2mQueueMS measures only time spent waiting for a worker after the job
// became executable. Split jobs start this interval when FINALIZE commits;
// if a legacy split payload lacks that boundary, keep the metric unknown
// rather than charging PREPARE/overlay-render time to the Master queue.
func m2mQueueMS(createdAt, finalizedAt, leasedAt string, hasRuntimeFinalize bool) any {
	queueStartedAt := strings.TrimSpace(createdAt)
	if hasRuntimeFinalize {
		queueStartedAt = strings.TrimSpace(finalizedAt)
		if queueStartedAt == "" {
			return nil
		}
	}
	start, startErr := time.Parse(time.RFC3339Nano, queueStartedAt)
	if startErr != nil {
		return nil
	}
	end, endErr := time.Parse(time.RFC3339Nano, strings.TrimSpace(leasedAt))
	if endErr != nil || end.Before(start) {
		return nil
	}
	return end.Sub(start).Milliseconds()
}

func encodeFPS(frames *int64, encodeMS *float64) any {
	if frames == nil || encodeMS == nil || *frames <= 0 || *encodeMS <= 0 {
		return nil
	}
	return float64(*frames) * 1000 / *encodeMS
}

// prefetchReadModel projects the latest durable prefetch lifecycle events into
// the small polling response. The event journal remains the detailed source of
// truth; this projection deliberately exposes only stable state labels and no
// asset/job identifiers beyond the already-authorized job URL.
func (h *Handlers) prefetchReadModel(ctx context.Context, jobID, clientID string) (dispatchStatus, futureAssetPlan string, issue map[string]interface{}, chronological []store.JobEvent) {
	if h == nil || h.store == nil || jobID == "" || clientID == "" {
		return "", "", nil, nil
	}
	events, err := h.store.ListJobEventsForClient(ctx, jobID, clientID, 1000)
	if err != nil {
		return "", "", nil, nil
	}
	// The M2M read returns newest first; the state projection consumes the
	// journal in chronological order so later events replace earlier state.
	chronological = make([]store.JobEvent, len(events))
	for i := range events {
		chronological[len(events)-1-i] = events[i]
	}
	dispatchStatus, futureAssetPlan = prefetchStateFromEvents(chronological)
	issue = prefetchIssueFromEvents(events)
	return dispatchStatus, futureAssetPlan, issue, chronological
}

func prefetchStateFromEvents(events []store.JobEvent) (dispatchStatus, futureAssetPlan string) {
	for _, event := range events {
		switch event.Event {
		case "prefetch.prefetch_prepared":
			dispatchStatus = "prefetch_ready"
			futureAssetPlan = "prepared"
		case "prefetch.prefetch_preparation_waiting":
			dispatchStatus = "prefetch_waiting_assets"
			futureAssetPlan = "applied"
		case "prefetch.future_plan_applied":
			dispatchStatus = "prefetch_preparing"
			futureAssetPlan = "applied"
		case "prefetch.future_plan_received":
			dispatchStatus = "prefetch_planning"
			futureAssetPlan = "received"
		case "prefetch.future_plan_sent":
			dispatchStatus = "prefetch_queued"
			futureAssetPlan = "sent"
		case "prefetch.prejob_prepare_failed", "prefetch.prefetch_failed", "prefetch.prefetch_error":
			dispatchStatus = "prefetch_failed"
			futureAssetPlan = "failed"
		}
	}
	return dispatchStatus, futureAssetPlan
}

// prefetchIssueFromEvents exposes the latest worker-reported blocker to the
// owning M2M client. The event list is already ownership-scoped and newest
// first, so this returns the first actionable prefetch event without exposing
// unrelated jobs or unbounded event history.
// prefetchIssueFromEvents accepts the newest-first journal slice returned by
// the store and projects it chronologically.
func prefetchIssueFromEvents(events []store.JobEvent) map[string]interface{} {
	chronological := make([]store.JobEvent, len(events))
	for i := range events {
		chronological[len(events)-1-i] = events[i]
	}
	return prefetchIssueFromEventsAt(chronological, time.Now().UTC(), PrefetchIssueTTL)
}

// prefetchIssueFromEventsAt exposes the latest worker-reported blocker to
// the owning M2M client with its observation time and an automatic stale
// expiry. The journal is immutable; a resolved issue carries the id of the
// resolving event and disappears from the active projection.
func prefetchIssueFromEventsAt(events []store.JobEvent, now time.Time, ttl time.Duration) map[string]interface{} {
	var issue map[string]interface{}
	var issueAt time.Time
	for i := range events {
		event := events[i]
		if !strings.HasPrefix(event.Event, "prefetch.") && event.Event != "task.result" && event.Event != "task_result" && event.Event != "task_result_ingested" {
			continue
		}
		raw := eventRaw(event)
		if event.Event == "prefetch.prefetch_prepared" {
			issue = nil
			continue
		}
		if event.Event == "task.result" || event.Event == "task_result" || event.Event == "task_result_ingested" {
			if taskResultCertified(raw) {
				// A certifying task result resolves any earlier prefetch blocker.
				issue = nil
			}
			continue
		}
		reason, _ := raw["error_reason"].(string)
		if reason == "" {
			if event.Event == "prefetch.asset_ready" && issue != nil && issue["event"] != "prefetch.prefetch_preparation_waiting" {
				issue = nil
			}
			continue
		}
		observedAt := event.Timestamp
		if ts, err := time.Parse(time.RFC3339Nano, event.Timestamp); err == nil {
			issueAt = ts.UTC()
		} else if ts, err := time.Parse(time.RFC3339, event.Timestamp); err == nil {
			issueAt = ts.UTC()
		} else {
			issueAt = now
		}
		issue = map[string]interface{}{
			"event":       event.Event,
			"event_id":    eventID(event),
			"message":     reason,
			"occurred_at": observedAt,
			"observed_at": observedAt,
		}
		for _, key := range []string{"worker_id", "task_id", "asset_key"} {
			if value, ok := raw[key].(string); ok && value != "" {
				issue[key] = value
			}
		}
	}
	if issue != nil && ttl > 0 && !issueAt.IsZero() && now.Sub(issueAt) > ttl {
		issue["stale"] = true
		issue["stale_after"] = issueAt.Add(ttl).UTC().Format(time.RFC3339Nano)
	}
	return issue
}

// terminalPrefetchProjection keeps the advisory prefetch projection aligned
// with the authoritative terminal job state returned by the Master.
func terminalPrefetchProjection(status, jobError, dispatchStatus, assetPlan string, issue map[string]interface{}) (string, string, map[string]interface{}) {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "SUCCEEDED":
		return "completed", "completed", nil
	case "FAILED":
		if issue == nil && strings.TrimSpace(jobError) != "" {
			issue = map[string]interface{}{"event": "job.failed", "message": jobError}
		}
		return "job_failed", "failed", issue
	case "CANCELLED", "CANCELED":
		return "job_cancelled", "cancelled", nil
	default:
		return dispatchStatus, assetPlan, issue
	}
}
