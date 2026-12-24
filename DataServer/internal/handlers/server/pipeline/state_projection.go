package pipeline

import (
	"encoding/json"
	"sort"
	"strings"
	"time"

	"velox-server/internal/store"
)

// PrefetchIssueTTL is how long a worker-reported prefetch issue stays
// actionable before the projection marks it stale. The journal itself is
// immutable; staleness is a derived property of the projection.
const PrefetchIssueTTL = 15 * time.Minute

// FinalizeCommitRejectedCode is the typed primary-block reason emitted when
// the durable finalizer rejects a commit (plan hash / idempotency key / version).
const FinalizeCommitRejectedCode = "finalize_commit_rejected"

// StateSnapshot is the read model derived from the immutable job event
// journal. Nothing here is written back: it is recomputed on every read so
// the latest valid event per phase wins (never "oldest event" or row age).
type StateSnapshot struct {
	Status            string                 `json:"status"`
	BlockingReason    string                 `json:"blocking_reason"`
	PrimaryBlock      map[string]interface{} `json:"primary_block,omitempty"`
	DispatchStatus    string                 `json:"dispatch_status,omitempty"`
	FutureAssetPlan   string                 `json:"future_asset_plan,omitempty"`
	PrefetchIssue     map[string]interface{} `json:"prefetch_issue,omitempty"`
	FinalizerCause    map[string]interface{} `json:"finalizer_cause,omitempty"`
	PreparedAssets    []string               `json:"prepared_assets"`
	RequiredAssets    []string               `json:"required_assets"`
	TaskResult        map[string]interface{} `json:"task_result,omitempty"`
	SourceEventID     string                 `json:"source_event,omitempty"`
	ResolvedByEventID string                 `json:"resolved_by_event_id,omitempty"`
	ProjectedAt       string                 `json:"projected_at,omitempty"`
}

// eventID derives a stable identifier for a journal event row. job_events
// has no numeric id column, so the identity is the event type + timestamp.
func eventID(event store.JobEvent) string {
	return event.Event + "@" + event.Timestamp
}

func eventRaw(event store.JobEvent) map[string]interface{} {
	raw := make(map[string]interface{})
	if strings.TrimSpace(event.RawJSON) == "" {
		return raw
	}
	_ = json.Unmarshal([]byte(event.RawJSON), &raw)
	return raw
}

// ProjectStateSnapshot folds chronological job events into the derived
// state. The last valid event per phase wins; an older prefetch waiting
// event can never outrank a later certifying task result.
func ProjectStateSnapshot(status string, runtimeAssetsPending bool, payload map[string]interface{}, dispatchStatus string, events []store.JobEvent, now time.Time) StateSnapshot {
	snapshot := StateSnapshot{
		Status:         status,
		DispatchStatus: dispatchStatus,
		PreparedAssets: []string{},
		RequiredAssets: []string{},
		ProjectedAt:    now.UTC().Format(time.RFC3339Nano),
	}
	prepared := map[string]bool{}
	required := map[string]bool{}
	var latestPrefetchBlock *store.JobEvent
	var latestTaskResult *store.JobEvent
	var taskCertified bool
	var finalizeRejected *store.JobEvent

	for i := range events {
		event := events[i]
		raw := eventRaw(event)
		switch {
		case event.Event == "prefetch.prefetch_preparation_waiting" || event.Event == "prefetch.prefetch_failed" || event.Event == "prefetch.prejob_prepare_failed":
			copy := event
			latestPrefetchBlock = &copy
		case event.Event == "prefetch.prefetch_prepared" || event.Event == "prefetch.asset_ready":
			// A later successful prefetch event resolves an earlier issue.
			if event.Event == "prefetch.prefetch_prepared" {
				snapshot.ResolvedByEventID = eventID(event)
			}
			for _, sha := range shaSet(raw["prepared_assets"]) {
				prepared[sha] = true
			}
		}
		if event.Event == "task.result" || event.Event == "task_result" || event.Event == "task_result_ingested" {
			copy := event
			latestTaskResult = &copy
			taskCertified = taskResultCertified(raw)
		}
		if event.Event == "finalize.commit_rejected" {
			copy := event
			finalizeRejected = &copy
		}
		for _, sha := range shaSet(raw["required_assets"]) {
			required[sha] = true
		}
	}

	if finalizeRejected != nil {
		raw := eventRaw(*finalizeRejected)
		cause := map[string]interface{}{
			"event":           finalizeRejected.Event,
			"occurred_at":     finalizeRejected.Timestamp,
			"plan_hash":       projString(raw, "plan_hash"),
			"idempotency_key": projString(raw, "idempotency_key"),
			"master_version":  projString(raw, "master_version"),
		}
		snapshot.FinalizerCause = cause
	}
	if latestTaskResult != nil {
		snapshot.TaskResult = eventRaw(*latestTaskResult)
		snapshot.TaskResult["event_id"] = eventID(*latestTaskResult)
	}
	if payload != nil {
		// Payload-derived finalizer failure: keep the explicit cause even when
		// the journal predates the typed event.
		if state, _ := payload[runtimeFinalizeStatusKey].(string); state == runtimeFinalizeFailed {
			if snapshot.FinalizerCause == nil {
				cause := map[string]interface{}{
					"code":            FinalizeCommitRejectedCode,
					"plan_hash":       projString(payload, "compiled_render_plan_sha256"),
					"idempotency_key": projString(payload, "runtime_finalize_idempotency_key"),
					"master_version":  projString(payload, "runtime_finalize_master_version"),
				}
				if msg := projString(payload, runtimeFinalizeErrorKey); msg != "" {
					cause["message"] = msg
				}
				snapshot.FinalizerCause = cause
			}
		}
	}

	snapshot.PreparedAssets = sortedKeys(prepared)
	snapshot.RequiredAssets = sortedKeys(required)
	snapshot.PrefetchIssue = prefetchIssueFromEventsAt(events, now, PrefetchIssueTTL)

	reason := submittedJobBlockingReason(status, runtimeAssetsPending, payload, dispatchStatus)
	if snapshot.FinalizerCause != nil {
		reason = FinalizeCommitRejectedCode
	} else if taskCertified && (reason == "prefetch_queued" || reason == "waiting_runtime_assets" || reason == "worker_prefetch_in_progress" || reason == "finalize_queued") {
		// The latest valid TASK_RESULT certified every required asset:
		// prefetch/preparation waiting can no longer be the primary block.
		if strings.EqualFold(strings.TrimSpace(status), "PENDING") || strings.EqualFold(strings.TrimSpace(status), "READY") || strings.EqualFold(strings.TrimSpace(status), "RUNNING") {
			reason = "dispatch_pending"
		}
	}
	snapshot.BlockingReason = reason
	if block := primaryBlockFor(reason, latestPrefetchBlock, finalizeRejected, latestTaskResult); block != nil {
		snapshot.PrimaryBlock = block
		if source, _ := block["source_event"].(string); source != "" {
			snapshot.SourceEventID = source
		}
	}
	return snapshot
}

func primaryBlockFor(reason string, prefetchBlock, finalizeRejected, taskResult *store.JobEvent) map[string]interface{} {
	block := map[string]interface{}{"reason": reason}
	switch reason {
	case "prefetch_queued", "waiting_runtime_assets", "worker_prefetch_in_progress", "finalize_queued":
		if prefetchBlock != nil {
			block["since"] = prefetchBlock.Timestamp
			block["source_event"] = eventID(*prefetchBlock)
		}
	case FinalizeCommitRejectedCode:
		if finalizeRejected != nil {
			block["since"] = finalizeRejected.Timestamp
			block["source_event"] = eventID(*finalizeRejected)
		}
	}
	if _, ok := block["since"]; !ok && taskResult != nil {
		block["since"] = taskResult.Timestamp
		block["source_event"] = eventID(*taskResult)
	}
	return block
}

func taskResultCertified(raw map[string]interface{}) bool {
	certified := projInt(raw, "certified_assets")
	requiredAssets := projInt(raw, "required_assets")
	if certified == 0 {
		certified = projInt(raw, "assets_certified")
	}
	if requiredAssets == 0 {
		requiredAssets = projInt(raw, "assets_required")
	}
	if requiredAssets > 0 && certified >= requiredAssets {
		return true
	}
	state := strings.ToUpper(projString(raw, "status"))
	return state == "CERTIFIED" || state == "SUCCEEDED" || state == "COMPLETED"
}

func shaSet(value interface{}) []string {
	switch typed := value.(type) {
	case []interface{}:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			switch v := item.(type) {
			case string:
				if s := strings.ToLower(strings.TrimSpace(v)); s != "" {
					out = append(out, s)
				}
			case map[string]interface{}:
				if s := strings.ToLower(strings.TrimSpace(projString(v, "sha256"))); s != "" {
					out = append(out, s)
				}
			}
		}
		return out
	case []string:
		out := make([]string, 0, len(typed))
		for _, s := range typed {
			if s = strings.ToLower(strings.TrimSpace(s)); s != "" {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func sortedKeys(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func projString(raw map[string]interface{}, key string) string {
	if raw == nil {
		return ""
	}
	value, _ := raw[key].(string)
	return strings.TrimSpace(value)
}

func projInt(raw map[string]interface{}, key string) int {
	if raw == nil {
		return 0
	}
	switch v := raw[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case json.Number:
		n, _ := v.Int64()
		return int(n)
	}
	return 0
}
