package pipeline

import (
	"testing"
	"time"

	"velox-server/internal/store"
)

func TestProjectStateSnapshot_TaskResultCertifiedBeatsPrefetchWaiting(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	events := []store.JobEvent{
		{
			Timestamp: "2026-12-23T11:50:00Z",
			Event:     "prefetch.prefetch_preparation_waiting",
			RawJSON:   `{"error_reason":"waiting for stock","worker_id":"w1"}`,
		},
		{
			Timestamp: "2026-12-23T11:59:00Z",
			Event:     "task.result",
			RawJSON:   `{"certified_assets":422,"required_assets":422,"status":"SUCCEEDED"}`,
		},
	}
	snapshot := ProjectStateSnapshot("PENDING", false, nil, "prefetch_waiting_assets", events, now)
	if snapshot.BlockingReason == "prefetch_queued" || snapshot.BlockingReason == "waiting_runtime_assets" {
		t.Fatalf("blocking_reason=%q, must not be prefetch waiting after 422/422 certified", snapshot.BlockingReason)
	}
	if snapshot.BlockingReason != "dispatch_pending" {
		t.Fatalf("blocking_reason=%q, want dispatch_pending", snapshot.BlockingReason)
	}
	if snapshot.PrefetchIssue != nil {
		t.Fatalf("certifying task result must resolve prefetch issue, got %v", snapshot.PrefetchIssue)
	}
}

func TestProjectStateSnapshot_FinalizerRejectedIsExplicit(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	events := []store.JobEvent{
		{
			Timestamp: "2026-12-23T11:55:00Z",
			Event:     "finalize.commit_rejected",
			RawJSON:   `{"plan_hash":"hashV95","idempotency_key":"finalize-1","master_version":"v1.4.95"}`,
		},
	}
	payload := map[string]interface{}{
		runtimeFinalizeStatusKey: "FAILED",
		runtimeFinalizeErrorKey:  "idempotency key reused",
	}
	snapshot := ProjectStateSnapshot("FAILED", true, payload, "finalization_failed", events, now)
	if snapshot.BlockingReason != FinalizeCommitRejectedCode {
		t.Fatalf("blocking_reason=%q, want %s", snapshot.BlockingReason, FinalizeCommitRejectedCode)
	}
	if snapshot.FinalizerCause == nil {
		t.Fatal("finalizer cause missing")
	}
	for _, key := range []string{"plan_hash", "idempotency_key", "master_version"} {
		if snapshot.FinalizerCause[key] != map[string]string{"plan_hash": "hashV95", "idempotency_key": "finalize-1", "master_version": "v1.4.95"}[key] {
			t.Fatalf("finalizer cause %s=%v", key, snapshot.FinalizerCause[key])
		}
	}
	if snapshot.PrimaryBlock == nil || snapshot.PrimaryBlock["reason"] != FinalizeCommitRejectedCode || snapshot.PrimaryBlock["source_event"] == "" {
		t.Fatalf("primary block = %v", snapshot.PrimaryBlock)
	}
}

func TestProjectStateSnapshot_PreparedRequiredAssetsBySHA(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	events := []store.JobEvent{
		{
			Timestamp: "2026-12-23T11:40:00Z",
			Event:     "prefetch.prefetch_prepared",
			RawJSON:   `{"prepared_assets":["BBB","aaa","aaa"]}`,
		},
		{
			Timestamp: "2026-12-23T11:41:00Z",
			Event:     "prefetch.future_plan_applied",
			RawJSON:   `{"required_assets":["aaa","bbb","ccc"]}`,
		},
	}
	snapshot := ProjectStateSnapshot("PENDING", false, nil, "prefetch_ready", events, now)
	if len(snapshot.PreparedAssets) != 2 || snapshot.PreparedAssets[0] != "aaa" || snapshot.PreparedAssets[1] != "bbb" {
		t.Fatalf("prepared_assets = %v, want de-duplicated sorted SHA set", snapshot.PreparedAssets)
	}
	if len(snapshot.RequiredAssets) != 3 || snapshot.RequiredAssets[0] != "aaa" || snapshot.RequiredAssets[2] != "ccc" {
		t.Fatalf("required_assets = %v", snapshot.RequiredAssets)
	}
}

func TestPrefetchIssueFromEventsAt_StaleAfterTTL(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 30, 0, 0, time.UTC)
	events := []store.JobEvent{
		{
			Timestamp: "2026-12-23T12:00:00Z",
			Event:     "prefetch.asset_failed",
			RawJSON:   `{"error_reason":"download failed","worker_id":"w1"}`,
		},
	}
	issue := prefetchIssueFromEventsAt(events, now, PrefetchIssueTTL)
	if issue == nil {
		t.Fatal("issue missing")
	}
	if issue["observed_at"] != "2026-12-23T12:00:00Z" {
		t.Fatalf("observed_at = %v", issue["observed_at"])
	}
	if issue["stale"] != true {
		t.Fatalf("issue should be stale after TTL: %v", issue)
	}
	fresh := prefetchIssueFromEventsAt(events, now.Add(-25*time.Minute), PrefetchIssueTTL)
	if fresh["stale"] == true {
		t.Fatalf("fresh issue marked stale: %v", fresh)
	}
}
