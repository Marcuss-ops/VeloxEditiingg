package pipeline

import (
	"encoding/json"
	"testing"

	"github.com/gin-gonic/gin"

	"velox-server/internal/store"
)

func TestBuildQueueTelemetryUsesLatestPlanRevisionForAttempt(t *testing.T) {
	events := []store.JobEvent{
		queuePlanEvent(t, "task-current", "reservation-current", 1, []string{"asset-a", "asset-obsolete"}),
		queuePlanEvent(t, "task-old", "reservation-old", 9, []string{"asset-other-task"}),
		queuePlanEvent(t, "task-current", "reservation-current", 2, []string{"asset-a", "asset-current", "asset-duplicate", "asset-cancelled"}),
	}
	attempt := &store.TaskAttemptSnapshot{TaskID: "task-current"}
	got := buildQueueTelemetry("RUNNING", false, map[string]interface{}{
		"runtime_assets": []interface{}{
			map[string]interface{}{"asset_id": "asset-a", "kind": "stock", "size_bytes": float64(100)},
			map[string]interface{}{"asset_id": "asset-current", "kind": "overlay", "size_bytes": float64(25)},
			map[string]interface{}{"asset_id": "asset-duplicate", "kind": "stock", "size_bytes": float64(10)},
		},
	}, events, []store.AssetDownloadProgressView{
		{AssetKey: "asset-a", AssetID: "asset-a", TaskID: "task-current", State: "READY", BytesDownloaded: 100, BytesTotal: 100, SHA256: "sha-a"},
		{AssetKey: "asset-current", AssetID: "asset-current", TaskID: "task-current", State: "READY", BytesTotal: 25, CacheHit: true, SHA256: "sha-current"},
		{AssetKey: "asset-duplicate", AssetID: "asset-duplicate", TaskID: "task-current", State: "READY", BytesDownloaded: 10, BytesTotal: 10, SHA256: "sha-a"},
		{AssetKey: "asset-cancelled", TaskID: "task-current", State: "FAILED", ErrorCode: "TRANSFER_CANCELLED"},
		{AssetKey: "asset-obsolete", TaskID: "task-current", State: "FAILED", BytesDownloaded: 999, BytesTotal: 999},
	}, attempt)

	if got["assets_total"] != 4 {
		t.Fatalf("assets_total=%v, want 4; historical plan keys leaked", got["assets_total"])
	}
	if got["assets_bytes"] != int64(135) {
		t.Fatalf("assets_bytes=%v, want declared size 135", got["assets_bytes"])
	}
	if got["network_bytes_downloaded"] != int64(110) || got["cache_bytes_reused"] != int64(25) || got["duplicate_download_bytes"] != int64(10) {
		t.Fatalf("transfer counters network=%v cache=%v duplicate=%v", got["network_bytes_downloaded"], got["cache_bytes_reused"], got["duplicate_download_bytes"])
	}
	if got["assets_failed"] != 0 || got["assets_cancelled"] != 1 {
		t.Fatalf("failed=%v cancelled=%v, want intentional cancellation separate from failure", got["assets_failed"], got["assets_cancelled"])
	}
	assets, ok := got["assets"].([]gin.H)
	if !ok {
		t.Fatalf("assets has type %T, want []gin.H", got["assets"])
	}
	for _, asset := range assets {
		if asset["asset_id"] == "asset-obsolete" || asset["asset_id"] == "asset-other-task" {
			t.Fatalf("historical asset leaked into current projection: %v", asset)
		}
		if asset["asset_id"] == "asset-cancelled" && asset["state"] != "CANCELLED" {
			t.Fatalf("intentional transfer cancellation projected as %v", asset["state"])
		}
		if asset["kind"] == "" || asset["state"] == "" {
			t.Fatalf("projection contains blank kind/state: %v", asset)
		}
	}
}

func TestBuildQueueTelemetryLabelsUnknownMetadataExplicitly(t *testing.T) {
	events := []store.JobEvent{queuePlanEvent(t, "task", "reservation", 1, []string{"opaque-key"})}
	got := buildQueueTelemetry("RUNNING", false, nil, events, nil, &store.TaskAttemptSnapshot{TaskID: "task"})
	assets := got["assets"].([]gin.H)
	if len(assets) != 1 {
		t.Fatalf("assets length=%d, want 1", len(assets))
	}
	if assets[0]["kind"] != "unknown" || assets[0]["source"] != "unknown" || assets[0]["state"] != "PLANNED" {
		t.Fatalf("unknown plan metadata should be explicit: %v", assets[0])
	}
}

func queuePlanEvent(t *testing.T, taskID, reservationID string, version int, keys []string) store.JobEvent {
	t.Helper()
	assetKeys := make([]interface{}, len(keys))
	for i, key := range keys {
		assetKeys[i] = key
	}
	payload, err := json.Marshal(map[string]interface{}{
		"task_id": taskID, "reservation_id": reservationID,
		"plan_version": version, "asset_keys": assetKeys,
	})
	if err != nil {
		t.Fatal(err)
	}
	return store.JobEvent{Event: "prefetch.future_plan_sent", RawJSON: string(payload)}
}
