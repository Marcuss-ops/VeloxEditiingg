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

	if got["assets_total"] != 3 {
		t.Fatalf("assets_total=%v, want 3 unique assets; stale keys and duplicate content must be excluded", got["assets_total"])
	}
	if got["assets_bytes"] != int64(125) {
		t.Fatalf("assets_bytes=%v, want unique declared content size 125", got["assets_bytes"])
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

func TestBuildQueueTelemetryIgnoresBlankPlannedAssetKeys(t *testing.T) {
	events := []store.JobEvent{queuePlanEvent(t, "task", "reservation", 1, []string{"", "  ", "asset-valid"})}
	got := buildQueueTelemetry("RUNNING", false, nil, events, nil, &store.TaskAttemptSnapshot{TaskID: "task"})
	if got["assets_total"] != 1 {
		t.Fatalf("assets_total=%v, want 1; blank plan keys must not become phantom assets", got["assets_total"])
	}
	assets := got["assets"].([]gin.H)
	if len(assets) != 1 || assets[0]["asset_id"] != "asset-valid" {
		t.Fatalf("assets=%v, want only asset-valid", assets)
	}
}

func TestBuildQueueTelemetryDeduplicatesAssetIdentityAliasesBySHA(t *testing.T) {
	const sha = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	readyPayload, err := json.Marshal(map[string]interface{}{
		"task_id": "task", "reservation_id": "reservation", "asset_key": sha, "cache_hit": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	events := []store.JobEvent{
		queuePlanEvent(t, "task", "reservation", 1, []string{"asset-id", "asset-key", sha, "sha256:" + sha}),
		{Event: "prefetch.asset_ready", RawJSON: string(readyPayload)},
	}
	progress := []store.AssetDownloadProgressView{
		{AssetKey: "asset-key", AssetID: "asset-id", TaskID: "task", State: "READY", BytesDownloaded: 100, BytesTotal: 100, SHA256: sha},
		{AssetKey: "asset-id", AssetID: "asset-id", TaskID: "task", State: "READY", BytesDownloaded: 100, BytesTotal: 100, SHA256: sha},
	}
	got := buildQueueTelemetry("RUNNING", false, map[string]interface{}{
		"runtime_assets": []interface{}{map[string]interface{}{
			"asset_id": "asset-id", "asset_key": "asset-key", "sha256": sha,
			"kind": "stock", "size_bytes": float64(100),
		}},
	}, events, progress, &store.TaskAttemptSnapshot{TaskID: "task"})

	if got["assets_total"] != 1 || got["assets_ready"] != 1 {
		t.Fatalf("asset totals ready=%v total=%v, want 1/1", got["assets_ready"], got["assets_total"])
	}
	if got["assets_bytes"] != int64(100) {
		t.Fatalf("assets_bytes=%v, want unique content size 100", got["assets_bytes"])
	}
	if got["network_bytes_downloaded"] != int64(200) || got["duplicate_download_bytes"] != int64(100) {
		t.Fatalf("network_bytes_downloaded=%v duplicate_download_bytes=%v, want 200/100", got["network_bytes_downloaded"], got["duplicate_download_bytes"])
	}
	assets := got["assets"].([]gin.H)
	if len(assets) != 1 || assets[0]["sha256"] != sha || assets[0]["kind"] != "stock" {
		t.Fatalf("canonical asset detail=%v, want one SHA-backed stock asset", assets)
	}

	// The verified progress hashes also normalize opaque plan keys when the
	// runtime task payload lacks a metadata entry for that asset.
	withoutManifest := buildQueueTelemetry("RUNNING", false, nil, events, progress, &store.TaskAttemptSnapshot{TaskID: "task"})
	if withoutManifest["assets_total"] != 1 || withoutManifest["assets_bytes"] != int64(100) || withoutManifest["duplicate_download_bytes"] != int64(100) || withoutManifest["assets_ready"] != 1 {
		t.Fatalf("progress-backed identity projection total=%v ready=%v bytes=%v duplicate=%v, want 1/1/100/100", withoutManifest["assets_total"], withoutManifest["assets_ready"], withoutManifest["assets_bytes"], withoutManifest["duplicate_download_bytes"])
	}
}

func TestBuildQueueTelemetryPreservesCaseSensitiveOpaqueAssetIDs(t *testing.T) {
	events := []store.JobEvent{queuePlanEvent(t, "task", "reservation", 1, []string{"ASSET-ID", "asset-id"})}
	got := buildQueueTelemetry("RUNNING", false, map[string]interface{}{
		"runtime_assets": []interface{}{
			map[string]interface{}{"asset_id": "ASSET-ID", "kind": "stock"},
			map[string]interface{}{"asset_id": "asset-id", "kind": "stock"},
		},
	}, events, nil, &store.TaskAttemptSnapshot{TaskID: "task"})
	if got["assets_total"] != 2 {
		t.Fatalf("assets_total=%v, want distinct case-sensitive opaque IDs", got["assets_total"])
	}
}

func TestBuildQueueTelemetryWithoutAttemptUsesLatestPlanTask(t *testing.T) {
	readyPayload, err := json.Marshal(map[string]interface{}{
		"task_id": "task-current", "reservation_id": "reservation-current", "asset_key": "shared-key",
	})
	if err != nil {
		t.Fatal(err)
	}
	failedPayload, err := json.Marshal(map[string]interface{}{
		"task_id": "task-old", "asset_key": "shared-key", "error_code": "HTTP_404",
	})
	if err != nil {
		t.Fatal(err)
	}
	events := []store.JobEvent{
		queuePlanEvent(t, "task-old", "reservation-old", 1, []string{"shared-key"}),
		queuePlanEvent(t, "task-current", "reservation-current", 1, []string{"shared-key"}),
		{Event: "prefetch.asset_ready", RawJSON: string(readyPayload)},
		{Event: "prefetch.asset_failed", RawJSON: string(failedPayload)},
	}
	got := buildQueueTelemetry("RUNNING", false, nil, events, []store.AssetDownloadProgressView{
		{AssetKey: "shared-key", TaskID: "task-old", State: "FAILED", ErrorCode: "HTTP_404"},
	}, nil)
	if got["assets_total"] != 1 || got["assets_ready"] != 1 || got["assets_failed"] != 0 {
		t.Fatalf("latest plan task projection total=%v ready=%v failed=%v, want 1/1/0", got["assets_total"], got["assets_ready"], got["assets_failed"])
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
