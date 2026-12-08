package pipeline

import (
	"testing"

	"velox-server/internal/store"
)

func TestPrefetchAssetStatesDoesNotCallFailedAssetReady(t *testing.T) {
	events := []store.JobEvent{
		{Event: "prefetch.asset_ready", RawJSON: `{"asset_key":"legacy","error_reason":"asset not found"}`},
		{Event: "prefetch.asset_failed", RawJSON: `{"asset_key":"current","error_reason":"asset not found"}`},
		{Event: "prefetch.asset_ready", RawJSON: `{"asset_key":"healthy","cache_hit":true}`},
	}

	states := prefetchAssetStates(events)
	for key, want := range map[string]string{
		"legacy":  "FAILED",
		"current": "FAILED",
		"healthy": "READY",
	} {
		if got := states[key]; got != want {
			t.Errorf("state for %q = %q, want %q", key, got, want)
		}
	}
}

func TestBuildPrefetchAssetsExposesUpstreamRangeEvidence(t *testing.T) {
	assets := []prefetchPayloadAsset{{AssetID: "asset-1", AssetKey: "sha256:asset-1", SHA256: "digest-1", SourceURI: "https://objects.example/asset.mp4?sig=redacted", Role: "stock"}}
	downloads := map[string]prefetchDownload{
		"asset-1": {
			state: "READY", httpStatus: 206, contentRange: "bytes 0-1023/1024",
		},
	}
	items := buildPrefetchAssets(assets, downloads, nil)
	if len(items) != 1 {
		t.Fatalf("items=%d, want 1", len(items))
	}
	if items[0].HTTPStatus != 206 || items[0].ContentRange != "bytes 0-1023/1024" {
		t.Fatalf("range evidence not projected: %+v", items[0])
	}
	if items[0].SHA256 != "digest-1" || items[0].SourceURI == "" {
		t.Fatalf("asset identity/locator evidence not projected: %+v", items[0])
	}
	failed := buildPrefetchAssets(assets, map[string]prefetchDownload{
		"asset-1": {state: "FAILED", errorCode: "HTTP_503", errorDetail: "upstream unavailable", httpStatus: 503},
	}, nil)
	if failed[0].Error != "upstream unavailable" || failed[0].HTTPStatus != 503 || failed[0].SHA256 != "digest-1" || failed[0].SourceURI == "" {
		t.Fatalf("failed asset diagnostic = %+v, want stable error and full source identity", failed[0])
	}
}

func TestTerminalJobStatusUsesCanonicalJobLifecycle(t *testing.T) {
	for _, status := range []string{"SUCCEEDED", "FAILED", "CANCELLED", " canceled ", "REJECTED"} {
		if !terminalJobStatus(status) {
			t.Errorf("terminalJobStatus(%q) = false, want true", status)
		}
	}
	for _, status := range []string{"PENDING", "RUNNING", "AWAITING_ARTIFACT", "unknown"} {
		if terminalJobStatus(status) {
			t.Errorf("terminalJobStatus(%q) = true, want false", status)
		}
	}
}
