package worker

import (
	"context"
	"strings"
	"testing"
)

// The runtime manifest is the task-scoped transport contract: a V2 asset must
// resolve from its own source_uri instead of a worker-wide locator map that an
// out-of-band prefetch may not have filled yet.
func TestCompiledRuntimeDirectSourceURIsMapsAssetIdentities(t *testing.T) {
	runtimeAssets := []map[string]interface{}{
		{"asset_id": "asset-a", "asset_key": "key-a", "source_uri": "https://77.93.152.122/objects/a.mp4"},
		{"asset_id": "asset-sha", "sha256": strings.Repeat("a", 64), "source_uri": "https://77.93.152.122/objects/by-sha.mp4"},
		{"asset_id": "asset-b", "url": "https://77.93.152.122/objects/b.mp4"},
		{"asset_id": "asset-drive", "source_uri": "https://drive.google.com/file/d/abc/view"},
		{"asset_id": "asset-http", "source_uri": "http://77.93.152.122/objects/c.mp4"},
		{"asset_id": "asset-empty"},
	}

	valid, invalid := compiledRuntimeDirectSourceURIs(runtimeAssets)

	for _, identity := range []string{"asset-a", "key-a", "asset-b", strings.Repeat("a", 64)} {
		if valid[identity] == "" {
			t.Fatalf("valid direct source missing for %q: %#v", identity, valid)
		}
	}
	if _, ok := valid["asset-drive"]; ok {
		t.Fatal("a deferred Drive locator must not become a worker direct source")
	}
	if _, ok := valid["asset-empty"]; ok {
		t.Fatal("an asset without a locator must not be a direct source")
	}
	if got := invalid["asset-http"]; !strings.Contains(got, "http://") {
		t.Fatalf("non-HTTPS locator not reported: %#v", invalid)
	}
}

func TestWorkerDirectSourceAllowedOnlyPinsVettedHTTPS(t *testing.T) {
	cases := []struct {
		name   string
		source string
		want   bool
	}{
		{name: "allowlisted objectstore", source: "https://77.93.152.122/objects/a.mp4?sig=x", want: true},
		{name: "deferred drive", source: "https://drive.google.com/file/d/abc/view", want: false},
		{name: "internal reference", source: "velox-asset://asset-a", want: false},
		{name: "plain http", source: "http://77.93.152.122/objects/a.mp4", want: false},
		{name: "unknown host", source: "https://example.test/objects/a.mp4", want: false},
		{name: "non standard port", source: "https://77.93.152.122:8443/objects/a.mp4", want: false},
		{name: "empty", source: "   ", want: false},
	}
	for _, tc := range cases {
		if got := workerDirectSourceAllowed(tc.source); got != tc.want {
			t.Errorf("%s: workerDirectSourceAllowed(%q) = %v, want %v", tc.name, tc.source, got, tc.want)
		}
	}
}

// A declared but unusable locator must fail closed: silently falling back to
// the Master bridge is exactly the bug this path replaces.
func TestResolveCompiledRenderPlanAssetsRejectsNonHTTPSDirectSource(t *testing.T) {
	assets := map[string][]byte{
		"v2-video": []byte("prepared-video-bytes"),
		"v2-audio": []byte("final-audio-bytes"),
	}
	payload := compiledPlanAssetPayload(t, assets)
	payload["runtime_assets"] = []map[string]interface{}{
		{"asset_id": "v2-video", "source_uri": "http://77.93.152.122/objects/video.mp4"},
	}

	w := &Worker{}
	_, err := w.resolveCompiledRenderPlanAssets(context.Background(), "job-non-https", payload)
	if err == nil || !strings.Contains(err.Error(), "non-HTTPS direct source") {
		t.Fatalf("error = %v, want fail-closed non-HTTPS direct source", err)
	}
}
