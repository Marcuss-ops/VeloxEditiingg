package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"velox-shared/assetref"
	"velox-shared/contract"
	"velox-worker-agent/internal/downloader"
	"velox-worker-agent/pkg/config"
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

func TestVideoSourceCertificationUsesSignedObjectstoreURIWithoutMasterBridgeFallback(t *testing.T) {
	content := []byte("producer-signed-objectstore-source")
	digest := sha256.Sum256(content)
	sha := hex.EncodeToString(digest[:])
	objectURI := "https://77.93.152.122/objects/" + sha + "?sig=opaque"
	transferPath := filepath.Join(t.TempDir(), "object.mp4")
	if err := os.WriteFile(transferPath, content, 0o600); err != nil {
		t.Fatalf("write transfer fixture: %v", err)
	}
	var observed downloader.DownloadRequest
	manager := downloader.NewManager(downloader.Config{Concurrency: 1}, downloader.TransfererFunc(func(_ context.Context, _ context.Context, req downloader.DownloadRequest, check bool, _ func(int64)) (downloader.CacheCheckResult, downloader.TransferResult, error) {
		if check {
			return downloader.CacheCheckResult{}, downloader.TransferResult{}, nil
		}
		observed = req
		return downloader.CacheCheckResult{}, downloader.TransferResult{
			LocalPath: transferPath, Bytes: int64(len(content)), SHA256: assetref.ContentHash(sha), HTTPStatus: 200,
		}, nil
	}))
	t.Cleanup(manager.Close)
	w := &Worker{
		config:        &config.WorkerConfig{WorkerID: "worker-source-cert", WorkDir: t.TempDir()},
		assetManager:  manager,
		cacheResolver: downloader.NewCacheResolver(manager, nil),
	}
	profile, err := contract.KnownCanonicalVideoProfileV1(contract.CanonicalVideoProfileIDV1)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := contract.VideoWindowPreparationRevision(profile, contract.CanonicalPreparationQualityPolicyDefault)
	if err != nil {
		t.Fatal(err)
	}
	request := contract.VideoSourceCertificationV1{
		Version:         contract.VideoSourceCertificationVersion,
		Source:          contract.AssetRefV2{AssetID: "objectstore-asset", Kind: "video", SHA256: sha, SizeBytes: int64(len(content))},
		OutputProfileID: profile.ProfileID, OutputProfileRevision: revision,
	}
	payload := map[string]interface{}{
		contract.VideoSourceCertificationPayloadKey: request,
		"runtime_assets": []map[string]interface{}{{
			"asset_id": request.Source.AssetID, "sha256": sha, "size_bytes": int64(len(content)), "source_uri": objectURI,
		}},
	}
	bindings, err := w.resolveVideoSourceCertificationSource(context.Background(), payload)
	if err != nil {
		t.Fatalf("resolve Objectstore source: %v", err)
	}
	if observed.Source != "worker_direct_source" || observed.SourceURI != objectURI {
		t.Fatalf("download request source=%q uri=%q, want direct signed Objectstore URI; request=%+v", observed.Source, observed.SourceURI, observed)
	}
	if len(bindings) != 1 || !bindings["objectstore-asset"].Verified {
		t.Fatalf("source certification bindings = %+v, want one verified binding", bindings)
	}
}
