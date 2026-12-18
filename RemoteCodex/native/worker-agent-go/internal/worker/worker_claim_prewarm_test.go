package worker

import (
	"encoding/json"
	"strings"
	"testing"

	"velox-shared/contract"
	pb "velox-shared/controltransport/pb"
	"velox-worker-agent/pkg/config"
)

func TestValidateAssetPrewarmItemChecksCertificationIdentity(t *testing.T) {
	profile := contract.CanonicalVideoProfileV1Default
	revision, err := contract.VideoWindowPreparationRevision(profile, contract.CanonicalPreparationQualityPolicyDefault)
	if err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("a", 64)
	request := contract.VideoSourceCertificationV1{
		Version:         contract.VideoSourceCertificationVersion,
		Source:          contract.AssetRefV2{AssetID: "drive-123", AssetKey: "drive-123", SourceKind: "drive", DriveFileID: "drive-123", SHA256: sha, SizeBytes: 1024, Kind: "video", MIME: "video/mp4"},
		OutputProfileID: profile.ProfileID, OutputProfileRevision: revision,
	}
	encoded, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	item := &pb.AssetPrewarmItem{Sha256: sha, DriveFileId: "drive-123", SizeBytes: 1024, Kind: "video", MimeType: "video/mp4", CertificationRequestJson: string(encoded)}
	if err := validateAssetPrewarmItem(item); err != nil {
		t.Fatalf("valid certification prewarm rejected: %v", err)
	}
	item.Sha256 = strings.Repeat("b", 64)
	if err := validateAssetPrewarmItem(item); err == nil {
		t.Fatal("mismatched content SHA accepted")
	}
}

func TestAssetPrewarmContextMarksSpeculativeDownloads(t *testing.T) {
	ctx := withAssetPrewarmContext(t.Context())
	if !assetPrewarmFromContext(ctx) {
		t.Fatal("prewarm context did not mark speculative download")
	}
	if assetPrewarmFromContext(t.Context()) {
		t.Fatal("ordinary task context marked speculative")
	}
	if !(assetPrewarmWorkers >= 1 && assetPrewarmWorkers <= 4) {
		t.Fatalf("speculative worker pool size=%d, want bounded 1..4", assetPrewarmWorkers)
	}
}

func TestAssetPrewarmRequestPoolsHaveBoundedAdmission(t *testing.T) {
	w := &Worker{}
	if !w.reserveAssetPrewarmPool() || !w.reserveAssetPrewarmPool() {
		t.Fatal("first two request pools should fit the bounded capacity")
	}
	if w.reserveAssetPrewarmPool() {
		t.Fatal("request pool admission exceeded the configured bound")
	}
	w.releaseAssetPrewarmPool()
	if !w.reserveAssetPrewarmPool() {
		t.Fatal("released capacity was not reusable")
	}
	w.releaseAssetPrewarmPool()
	w.releaseAssetPrewarmPool()
}

func TestAssetPrewarmConcurrencyUsesBoundedWorkerConfig(t *testing.T) {
	cases := []struct{ configured, want int }{{0, assetPrewarmWorkers}, {1, 1}, {4, 4}, {8, 8}, {12, 12}, {99, assetPrewarmMaxWorkers}}
	for _, tc := range cases {
		w := &Worker{config: &config.WorkerConfig{AssetPrewarmConcurrency: tc.configured}}
		if got := w.assetPrewarmConcurrency(); got != tc.want {
			t.Errorf("configured prewarm concurrency %d -> %d, want %d", tc.configured, got, tc.want)
		}
	}
}
