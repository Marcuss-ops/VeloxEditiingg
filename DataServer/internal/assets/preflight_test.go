package assets

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"velox-server/internal/platform/clock"
)

type externalSourceRepository struct {
	*metadataProbeRepo
	sources map[string][]AssetSourceRecord
}

type workerEvidenceAssetRepository struct {
	*rewriteAssetRepository
	sha                string
	size               int64
	verified           bool
	inProgress         bool
	mediaVerified      bool
	mediaKind          string
	durationUS         int64
	verificationStatus string
	audioRate          int
	audioChannels      int
	audioTracks        int
}

func (r *workerEvidenceAssetRepository) LookupWorkerAssetAdmissionEvidence(ctx context.Context, assetID string) (string, int64, bool, bool, bool, string, int64, string, error) {
	sha, size, verified, inProgress, mediaVerified, kind, duration, status, _, _, _, err := r.LookupWorkerAssetAdmissionEvidenceV2(ctx, assetID)
	return sha, size, verified, inProgress, mediaVerified, kind, duration, status, err
}

func (r *workerEvidenceAssetRepository) LookupWorkerAssetAdmissionEvidenceV2(context.Context, string) (string, int64, bool, bool, bool, string, int64, string, int, int, int, error) {
	return r.sha, r.size, r.verified, r.inProgress, r.mediaVerified, r.mediaKind, r.durationUS, r.verificationStatus, r.audioRate, r.audioChannels, r.audioTracks, nil
}

func TestAdmissionPreflightSeparatesWorkerIdentityFromMediaVerification(t *testing.T) {
	digest := strings.Repeat("a", 64)
	repo := &workerEvidenceAssetRepository{rewriteAssetRepository: &rewriteAssetRepository{}, sha: digest, size: 4096, verified: true}
	service := NewAssetService(repo, preflightBlobStore{root: t.TempDir()}, nil, nil)
	report, err := service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "PENDING_VERIFICATION" || got.Issue != "worker_media_metadata_unverified" {
		t.Fatalf("worker audio admission = %#v, want pending media verification", got)
	}
	// Media verified but sample rate/channels/track unknown: still pending, never
	// assumed 48 kHz stereo.
	repo.mediaVerified, repo.mediaKind, repo.durationUS = true, "audio", 2_500_000
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "PENDING_VERIFICATION" || got.Issue != "worker_audio_facts_missing" {
		t.Fatalf("audio without measured facts = %#v, want pending audio facts", got)
	}

	repo.audioRate, repo.audioChannels, repo.audioTracks = 48000, 2, 1
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "READY_WORKER" || got.MediaDurationUS != repo.durationUS {
		t.Fatalf("verified worker audio = %#v, want READY_WORKER with verified duration", got)
	}

	// A measured profile that contradicts the plan profile is terminal.
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio", RequiredAudioSampleRateHz: 44100, RequiredAudioChannels: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "REJECTED" || got.Issue != "audio_profile_incompatible" {
		t.Fatalf("incompatible audio profile = %#v, want REJECTED audio_profile_incompatible", got)
	}
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio", RequiredAudioSampleRateHz: 48000, RequiredAudioChannels: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "READY_WORKER" {
		t.Fatalf("matching audio profile = %#v, want READY_WORKER", got)
	}

	// An ambiguous multi-track audio asset is terminal until the plan names
	// the editorial track.
	repo.audioTracks = 2
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "REJECTED" || got.Issue != "audio_track_ambiguous" {
		t.Fatalf("ambiguous audio tracks = %#v, want REJECTED audio_track_ambiguous", got)
	}
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio", AudioTrackSelected: true}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "READY_WORKER" {
		t.Fatalf("track-selected multi-track audio = %#v, want READY_WORKER", got)
	}

	// 0 = unknown (evidence written before audio_track_count existed): not
	// ambiguity, and never an assumption — rate/channels still gate it.
	repo.audioTracks = 0
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "READY_WORKER" {
		t.Fatalf("legacy unknown track count = %#v, want READY_WORKER (unknown is not ambiguity)", got)
	}
	repo.audioTracks, repo.audioRate, repo.audioChannels = 0, 0, 0
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "PENDING_VERIFICATION" || got.Issue != "worker_audio_facts_missing" {
		t.Fatalf("unknown rate/channels = %#v, want PENDING worker_audio_facts_missing", got)
	}
	repo.audioTracks = 1
	repo.audioRate, repo.audioChannels = 48000, 2
	repo.verificationStatus = "MEDIA_REJECTED"
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-audio", SHA256: digest, SizeBytes: 4096, Kind: "audio"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "REJECTED" || got.Issue != "worker_media_invalid" {
		t.Fatalf("invalid worker media = %#v", got)
	}
	repo.verified, repo.inProgress = false, true
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "runtime-generic", Kind: "runtime"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := report.Items[0]; got.State != "PENDING_VERIFICATION" || got.Issue != "worker_asset_transfer_in_progress" {
		t.Fatalf("active worker transfer = %#v, want pending", got)
	}
}

func (r *externalSourceRepository) ListSources(_ context.Context, assetID string) ([]AssetSourceRecord, error) {
	return append([]AssetSourceRecord(nil), r.sources[assetID]...), nil
}

type staticResolver struct{}

type staticReadCloser struct{ *strings.Reader }

func (staticReadCloser) Close() error { return nil }

func (staticResolver) Scheme() string   { return "drive" }
func (staticResolver) ServerOnly() bool { return false }
func (staticResolver) Open(context.Context, string) (*Source, error) {
	return &Source{Reader: staticReadCloser{strings.NewReader("drive-bytes")}, SourceType: "drive"}, nil
}

type preflightBlobStore struct {
	root string
}

func (b preflightBlobStore) StagingPath(string, string, string) (string, error) { return "", nil }
func (b preflightBlobStore) OpenStagedWrite(string) (*os.File, error)           { return nil, nil }
func (b preflightBlobStore) PromoteToFinal(string, string) (string, error)      { return "", nil }
func (b preflightBlobStore) RemoveStaging(string) error                         { return nil }
func (b preflightBlobStore) FinalPath(_, _, _ string) string                    { return "" }
func (b preflightBlobStore) FinalDir() string                                   { return b.root }
func (b preflightBlobStore) ReadFinal(storageKey string) (*os.File, error) {
	return os.Open(filepath.Join(b.root, storageKey))
}

func TestAssetServicePreflightVerifiesMetadataAndFinalBlob(t *testing.T) {
	content := []byte("verified asset bytes")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "asset.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	service := NewAssetService(&rewriteAssetRepository{assets: map[string]*AssetRecord{
		"asset-1": {
			AssetID: "asset-1", Status: AssetStatusReady, SHA256: digest,
			SizeBytes: int64(len(content)), StorageKey: "asset.bin",
		},
	}}, preflightBlobStore{root: root}, nil, nil)

	report, err := service.Preflight(context.Background(), []AssetPreflightRequirement{{
		AssetID: "asset-1", SHA256: digest, SizeBytes: int64(len(content)),
	}})
	if err != nil {
		t.Fatalf("Preflight: %v", err)
	}
	if report.Requested != 1 || report.MetadataAvailable != 1 || report.BlobResolvable != 1 || report.SHA256Valid != 1 || report.SizeValid != 1 {
		t.Fatalf("report = %#v, want one fully verified asset", report)
	}
	if report.Items[0].Issue != "" {
		t.Fatalf("item issue = %q, want empty", report.Items[0].Issue)
	}
}

func TestAdmissionPreflightChecksRegistryAndBlobMetadataWithoutHashing(t *testing.T) {
	content := []byte("verified image bytes")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "asset.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	service := NewAssetService(&rewriteAssetRepository{assets: map[string]*AssetRecord{
		"asset-1": {AssetID: "asset-1", Status: AssetStatusReady, SHA256: digest, SizeBytes: int64(len(content)), StorageKey: "asset.bin", VerifiedAt: "verified"},
	}}, preflightBlobStore{root: root}, nil, nil)
	report, err := service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "asset-1", SHA256: digest, SizeBytes: int64(len(content)), Kind: "image"}})
	if err != nil || len(report.Items) != 1 || report.Items[0].State != "READY_LOCAL" {
		t.Fatalf("admission report=%+v err=%v", report, err)
	}

	if err := os.WriteFile(filepath.Join(root, "asset.bin"), []byte("changed-size"), 0o644); err != nil {
		t.Fatal(err)
	}
	report, err = service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "asset-1", SHA256: digest, SizeBytes: int64(len(content)), Kind: "image"}})
	if err != nil || len(report.Items) != 1 || report.Items[0].Issue != "asset_blob_corrupt" {
		t.Fatalf("corrupt blob admission report=%+v err=%v", report, err)
	}
}

func TestAdmissionPreflightDoesNotUseExternalFallbackForCorruptLocalBlob(t *testing.T) {
	content := []byte("expected local bytes")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "asset.bin"), []byte("corrupt size"), 0o644); err != nil {
		t.Fatal(err)
	}
	repo := &externalSourceRepository{
		metadataProbeRepo: newMetadataProbeRepo(map[string]*AssetRecord{
			"asset-1": {AssetID: "asset-1", Status: AssetStatusReady, SHA256: digest, SizeBytes: int64(len(content)), StorageKey: "asset.bin", VerifiedAt: "verified"},
		}),
		sources: map[string][]AssetSourceRecord{"asset-1": {{AssetID: "asset-1", SourceReference: "https://drive.google.com/file/d/source/view"}}},
	}
	service := &AssetService{repo: repo, blobStore: preflightBlobStore{root: root}, registry: NewResolverRegistry(staticResolver{})}
	report, err := service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "asset-1", SHA256: digest, SizeBytes: int64(len(content)), Kind: "image"}})
	if err != nil || len(report.Items) != 1 || report.Items[0].Issue != "asset_blob_corrupt" {
		t.Fatalf("corrupt local blob was masked by external fallback: report=%+v err=%v", report, err)
	}
}

func TestAdmissionPreflightReturnsVerifiedMediaDuration(t *testing.T) {
	content := []byte("media bytes")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "asset.mp4"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	repo := newMetadataProbeRepo(map[string]*AssetRecord{
		"media-1": {AssetID: "media-1", Status: AssetStatusReady, MimeType: "video/mp4", SHA256: digest, SizeBytes: int64(len(content)), StorageKey: "asset.mp4", VerifiedAt: "verified"},
	})
	repo.metadata["media-1"] = MediaMetadataRecord{AssetID: "media-1", Container: "mp4", DurationMs: 12000, VideoCodec: "h264", MetadataVerifiedAt: "verified", MetadataSchemaVersion: MediaMetadataSchemaVersion}
	service := NewAssetService(repo, preflightBlobStore{root: root}, nil, nil)
	report, err := service.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "media-1", SHA256: digest, SizeBytes: int64(len(content)), Kind: "video"}})
	if err != nil || len(report.Items) != 1 || report.Items[0].MediaDurationUS != 12_000_000 {
		t.Fatalf("verified duration report=%+v err=%v", report, err)
	}
}

func TestAssetServicePreflightAcceptsRegisteredExternalSourceWithoutLocalBlob(t *testing.T) {
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("drive-bytes")))
	repo := &externalSourceRepository{
		metadataProbeRepo: newMetadataProbeRepo(map[string]*AssetRecord{
			"drive-asset": {
				AssetID: "drive-asset", Status: AssetStatusReady, MimeType: "video/mp4",
				SHA256: digest, SizeBytes: 11,
			},
		}),
		sources: map[string][]AssetSourceRecord{
			"drive-asset": {{
				AssetID: "drive-asset", SourceType: "drive_public",
				SourceReference: "https://drive.google.com/file/d/drive-file-123/view",
			}}},
	}
	service := &AssetService{
		repo: repo, blobStore: nil,
		registry:      NewResolverRegistry(staticResolver{}),
		mediaMetadata: newMediaMetadataResolverForTest(&recordingVideoRunner{}),
	}
	// A verified registry row is required for media assets, but no local file
	// is required when the source reference is resolvable at execution time.
	repo.metadata = map[string]MediaMetadataRecord{
		"drive-asset": {AssetID: "drive-asset", Container: "mp4", VideoCodec: "h264", MetadataVerifiedAt: "2026-08-12T00:00:00Z", MetadataSchemaVersion: MediaMetadataSchemaVersion},
	}
	report, err := service.Preflight(context.Background(), []AssetPreflightRequirement{{AssetID: "drive-asset"}})
	if err != nil {
		t.Fatalf("Preflight: %v", err)
	}
	item := report.Items[0]
	if !item.Metadata || !item.MediaMetadata || !item.BlobResolvable || item.Issue != "" {
		t.Fatalf("item = %+v, want external source accepted without local blob", item)
	}
}

func TestAssetServiceResolveExternalSourceUsesRegisteredReference(t *testing.T) {
	repo := &externalSourceRepository{
		metadataProbeRepo: newMetadataProbeRepo(map[string]*AssetRecord{
			"drive-asset": {
				AssetID: "drive-asset", Status: AssetStatusReady,
				SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("drive-bytes"))), SizeBytes: 11,
			},
		}),
		sources: map[string][]AssetSourceRecord{
			"drive-asset": {{AssetID: "drive-asset", SourceReference: "https://drive.google.com/file/d/drive-file-123/view"}},
		},
	}
	service := &AssetService{repo: repo, registry: NewResolverRegistry(staticResolver{})}
	source, err := service.ResolveExternalSource(context.Background(), "drive-asset")
	if err != nil {
		t.Fatalf("ResolveExternalSource: %v", err)
	}
	defer source.Reader.Close()
	body, err := io.ReadAll(source.Reader)
	if err != nil || string(body) != "drive-bytes" {
		t.Fatalf("resolved body = %q, err=%v", body, err)
	}
}

func TestAssetServiceResolveDeferredDriveSourceUsesDriveResolver(t *testing.T) {
	service := &AssetService{registry: NewResolverRegistry(staticResolver{})}
	source, err := service.ResolveDeferredDriveSource(context.Background(), "drive-file-123456")
	if err != nil {
		t.Fatalf("ResolveDeferredDriveSource: %v", err)
	}
	defer source.Reader.Close()
	body, err := io.ReadAll(source.Reader)
	if err != nil || string(body) != "drive-bytes" {
		t.Fatalf("resolved body = %q, err=%v", body, err)
	}
}

// writePreflightBlob writes a deterministic blob into the preflight blob
// store root and returns its content + SHA-256 digest for asset fixtures.
func writePreflightBlob(t *testing.T, root, name string, content []byte) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, name), content, 0o644); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(content))
}

// TestAssetServicePreflight_MediaAssetWithVerifiedMetadataPasses pins the
// Fase C2 registry-hit path: a media asset with a verified asset_media_metadata
// row passes the gate WITHOUT spawning ffprobe.
func TestAssetServicePreflight_MediaAssetWithVerifiedMetadataPasses(t *testing.T) {
	root := t.TempDir()
	content := []byte("media asset bytes")
	digest := writePreflightBlob(t, root, "asset.mp4", content)
	repo := newMetadataProbeRepo(map[string]*AssetRecord{
		"media-1": {AssetID: "media-1", Status: AssetStatusReady, MimeType: "video/mp4", SHA256: digest, SizeBytes: int64(len(content)), StorageKey: "asset.mp4"},
	})
	repo.metadata["media-1"] = MediaMetadataRecord{
		AssetID: "media-1", Container: "mp4", DurationMs: 5000, VideoCodec: "h264",
		MetadataVerifiedAt: "2026-08-11T00:00:00Z", MetadataSchemaVersion: MediaMetadataSchemaVersion,
	}
	runner := &recordingVideoRunner{}
	service := &AssetService{
		repo: repo, blobStore: preflightBlobStore{root: root},
		clock: clock.System{}, mediaMetadata: newMediaMetadataResolverForTest(runner),
	}

	report, err := service.Preflight(context.Background(), []AssetPreflightRequirement{{AssetID: "media-1"}})
	if err != nil {
		t.Fatalf("Preflight: %v", err)
	}
	if report.MediaMetadataAvailable != 1 || !report.Items[0].MediaMetadata {
		t.Fatalf("report = %#v, want MediaMetadata=true for verified media asset", report)
	}
	if report.Items[0].Issue != "" {
		t.Fatalf("issue = %q, want empty", report.Items[0].Issue)
	}
	if len(runner.commands) != 0 {
		t.Fatalf("verified registry row must NOT spawn ffprobe, got %d commands", len(runner.commands))
	}
}

// TestAssetServicePreflight_MediaAssetWithoutRowProbesOnceAndPersists pins the
// Fase C2 canonical verifier path: a media asset without a verified row is
// probed ONCE through the single MediaMetadataResolver, the result persisted,
// and the gate passes.
func TestAssetServicePreflight_MediaAssetWithoutRowProbesOnceAndPersists(t *testing.T) {
	root := t.TempDir()
	content := []byte("media asset bytes")
	digest := writePreflightBlob(t, root, "asset.mp4", content)
	repo := newMetadataProbeRepo(map[string]*AssetRecord{
		"media-1": {AssetID: "media-1", Status: AssetStatusReady, MimeType: "video/mp4", SHA256: digest, SizeBytes: int64(len(content)), StorageKey: "asset.mp4"},
	})
	runner := &recordingVideoRunner{probeOutput: mediaProbeJSON(t, mediaProbeDocument{
		Streams: []mediaProbeStream{{CodecType: "video", CodecName: "h264", Width: 1920, Height: 1080, FrameRate: "30/1", TimeBase: "1/90000", PixelFormat: "yuv420p", Duration: 10}},
		Format:  mediaProbeFormat{FormatName: "mp4", Duration: 10},
	})}
	service := &AssetService{
		repo: repo, blobStore: preflightBlobStore{root: root},
		clock: clock.System{}, mediaMetadata: newMediaMetadataResolverForTest(runner),
	}

	report, err := service.Preflight(context.Background(), []AssetPreflightRequirement{{AssetID: "media-1"}})
	if err != nil {
		t.Fatalf("Preflight: %v", err)
	}
	if report.MediaMetadataAvailable != 1 || !report.Items[0].MediaMetadata {
		t.Fatalf("report = %#v, want MediaMetadata=true after one-time probe", report)
	}
	if persisted := repo.metadata["media-1"]; !persisted.Verified() {
		t.Fatalf("one-time probe must persist a verified row, got %+v", persisted)
	}
	if len(runner.commands) != 1 {
		t.Fatalf("probe commands = %d, want exactly 1", len(runner.commands))
	}
}

// TestAssetServicePreflight_UnverifiableMediaAssetFailsClosed pins the Fase C2
// fail-closed semantics: a media asset whose canonical probe fails is flagged
// media_metadata_unavailable and NEVER invents metadata.
func TestAssetServicePreflight_UnverifiableMediaAssetFailsClosed(t *testing.T) {
	root := t.TempDir()
	content := []byte("media asset bytes")
	digest := writePreflightBlob(t, root, "asset.mp4", content)
	repo := newMetadataProbeRepo(map[string]*AssetRecord{
		"media-1": {AssetID: "media-1", Status: AssetStatusReady, MimeType: "video/mp4", SHA256: digest, SizeBytes: int64(len(content)), StorageKey: "asset.mp4"},
	})
	service := &AssetService{
		repo: repo, blobStore: preflightBlobStore{root: root},
		clock: clock.System{}, mediaMetadata: newMediaMetadataResolverForTest(&failingMediaRunner{err: errors.New("ffprobe boom")}),
	}

	report, err := service.Preflight(context.Background(), []AssetPreflightRequirement{{AssetID: "media-1"}})
	if err != nil {
		t.Fatalf("Preflight must report, not error: %v", err)
	}
	if report.MediaMetadataAvailable != 0 || report.Items[0].MediaMetadata {
		t.Fatalf("report = %#v, want MediaMetadata=false for unverifiable media asset", report)
	}
	if report.Items[0].Issue != "media_metadata_unavailable" {
		t.Fatalf("issue = %q, want media_metadata_unavailable", report.Items[0].Issue)
	}
	if _, ok := repo.metadata["media-1"]; ok {
		t.Fatal("failed probe must not invent a metadata row")
	}
}

// TestAssetServicePreflight_NonMediaAssetPassesWithoutProbe pins the N/A
// semantics: non-media assets never trigger the media gate and never probe.
func TestAssetServicePreflight_NonMediaAssetPassesWithoutProbe(t *testing.T) {
	root := t.TempDir()
	content := []byte("font bytes")
	digest := writePreflightBlob(t, root, "font.ttf", content)
	repo := newMetadataProbeRepo(map[string]*AssetRecord{
		"font-1": {AssetID: "font-1", Status: AssetStatusReady, MimeType: "font/ttf", SHA256: digest, SizeBytes: int64(len(content)), StorageKey: "font.ttf"},
	})
	runner := &recordingVideoRunner{}
	service := &AssetService{
		repo: repo, blobStore: preflightBlobStore{root: root},
		clock: clock.System{}, mediaMetadata: newMediaMetadataResolverForTest(runner),
	}

	report, err := service.Preflight(context.Background(), []AssetPreflightRequirement{{AssetID: "font-1"}})
	if err != nil {
		t.Fatalf("Preflight: %v", err)
	}
	if report.MediaMetadataAvailable != 1 || !report.Items[0].MediaMetadata {
		t.Fatalf("report = %#v, want MediaMetadata N/A true for non-media asset", report)
	}
	if len(runner.commands) != 0 {
		t.Fatalf("non-media asset must not probe, got %d commands", len(runner.commands))
	}
}

func TestAssetServicePreflightRejectsMissingAndCorruptBlobs(t *testing.T) {
	content := []byte("verified asset bytes")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "corrupt.bin"), []byte("wrong"), 0o644); err != nil {
		t.Fatal(err)
	}
	service := NewAssetService(&rewriteAssetRepository{assets: map[string]*AssetRecord{
		"corrupt": {AssetID: "corrupt", Status: AssetStatusReady, SHA256: digest, SizeBytes: int64(len(content)), StorageKey: "corrupt.bin"},
		"missing": {AssetID: "missing", Status: AssetStatusReady, SHA256: digest, SizeBytes: int64(len(content)), StorageKey: "missing.bin"},
	}}, preflightBlobStore{root: root}, nil, nil)

	report, err := service.Preflight(context.Background(), []AssetPreflightRequirement{{AssetID: "corrupt"}, {AssetID: "missing"}})
	if err != nil {
		t.Fatalf("Preflight: %v", err)
	}
	if report.BlobResolvable != 0 {
		t.Fatalf("BlobResolvable = %d, want 0", report.BlobResolvable)
	}
	if report.Items[0].Issue != "blob_size_mismatch" && report.Items[0].Issue != "blob_sha256_mismatch" {
		t.Fatalf("corrupt issue = %q", report.Items[0].Issue)
	}
	if report.Items[1].Issue != "blob_unresolvable" {
		t.Fatalf("missing issue = %q, want blob_unresolvable", report.Items[1].Issue)
	}
}
