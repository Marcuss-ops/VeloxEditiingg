package store

import (
	"context"
	"strings"
	"testing"
)

func TestSQLiteAssetRepository_InsertWithMediaMetadataIsAtomic(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/verified-assets.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	repo := NewSQLiteAssetRepository(s)
	ctx := context.Background()
	metadata := MediaMetadataRecord{
		AssetID:               "audio-ok",
		Container:             "mov",
		DurationMs:            1000,
		AudioCodec:            "aac",
		AudioSampleRate:       48000,
		AudioChannels:         2,
		MetadataVerifiedAt:    "2026-08-12T00:00:00Z",
		MetadataSchemaVersion: 1,
	}
	asset := AssetRecord{
		AssetID:   "audio-ok",
		Kind:      "final_audio",
		Status:    "READY",
		SHA256:    strings.Repeat("a", 64),
		MimeType:  "audio/mp4",
		SizeBytes: 123, StorageProvider: "local",
		StorageKey: "/tmp/audio-ok.m4a",
		VerifiedAt: "2026-08-12T00:00:00Z",
	}
	if err := repo.InsertWithMediaMetadata(ctx, asset, metadata); err != nil {
		t.Fatalf("successful InsertWithMediaMetadata: %v", err)
	}
	if got, err := repo.GetByID(ctx, asset.AssetID); err != nil || got == nil || got.Status != "READY" || got.VerifiedAt == "" {
		t.Fatalf("asset after successful insert = %#v, err=%v", got, err)
	}
	if got, err := repo.GetMediaMetadata(ctx, asset.AssetID); err != nil || got == nil || !got.Verified() {
		t.Fatalf("metadata after successful insert = %#v, err=%v", got, err)
	}

	if _, err := s.DB().ExecContext(ctx, `
CREATE TRIGGER fail_verified_metadata
BEFORE INSERT ON asset_media_metadata
BEGIN
  SELECT RAISE(ABORT, 'forced metadata failure');
END;`); err != nil {
		t.Fatalf("create metadata trigger: %v", err)
	}
	failedAsset := asset
	failedAsset.AssetID = "audio-rollback"
	failedAsset.SHA256 = strings.Repeat("b", 64)
	failedMetadata := metadata
	failedMetadata.AssetID = failedAsset.AssetID
	if err := repo.InsertWithMediaMetadata(ctx, failedAsset, failedMetadata); err == nil {
		t.Fatal("InsertWithMediaMetadata(triggered) = nil, want rollback error")
	}
	if got, err := repo.GetByID(ctx, failedAsset.AssetID); err != nil || got != nil {
		t.Fatalf("asset after metadata failure = %#v, err=%v; asset insert must roll back", got, err)
	}
	if got, err := repo.GetMediaMetadata(ctx, failedAsset.AssetID); err != nil || got != nil {
		t.Fatalf("metadata after metadata failure = %#v, err=%v; metadata insert must roll back", got, err)
	}
}

func TestRecordWorkerAssetMediaEvidenceRequiresKindSpecificFacts(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/worker-media-evidence.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	evidence := WorkerAssetMediaEvidence{
		AssetID: "worker-audio", WorkerID: "worker-57", SHA256: strings.Repeat("b", 64), SizeBytes: 4096,
		Kind: "audio", DurationUS: 3_000_000, Format: "mov,mp4,m4a", AudioCodec: "aac", HasAudio: true,
		AudioSampleRateHz: 48000, AudioChannels: 2, AudioTrackCount: 1,
		MetadataVerified: true, MetadataJSON: `{"audio_codec":"aac","duration_us":3000000}`,
	}
	if err := s.RecordWorkerAssetMediaEvidence(ctx, evidence); err != nil {
		t.Fatal(err)
	}
	identity, found, err := s.LookupAssetIdentity(ctx, evidence.AssetID)
	if err != nil || !found {
		t.Fatalf("identity found=%v err=%v", found, err)
	}
	if !identity.MediaMetadataVerified || identity.VerificationStatus != "MEDIA_VERIFIED" || identity.DurationUS != evidence.DurationUS || identity.AssetRevision != evidence.SHA256 || identity.AudioSampleRateHz != 48000 || identity.AudioChannels != 2 || identity.AudioTrackCount != 1 {
		t.Fatalf("persisted evidence = %+v", identity)
	}
	evidence.HasAudio = false
	evidence.SHA256 = strings.Repeat("c", 64)
	if err := s.RecordWorkerAssetMediaEvidence(ctx, evidence); err != nil {
		t.Fatal(err)
	}
	identity, found, err = s.LookupAssetIdentity(ctx, evidence.AssetID)
	if err != nil || !found {
		t.Fatalf("identity after replacement found=%v err=%v", found, err)
	}
	if identity.MediaMetadataVerified || identity.VerificationStatus != "MEDIA_REJECTED" || identity.SHA256 != evidence.SHA256 {
		t.Fatalf("replacement retained stale media evidence: %+v", identity)
	}

	// An audio asset whose sample rate/channel/track facts are unknown can never
	// be promoted to MEDIA_VERIFIED: zero means unknown, not 48 kHz stereo.
	withoutAudioFacts := evidence
	withoutAudioFacts.SHA256 = strings.Repeat("e", 64)
	withoutAudioFacts.HasAudio = true
	withoutAudioFacts.AudioSampleRateHz, withoutAudioFacts.AudioChannels, withoutAudioFacts.AudioTrackCount = 0, 0, 0
	if err := s.RecordWorkerAssetMediaEvidence(ctx, withoutAudioFacts); err != nil {
		t.Fatal(err)
	}
	identity, found, err = s.LookupAssetIdentity(ctx, withoutAudioFacts.AssetID)
	if err != nil || !found {
		t.Fatalf("identity after missing-facts write found=%v err=%v", found, err)
	}
	if identity.MediaMetadataVerified || identity.VerificationStatus != "IDENTITY_ONLY" || identity.AudioSampleRateHz != 0 || identity.AudioChannels != 0 || identity.AudioTrackCount != 0 {
		t.Fatalf("audio evidence without measured facts = %+v", identity)
	}
}

func TestRecordWorkerAssetMediaEvidenceRejectedProbeCannotBePromoted(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/worker-media-rejected.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	e := WorkerAssetMediaEvidence{
		AssetID: "rejected-video", WorkerID: "worker-57", SHA256: strings.Repeat("d", 64), SizeBytes: 8192,
		Kind: "video", DurationUS: 5_000_000, Format: "mov,mp4,m4a", Codec: "h264", Width: 1920, Height: 1080,
		HasVideo: true, MetadataVerified: true, ProbeStatus: "REJECTED",
	}
	if err := s.RecordWorkerAssetMediaEvidence(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	got, found, err := s.LookupAssetIdentity(context.Background(), e.AssetID)
	if err != nil || !found {
		t.Fatalf("identity found=%v err=%v", found, err)
	}
	if got.VerificationStatus != "MEDIA_REJECTED" || got.MediaMetadataVerified {
		t.Fatalf("rejected probe was promoted: %+v", got)
	}
}

func verifiedVideoEvidence(assetID, sha string) WorkerAssetMediaEvidence {
	return WorkerAssetMediaEvidence{
		AssetID: assetID, WorkerID: "worker-57", SHA256: sha, SizeBytes: 8192,
		Kind: "video", DurationUS: 5_000_000, Format: "mov,mp4,m4a", Codec: "h264", Width: 1920, Height: 1080,
		HasVideo: true, MetadataVerified: true,
	}
}

// SG-42: a late IDENTITY_ONLY event (stale probe of a superseded binding)
// must not overwrite the current MEDIA_VERIFIED projection.
func TestRecordWorkerAssetMediaEvidenceLateEventCannotDowngradeVerified(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/worker-media-late.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	shaV2 := strings.Repeat("2", 64)
	if err := s.RecordWorkerAssetMediaEvidence(context.Background(), verifiedVideoEvidence("asset-a", shaV2)); err != nil {
		t.Fatal(err)
	}
	late := WorkerAssetMediaEvidence{
		AssetID: "asset-a", WorkerID: "worker-57", SHA256: strings.Repeat("1", 64), SizeBytes: 4096,
		Kind: "video",
	}
	if err := s.RecordWorkerAssetMediaEvidence(context.Background(), late); err != nil {
		t.Fatal(err)
	}
	got, found, err := s.LookupAssetIdentity(context.Background(), "asset-a")
	if err != nil || !found {
		t.Fatalf("identity found=%v err=%v", found, err)
	}
	if got.VerificationStatus != "MEDIA_VERIFIED" || !got.MediaMetadataVerified || got.SHA256 != shaV2 {
		t.Fatalf("late event downgraded verified projection: %+v", got)
	}
	// Same content, incomplete answer: still no declassification.
	incomplete := verifiedVideoEvidence("asset-a", shaV2)
	incomplete.MetadataVerified = false
	if err := s.RecordWorkerAssetMediaEvidence(context.Background(), incomplete); err != nil {
		t.Fatal(err)
	}
	got, _, err = s.LookupAssetIdentity(context.Background(), "asset-a")
	if err != nil {
		t.Fatal(err)
	}
	if got.VerificationStatus != "MEDIA_VERIFIED" || got.SHA256 != shaV2 {
		t.Fatalf("incomplete same-content event downgraded verified projection: %+v", got)
	}
}

// SG-42: an explicit REJECTED probe blocks reuse (downgrades verified),
// while a genuinely verified new binding replaces the old projection.
func TestRecordWorkerAssetMediaEvidenceExplicitRejectionAndRecertification(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/worker-media-recertify.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	shaV1 := strings.Repeat("3", 64)
	if err := s.RecordWorkerAssetMediaEvidence(context.Background(), verifiedVideoEvidence("asset-b", shaV1)); err != nil {
		t.Fatal(err)
	}
	rejected := verifiedVideoEvidence("asset-b", shaV1)
	rejected.ProbeStatus = "REJECTED"
	if err := s.RecordWorkerAssetMediaEvidence(context.Background(), rejected); err != nil {
		t.Fatal(err)
	}
	got, found, err := s.LookupAssetIdentity(context.Background(), "asset-b")
	if err != nil || !found {
		t.Fatalf("identity found=%v err=%v", found, err)
	}
	if got.VerificationStatus != "MEDIA_REJECTED" || got.MediaMetadataVerified {
		t.Fatalf("explicit rejection did not block reuse: %+v", got)
	}
	shaV2 := strings.Repeat("4", 64)
	if err := s.RecordWorkerAssetMediaEvidence(context.Background(), verifiedVideoEvidence("asset-b", shaV2)); err != nil {
		t.Fatal(err)
	}
	got, _, err = s.LookupAssetIdentity(context.Background(), "asset-b")
	if err != nil {
		t.Fatal(err)
	}
	if got.VerificationStatus != "MEDIA_VERIFIED" || got.SHA256 != shaV2 {
		t.Fatalf("verified new binding did not replace projection: %+v", got)
	}
}

func TestAssetSourceLookupUsesWindowSpecificCertificate(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/source-evidence.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	repo := NewSQLiteAssetRepository(s)
	ctx := context.Background()
	asset := AssetRecord{AssetID: "same-bytes", Kind: "video_segment", Status: "READY", SHA256: strings.Repeat("a", 64), MimeType: "video/mp4", SizeBytes: 100, StorageProvider: "local", StorageKey: "fragment.mp4", MetadataJSON: `{"producer":"original"}`}
	if err := repo.Insert(ctx, asset); err != nil {
		t.Fatal(err)
	}
	refs := []string{"prepared-window:first", "prepared-window:second", "external-source", "certified-video-source:source"}
	for i, ref := range refs {
		metadata := []string{`{"window_certificate":"first"}`, `{"window_certificate":"second"}`, `{"external":true}`, `{"source_certificate":"source"}`}[i]
		if err := repo.InsertSource(ctx, AssetSourceRecord{SourceID: ref, AssetID: asset.AssetID, SourceType: "worker_prepared", SourceReference: ref, MetadataJSON: metadata}); err != nil {
			t.Fatal(err)
		}
	}
	batch, err := repo.GetBySourceReferences(ctx, refs)
	if err != nil {
		t.Fatal(err)
	}
	for i, ref := range refs {
		want := []string{`{"window_certificate":"first"}`, `{"window_certificate":"second"}`, asset.MetadataJSON, `{"source_certificate":"source"}`}[i]
		single, err := repo.GetBySourceReference(ctx, ref)
		if err != nil || single == nil {
			t.Fatalf("single %s: %+v %v", ref, single, err)
		}
		if single.MetadataJSON != want || batch[ref] == nil || batch[ref].MetadataJSON != want {
			t.Fatalf("reference %s has wrong evidence: single=%+v batch=%+v", ref, single, batch[ref])
		}
	}
}

func TestSourceCertificateLookupPrefersNanosecondPrecisionUpgrade(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/source-certificate-upgrade.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	repo := NewSQLiteAssetRepository(s)
	ctx := context.Background()
	asset := AssetRecord{AssetID: "certified-source", Kind: "video_segment", Status: "READY", SHA256: strings.Repeat("a", 64), MimeType: "video/mp4", SizeBytes: 100, StorageProvider: "local", StorageKey: "fragment.mp4"}
	if err := repo.Insert(ctx, asset); err != nil {
		t.Fatal(err)
	}
	reference := "certified-video-source:" + asset.SHA256 + ":video-window-preparer.v2"
	for _, source := range []AssetSourceRecord{
		{SourceID: "z-old-source-proof", AssetID: asset.AssetID, SourceType: "video.source.certificate.v1", SourceReference: reference, MetadataJSON: `{"chunks":null}`, CreatedAt: "2026-11-26T10:00:00Z"},
		{SourceID: "a-upgraded-source-proof", AssetID: asset.AssetID, SourceType: "video.source.certificate.v1", SourceReference: reference, MetadataJSON: `{"chunks":{"chunk_size":1048576}}`, CreatedAt: "2026-11-26T10:00:00.000000001Z"},
	} {
		if err := repo.InsertSource(ctx, source); err != nil {
			t.Fatal(err)
		}
	}
	got, err := repo.GetBySourceReference(ctx, reference)
	if err != nil || got == nil || got.MetadataJSON != `{"chunks":{"chunk_size":1048576}}` {
		t.Fatalf("single lookup returned %#v err=%v; want nanosecond proof upgrade", got, err)
	}
	batch, err := repo.GetBySourceReferences(ctx, []string{reference})
	if err != nil || batch[reference] == nil || batch[reference].MetadataJSON != got.MetadataJSON {
		t.Fatalf("batch lookup = %#v err=%v; single=%#v", batch[reference], err, got)
	}
}

func TestVideoSourceCertificateRegistryNeedsNoAssetBlob(t *testing.T) {
	s, err := NewSQLiteStore(t.TempDir() + "/source-certificate-registry.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	repo := NewSQLiteAssetRepository(s)
	ctx := context.Background()
	reference := "certified-video-source:" + strings.Repeat("a", 64) + ":profile-r1"
	first := `{"sha256":"` + strings.Repeat("a", 64) + `","chunks":null}`
	if err := repo.PutVideoSourceCertificate(ctx, reference, strings.Repeat("a", 64), 1234, "profile-r1", first, "2026-11-26T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	got, err := repo.GetVideoSourceCertificates(ctx, []string{reference})
	if err != nil || got[reference] != first {
		t.Fatalf("independent source certificate lookup = %#v, err=%v", got, err)
	}
	upgraded := `{"sha256":"` + strings.Repeat("a", 64) + `","chunks":{"chunk_size":1048576}}`
	if replaced, err := repo.ReplaceVideoSourceCertificate(ctx, reference, first, upgraded); err != nil || !replaced {
		t.Fatalf("compare-and-swap evidence upgrade = %v, err=%v", replaced, err)
	}
	if replaced, err := repo.ReplaceVideoSourceCertificate(ctx, reference, first, `{"conflict":true}`); err != nil || replaced {
		t.Fatalf("stale evidence writer replaced current row: replaced=%v err=%v", replaced, err)
	}
	got, err = repo.GetVideoSourceCertificates(ctx, []string{reference})
	if err != nil || got[reference] != upgraded {
		t.Fatalf("certificate after stale writer = %#v, err=%v", got, err)
	}
	var assetCount int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM assets`).Scan(&assetCount); err != nil || assetCount != 0 {
		t.Fatalf("certificate registration created asset rows: count=%d err=%v", assetCount, err)
	}
}
