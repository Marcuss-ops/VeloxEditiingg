package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

// AssetIdentity is a worker-verified content identity indexed by its stable
// source asset ID. The locator remains the source; SHA-256 is the identity.
type AssetIdentity struct {
	SHA256                string
	SizeBytes             int64
	AssetRevision         string
	Kind                  string
	DurationUS            int64
	MediaMetadataJSON     string
	MediaMetadataVerified bool
	VerificationStatus    string
	AudioSampleRateHz     int
	AudioChannels         int
	AudioTrackCount       int
}

type WorkerAssetMediaEvidence struct {
	AssetID, WorkerID, SHA256, AssetRevision, Kind    string
	SizeBytes, DurationUS                             int64
	MetadataJSON, Format, Codec                       string
	AudioCodec                                        string
	AudioSampleRateHz, AudioChannels, AudioTrackCount int
	Width, Height                                     int
	HasAudio, HasVideo, MetadataVerified              bool
	ProbeStatus                                       string
}

// RecordAssetIdentity stores the identity reported after the worker has
// downloaded and verified a deferred source asset.
func (s *SQLiteStore) RecordAssetIdentity(ctx context.Context, assetID, workerID, sha256 string, sizeBytes int64) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("asset identity catalog: store is not initialized")
	}
	assetID, workerID, sha256 = strings.TrimSpace(assetID), strings.TrimSpace(workerID), strings.ToLower(strings.TrimSpace(sha256))
	if assetID == "" || workerID == "" || sizeBytes <= 0 || len(sha256) != 64 {
		return fmt.Errorf("asset identity catalog: incomplete identity")
	}
	if _, err := hex.DecodeString(sha256); err != nil {
		return fmt.Errorf("asset identity catalog: malformed SHA-256")
	}
	if _, err := s.db.ExecContext(ctx, `INSERT INTO asset_identity_catalog(asset_id,sha256,size_bytes,verified_at,worker_id)
VALUES(?,?,?,?,?) ON CONFLICT(asset_id) DO UPDATE SET sha256=excluded.sha256,size_bytes=excluded.size_bytes,verified_at=excluded.verified_at,worker_id=excluded.worker_id,asset_revision=excluded.sha256,kind='',duration_us=0,media_metadata_json='{}',media_metadata_verified=0,verification_status='IDENTITY_ONLY',audio_sample_rate_hz=0,audio_channels=0,audio_track_count=0`, assetID, sha256, sizeBytes, time.Now().UTC().Format(time.RFC3339Nano), workerID); err != nil {
		return fmt.Errorf("asset identity catalog: record %q: %w", assetID, err)
	}
	return nil
}

// RecordWorkerAssetMediaEvidence atomically persists content identity and
// worker-probed media facts. The Master derives the admission status from the
// media kind and required probe fields instead of trusting a status string.
func (s *SQLiteStore) RecordWorkerAssetMediaEvidence(ctx context.Context, e WorkerAssetMediaEvidence) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("asset identity catalog: store is not initialized")
	}
	e.AssetID, e.WorkerID = strings.TrimSpace(e.AssetID), strings.TrimSpace(e.WorkerID)
	e.SHA256, e.AssetRevision = strings.ToLower(strings.TrimSpace(e.SHA256)), strings.ToLower(strings.TrimSpace(e.AssetRevision))
	e.Kind = strings.ToLower(strings.TrimSpace(e.Kind))
	if e.Kind == "final_audio" {
		e.Kind = "audio"
	}
	if e.AssetID == "" || e.WorkerID == "" || e.SizeBytes <= 0 || len(e.SHA256) != 64 {
		return fmt.Errorf("asset identity catalog: incomplete worker media evidence")
	}
	if _, err := hex.DecodeString(e.SHA256); err != nil {
		return fmt.Errorf("asset identity catalog: malformed SHA-256")
	}
	if e.AssetRevision == "" {
		e.AssetRevision = e.SHA256
	}
	verified := e.MetadataVerified && strings.TrimSpace(e.Format) != ""
	audioFactsMissing := false
	switch e.Kind {
	case "audio", "final_audio":
		audioFactsMissing = e.AudioSampleRateHz <= 0 || e.AudioChannels <= 0 || e.AudioTrackCount <= 0
		verified = verified && e.DurationUS > 0 && e.HasAudio && strings.TrimSpace(e.AudioCodec) != "" && !audioFactsMissing
	case "video":
		verified = verified && e.DurationUS > 0 && e.HasVideo && strings.TrimSpace(e.Codec) != "" && e.Width > 0 && e.Height > 0
	case "image":
		verified = verified && e.Width > 0 && e.Height > 0
	default:
		verified = false
	}
	rejected := strings.EqualFold(strings.TrimSpace(e.ProbeStatus), "REJECTED")
	status := "IDENTITY_ONLY"
	if rejected || e.MetadataVerified && !verified && !audioFactsMissing {
		status = "MEDIA_REJECTED"
		verified = false
	} else if verified {
		status = "MEDIA_VERIFIED"
	}
	// SG-42: a late IDENTITY_ONLY event (no probe facts: a stale or
	// incomplete answer) must never declassify the current MEDIA_VERIFIED
	// projection nor renew its freshness timestamp. Events whose probe
	// actually ran still replace it: MEDIA_VERIFIED recertifies (also across
	// a genuine source change) and MEDIA_REJECTED — explicit rejection or
	// kind facts contradicting the verified flag — blocks reuse fail-closed.
	if _, err := s.db.ExecContext(ctx, `INSERT INTO asset_identity_catalog(asset_id,sha256,size_bytes,verified_at,worker_id,asset_revision,kind,duration_us,media_metadata_json,media_metadata_verified,verification_status,audio_sample_rate_hz,audio_channels,audio_track_count)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(asset_id) DO UPDATE SET sha256=excluded.sha256,size_bytes=excluded.size_bytes,verified_at=excluded.verified_at,worker_id=excluded.worker_id,asset_revision=excluded.asset_revision,kind=excluded.kind,duration_us=excluded.duration_us,media_metadata_json=excluded.media_metadata_json,media_metadata_verified=excluded.media_metadata_verified,verification_status=excluded.verification_status,audio_sample_rate_hz=excluded.audio_sample_rate_hz,audio_channels=excluded.audio_channels,audio_track_count=excluded.audio_track_count WHERE asset_identity_catalog.verification_status <> 'MEDIA_VERIFIED' OR excluded.verification_status <> 'IDENTITY_ONLY'`,
		e.AssetID, e.SHA256, e.SizeBytes, time.Now().UTC().Format(time.RFC3339Nano), e.WorkerID, e.AssetRevision, e.Kind, e.DurationUS, e.MetadataJSON, boolToSQLite(verified), status, e.AudioSampleRateHz, e.AudioChannels, e.AudioTrackCount); err != nil {
		return fmt.Errorf("asset identity catalog: record verified media %q: %w", e.AssetID, err)
	}
	return nil
}

// LookupAssetIdentity returns the latest worker-verified identity for a
// stable source asset ID. A missing catalog entry is not an error.
func (s *SQLiteStore) LookupAssetIdentity(ctx context.Context, assetID string) (AssetIdentity, bool, error) {
	if s == nil || s.db == nil {
		return AssetIdentity{}, false, fmt.Errorf("asset identity catalog: store is not initialized")
	}
	var identity AssetIdentity
	// Drive file IDs can be overwritten. Treat an identity as reusable only
	// for a short freshness window; older locators return to deferred
	// resolution instead of making stale integrity metadata authoritative.
	freshAfter := time.Now().UTC().Add(-24 * time.Hour).Format(time.RFC3339Nano)
	err := s.db.QueryRowContext(ctx, `SELECT sha256,size_bytes,asset_revision,kind,duration_us,media_metadata_json,media_metadata_verified,verification_status,audio_sample_rate_hz,audio_channels,audio_track_count FROM asset_identity_catalog WHERE asset_id=? AND julianday(verified_at) >= julianday(?)`, strings.TrimSpace(assetID), freshAfter).Scan(&identity.SHA256, &identity.SizeBytes, &identity.AssetRevision, &identity.Kind, &identity.DurationUS, &identity.MediaMetadataJSON, &identity.MediaMetadataVerified, &identity.VerificationStatus, &identity.AudioSampleRateHz, &identity.AudioChannels, &identity.AudioTrackCount)
	if err == sql.ErrNoRows {
		return AssetIdentity{}, false, nil
	}
	if err != nil {
		return AssetIdentity{}, false, err
	}
	return identity, true, nil
}

// LookupWorkerAssetAdmissionEvidence joins verified identity with the latest
// transfer state. Active transfer status is pending availability evidence,
// never proof that content or media metadata is valid.
func (r *SQLiteAssetRepository) LookupWorkerAssetAdmissionEvidence(ctx context.Context, assetID string) (string, int64, bool, bool, bool, string, int64, string, error) {
	sha, size, verified, inProgress, mediaVerified, kind, duration, status, _, _, _, err := r.LookupWorkerAssetAdmissionEvidenceV2(ctx, assetID)
	return sha, size, verified, inProgress, mediaVerified, kind, duration, status, err
}

func (r *SQLiteAssetRepository) LookupWorkerAssetAdmissionEvidenceV2(ctx context.Context, assetID string) (string, int64, bool, bool, bool, string, int64, string, int, int, int, error) {
	if r == nil || r.store == nil || r.store.db == nil {
		return "", 0, false, false, false, "", 0, "", 0, 0, 0, fmt.Errorf("worker asset admission: store is not initialized")
	}
	identity, verified, err := r.store.LookupAssetIdentity(ctx, assetID)
	if err != nil {
		return "", 0, false, false, false, "", 0, "", 0, 0, 0, err
	}
	var active int
	err = r.store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM worker_asset_downloads WHERE asset_id=? AND state IN ('QUEUED','CACHE_CHECK','DOWNLOADING','RETRY_WAIT','WAITING','READY','CACHE_HIT')`, strings.TrimSpace(assetID)).Scan(&active)
	if err != nil {
		return "", 0, false, false, false, "", 0, "", 0, 0, 0, fmt.Errorf("read worker transfer state: %w", err)
	}
	return identity.SHA256, identity.SizeBytes, verified, active > 0, identity.MediaMetadataVerified, identity.Kind, identity.DurationUS, identity.VerificationStatus, identity.AudioSampleRateHz, identity.AudioChannels, identity.AudioTrackCount, nil
}
