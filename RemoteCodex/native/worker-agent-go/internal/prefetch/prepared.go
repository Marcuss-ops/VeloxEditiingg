package prefetch

import (
	"context"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"velox-shared/futureasset"
	"velox-worker-agent/internal/downloader"
	"velox-worker-agent/internal/publisher"
)

// PreparedAssetMetadata is the worker-side evidence that one asset is
// physically ready. The path is intentionally excluded from JSON-facing
// telemetry consumers; it is retained here for the local resolver only.
type PreparedAssetMetadata struct {
	AssetKey          string    `json:"asset_key"`
	AssetID           string    `json:"asset_id"`
	SHA256            string    `json:"sha256"`
	SizeBytes         int64     `json:"size_bytes"`
	MIMEType          string    `json:"mime_type"`
	Format            string    `json:"format,omitempty"`
	Codec             string    `json:"codec,omitempty"`
	AudioCodec        string    `json:"audio_codec,omitempty"`
	DurationSec       float64   `json:"duration_sec,omitempty"`
	Width             int       `json:"width,omitempty"`
	Height            int       `json:"height,omitempty"`
	AudioSampleRateHz int       `json:"audio_sample_rate_hz,omitempty"`
	AudioChannels     int       `json:"audio_channels,omitempty"`
	AudioTrackCount   int       `json:"audio_track_count,omitempty"`
	HasVideo          bool      `json:"has_video"`
	HasAudio          bool      `json:"has_audio"`
	FfprobeOK         bool      `json:"ffprobe_ok"`
	FfprobeValid      bool      `json:"ffprobe_valid"`
	FfprobeError      string    `json:"ffprobe_error,omitempty"`
	LocalPath         string    `json:"-"`
	PreparedAt        time.Time `json:"prepared_at"`
	// Origin is the AssetResolutionOrigin for this prepared asset:
	// warm_cache, prefetch, or runtime_download. It is set at prefetch-time
	// when the asset is materialized by a FutureAssetPlan and propagated
	// through to runtimeassets.Binding for fast-assembly certification.
	Origin downloader.ResolutionOrigin `json:"origin,omitempty"`
}

// PreparedJob is the local worker read model. PREPARED is emitted only after
// every declared asset has passed the integrity/metadata phase. A preparation
// job never consumes an execution slot.
type PreparedJob struct {
	JobID         string                           `json:"job_id"`
	TaskID        string                           `json:"task_id"`
	TaskRevision  int                              `json:"task_revision"`
	WorkerID      string                           `json:"worker_id,omitempty"`
	ReservationID string                           `json:"reservation_id,omitempty"`
	PlanID        string                           `json:"plan_id,omitempty"`
	PlanVersion   uint64                           `json:"plan_version,omitempty"`
	Distance      int                              `json:"distance,omitempty"`
	State         string                           `json:"state"`
	PreparedAt    time.Time                        `json:"prepared_at"`
	Assets        map[string]PreparedAssetMetadata `json:"assets"`
}

// PreparedJobCertificate is the immutable lineage fingerprint of a prepared
// job. It captures every field needed to prove, at claim time, that the
// preparation was performed by the correct worker for the correct task
// revision under the correct reservation. The master verifies this
// certificate before allowing a strict claim; any field mismatch means
// the preparation is stale or belongs to a different execution lineage.
type PreparedJobCertificate struct {
	WorkerID       string    `json:"worker_id"`
	ReservationID  string    `json:"reservation_id"`
	PlanID         string    `json:"plan_id"`
	PlanVersion    uint64    `json:"plan_version"`
	TaskRevision   int       `json:"task_revision"`
	PreparedAt     time.Time `json:"prepared_at"`
	AssetsRequired int       `json:"assets_required"`
	AssetsPrepared int       `json:"assets_prepared"`
	PreparedBytes  int64     `json:"prepared_bytes"`
}

// Certificate builds the immutable lineage fingerprint from the PreparedJob.
// The certificate is safe to send on the wire: it carries no mutable state
// and no local filesystem paths.
func (pj PreparedJob) Certificate() PreparedJobCertificate {
	var preparedBytes int64
	for _, asset := range pj.Assets {
		preparedBytes += asset.SizeBytes
	}
	return PreparedJobCertificate{
		WorkerID:       pj.WorkerID,
		ReservationID:  pj.ReservationID,
		PlanID:         pj.PlanID,
		PlanVersion:    pj.PlanVersion,
		TaskRevision:   pj.TaskRevision,
		PreparedAt:     pj.PreparedAt,
		AssetsRequired: len(pj.Assets),
		AssetsPrepared: len(pj.Assets),
		PreparedBytes:  preparedBytes,
	}
}

// VerifyClaim checks whether a certificate is still valid for a claim at
// the given worker and task revision. The claim is rejected when:
//   - the worker identity does not match (wrong worker)
//   - the task revision has drifted (task was re-enqueued or modified)
//   - assets are incomplete (prepared < required)
//   - the certificate is zero-value (no preparation observed)
//
// Returns (true, "") on success; (false, reason) on rejection.
func (c PreparedJobCertificate) VerifyClaim(workerID string, taskRevision int) (bool, string) {
	if c.WorkerID == "" && c.ReservationID == "" && c.AssetsRequired == 0 {
		return false, "certificate: no preparation evidence"
	}
	if c.AssetsRequired > 0 && c.AssetsPrepared < c.AssetsRequired {
		return false, fmt.Sprintf("certificate: assets_prepared=%d < assets_required=%d", c.AssetsPrepared, c.AssetsRequired)
	}
	if c.WorkerID != "" && workerID != "" && c.WorkerID != workerID {
		return false, fmt.Sprintf("certificate: worker_id mismatch cert=%s claim=%s", c.WorkerID, workerID)
	}
	if c.TaskRevision != 0 && taskRevision != 0 && c.TaskRevision != taskRevision {
		return false, fmt.Sprintf("certificate: task_revision mismatch cert=%d claim=%d", c.TaskRevision, taskRevision)
	}
	return true, ""
}

const PreparationStatePrepared = "PREPARED"

// MetadataResolver is injectable for tests and for deployments that provide
// a platform-specific media probe. Production defaults to the verified
// metadata cache backed by the worker's canonical cache integrity evidence.
type MetadataResolver func(context.Context, futureasset.AssetManifest, downloader.CacheResolution) (PreparedAssetMetadata, error)

// VerifyPreparedAssetMetadata runs the production integrity and media probe
// path for a content-addressed cache resolution. It is also used by the
// explicit asset-prewarm operation when refreshing worker media evidence.
func VerifyPreparedAssetMetadata(ctx context.Context, asset futureasset.AssetManifest, resolved downloader.CacheResolution) (PreparedAssetMetadata, error) {
	return defaultMetadataResolver(ctx, asset, resolved)
}

// defaultMetadataResolver resolves metadata after the canonical cache/download
// phase. The cache resolver has already verified the content identity, so this
// path deliberately reuses that SHA and the durable media-metadata sidecar
// instead of hashing/probing the same blob on every future plan. Missing
// verification evidence falls back to the full strict manifest computation in
// publisher.ComputeVerifiedLocalManifest.
func defaultMetadataResolver(ctx context.Context, asset futureasset.AssetManifest, resolved downloader.CacheResolution) (PreparedAssetMetadata, error) {
	if strings.TrimSpace(resolved.LocalPath) == "" {
		return PreparedAssetMetadata{}, fmt.Errorf("prefetch: asset %q has no local path", asset.AssetKey)
	}
	verifiedSHA := string(resolved.SHA256)
	// asset.SHA256 is only a client-declared expectation. It is not a trust
	// anchor unless the canonical CacheResolver returned it in resolved.SHA256
	// after cache/download verification.
	verifiedSize := resolved.SizeBytes
	if verifiedSize <= 0 {
		verifiedSize = asset.SizeBytes
	}
	manifest, err := publisher.ComputeVerifiedLocalManifest(ctx, resolved.LocalPath, verifiedSHA, verifiedSize)
	if err != nil {
		return PreparedAssetMetadata{}, fmt.Errorf("prefetch: asset %q metadata: %w", asset.AssetKey, err)
	}
	if asset.SizeBytes > 0 && manifest.SizeBytes != asset.SizeBytes {
		return PreparedAssetMetadata{}, fmt.Errorf("prefetch: asset %q size mismatch: got %d want %d", asset.AssetKey, manifest.SizeBytes, asset.SizeBytes)
	}
	if strings.TrimSpace(asset.SHA256) != "" {
		expected := normalizedSHA256(asset.SHA256)
		if expected == "" {
			return PreparedAssetMetadata{}, fmt.Errorf("prefetch: asset %q has invalid sha256", asset.AssetKey)
		}
		if !strings.EqualFold(manifest.SHA256Hex, expected) {
			return PreparedAssetMetadata{}, fmt.Errorf("prefetch: asset %q sha256 mismatch: got %s want %s", asset.AssetKey, manifest.SHA256Hex, expected)
		}
	}
	return PreparedAssetMetadata{
		AssetKey: asset.AssetKey, AssetID: asset.AssetID, SHA256: manifest.SHA256Hex,
		SizeBytes: manifest.SizeBytes, MIMEType: manifest.MIMEType, Format: manifest.Format,
		Codec: manifest.Codec, AudioCodec: manifest.AudioCodec, DurationSec: manifest.DurationSec,
		Width: manifest.Width, Height: manifest.Height, AudioSampleRateHz: manifest.AudioSampleRateHz,
		AudioChannels: manifest.AudioChannels, HasVideo: manifest.HasVideoStream,
		AudioTrackCount: manifest.AudioTrackCount,
		HasAudio:        manifest.HasAudioStream, FfprobeOK: manifest.FfprobeOK,
		FfprobeValid: manifest.FfprobeValid, FfprobeError: manifest.FfprobeErr,
		LocalPath: resolved.LocalPath, PreparedAt: time.Now().UTC(),
	}, nil
}

func normalizedSHA256(value string) string {
	value = strings.TrimSpace(strings.TrimPrefix(strings.ToLower(value), "sha256:"))
	if len(value) != 64 {
		return ""
	}
	if _, err := hex.DecodeString(value); err != nil {
		return ""
	}
	return value
}

// preparedForJob atomically records one asset and returns a PREPARED event
// only when the job's complete asset set is represented with valid metadata.
func (s *Scheduler) preparedForJob(job futureasset.Job, metadata PreparedAssetMetadata) (PreparedJob, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := taskKey(job)
	current, ok := s.jobs[key]
	if !ok || current.job.TaskID != job.TaskID {
		return PreparedJob{}, false
	}
	if metadata.PreparedAt.IsZero() {
		metadata.PreparedAt = s.cfg.Now()
	}
	prepared := s.prepared[key]
	if prepared.Assets == nil {
		prepared = PreparedJob{
			JobID:         job.JobID,
			TaskID:        job.TaskID,
			TaskRevision:  job.TaskRevision,
			WorkerID:      s.cfg.WorkerID,
			ReservationID: job.ReservationID,
			PlanID:        s.currentPlanID,
			PlanVersion:   s.currentPlanVersion,
			Distance:      job.Distance,
			State:         "PREPARING",
			Assets:        make(map[string]PreparedAssetMetadata),
		}
	}
	prepared.Assets[metadata.AssetKey] = metadata
	if len(prepared.Assets) != len(job.Assets) {
		s.prepared[key] = prepared
		return PreparedJob{}, false
	}
	for _, asset := range job.Assets {
		if _, exists := prepared.Assets[asset.AssetKey]; !exists {
			s.prepared[key] = prepared
			return PreparedJob{}, false
		}
	}
	prepared.State = PreparationStatePrepared
	prepared.PreparedAt = metadata.PreparedAt
	s.prepared[key] = prepared
	// The scheduler continues accepting asset-ready callbacks after this
	// transition. Do not expose the map stored in s.prepared to the caller:
	// OnPrepared persists evidence outside s.mu while later work items may
	// update the same map, which can panic during concurrent iteration.
	snapshot := prepared
	snapshot.Assets = make(map[string]PreparedAssetMetadata, len(prepared.Assets))
	for assetKey, assetMetadata := range prepared.Assets {
		snapshot.Assets[assetKey] = assetMetadata
	}
	return snapshot, true
}

func (s *Scheduler) preparationCounts(job futureasset.Job) (preparedCount, requiredCount int, missing string) {
	if s == nil {
		return 0, len(job.Assets), ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	preparedAssets := map[string]struct{}{}
	if prepared, ok := s.prepared[taskKey(job)]; ok {
		preparedCount = len(prepared.Assets)
		for assetKey := range prepared.Assets {
			preparedAssets[assetKey] = struct{}{}
		}
	}
	missingKeys := make([]string, 0)
	for _, asset := range job.Assets {
		if _, ok := preparedAssets[asset.AssetKey]; !ok {
			missingKeys = append(missingKeys, asset.AssetKey)
		}
	}
	return preparedCount, len(job.Assets), strings.Join(missingKeys, ",")
}

// PreparedJobs returns a stable copy of the current local preparation read
// model. Callers cannot mutate scheduler state through the returned maps.
func (s *Scheduler) PreparedJobs() []PreparedJob {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	jobIDs := make([]string, 0, len(s.prepared))
	for jobID := range s.prepared {
		jobIDs = append(jobIDs, jobID)
	}
	sort.Strings(jobIDs)
	out := make([]PreparedJob, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		job := s.prepared[jobID]
		copyJob := job
		copyJob.Assets = make(map[string]PreparedAssetMetadata, len(job.Assets))
		for key, metadata := range job.Assets {
			copyJob.Assets[key] = metadata
		}
		out = append(out, copyJob)
	}
	return out
}

// InvalidatePreparedAsset removes a single asset from the PreparedJob read
// model when its integrity check fails at runtime (SHA/size mismatch after
// prefetch). This prevents stale PreparedJob metadata from misclassifying
// future cache resolutions as OriginPrefetch when the asset was actually
// re-downloaded. If the job has no remaining prepared assets, the entire
// job entry is removed.
func (s *Scheduler) InvalidatePreparedAsset(jobID, assetKey string) {
	if s == nil || jobID == "" || assetKey == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, job := range s.prepared {
		if job.JobID != jobID || job.Assets == nil {
			continue
		}
		delete(job.Assets, assetKey)
		if len(job.Assets) == 0 {
			delete(s.prepared, key)
		} else {
			job.State = "PREPARING"
			job.PreparedAt = time.Time{}
			s.prepared[key] = job
		}
	}
}

// InvalidatePreparedJob removes the aggregate PREPARED evidence after a
// downstream finalization barrier fails. The scheduler may have reached its
// asset-complete transition, but that is not sufficient for claim until the
// worker-local pre-job journal/output/evidence setup also succeeds.
func (s *Scheduler) InvalidatePreparedJob(jobID string) {
	if s == nil || jobID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, job := range s.prepared {
		if job.JobID == jobID {
			delete(s.prepared, key)
		}
	}
}
