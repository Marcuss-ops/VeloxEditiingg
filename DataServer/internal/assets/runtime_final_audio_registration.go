package assets

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"velox-shared/contract"
)

// RegisterRuntimeFinalAudioForJob materializes the exact final_audio output
// bound to a prepared job. The source reference is only a locator: the asset
// becomes READY after the normal input-security checks, expected SHA/size
// checks, and an independent media probe all succeed.
func (s *AssetService) RegisterRuntimeFinalAudioForJob(ctx context.Context, jobID, reference string, audio contract.FinalAudioV2) (*Asset, error) {
	if s == nil || s.repo == nil {
		return nil, fmt.Errorf("runtime final audio: asset service unavailable")
	}
	jobID = strings.TrimSpace(jobID)
	reference = strings.TrimSpace(reference)
	if jobID == "" || reference == "" {
		return nil, fmt.Errorf("runtime final audio: job and source reference are required")
	}
	if audio.Mode != contract.AudioModeFinalAudioCopy || strings.TrimSpace(audio.AssetID) == "" ||
		len(strings.TrimSpace(audio.SHA256)) != 64 || audio.SizeBytes <= 0 || audio.DurationUS <= 0 {
		return nil, fmt.Errorf("runtime final audio: incomplete immutable media identity")
	}
	registration := FinalAudioRegistration{Codec: audio.Codec, SampleRateHz: audio.SampleRateHz, Channels: audio.Channels, DurationUS: audio.DurationUS}
	if err := validateRuntimeFinalAudioContract(registration); err != nil {
		return nil, err
	}
	if existing, err := s.repo.GetByID(ctx, audio.AssetID); err != nil {
		return nil, fmt.Errorf("runtime final audio: read existing asset: %w", err)
	} else if existing != nil && existing.Status == AssetStatusReady && existing.Kind == KindFinalAudio && strings.EqualFold(existing.SHA256, audio.SHA256) && existing.SizeBytes == audio.SizeBytes {
		asset := s.recordToAsset(existing)
		media, mediaErr := s.EnsureMediaMetadata(ctx, asset.AssetID)
		if mediaErr != nil {
			return nil, fmt.Errorf("runtime final audio: verify existing media metadata: %w", mediaErr)
		}
		if err := validateFinalAudioMediaMetadata(media, registration); err != nil {
			return nil, err
		}
		if err := s.repo.LinkToJob(ctx, jobID, asset.AssetID, "final_audio", 0, true); err != nil {
			return nil, fmt.Errorf("runtime final audio: link verified output to job %s: %w", jobID, err)
		}
		if quarantine, ok := s.repo.(AssetQuarantineRepository); ok {
			if _, err := quarantine.ReleaseAssetQuarantine(ctx, asset.AssetID); err != nil {
				return nil, fmt.Errorf("runtime final audio: release verified output quarantine: %w", err)
			}
		}
		return asset, nil
	}
	metadata, err := json.Marshal(struct {
		Producer         string `json:"producer"`
		JobID            string `json:"job_id"`
		Role             string `json:"role"`
		Mode             string `json:"mode"`
		SHA256           string `json:"sha256"`
		SizeBytes        int64  `json:"size_bytes"`
		Codec            string `json:"codec"`
		SampleRateHz     int    `json:"sample_rate_hz"`
		Channels         int    `json:"channels"`
		DurationUS       int64  `json:"duration_us"`
		TimelineRevision int64  `json:"timeline_revision"`
		TimelineSHA256   string `json:"timeline_sha256"`
	}{"runtime_finalizer", jobID, "final_audio", audio.Mode, strings.ToLower(audio.SHA256), audio.SizeBytes, strings.ToLower(audio.Codec), audio.SampleRateHz, audio.Channels, audio.DurationUS, audio.TimelineRevision, strings.ToLower(audio.TimelineSHA256)})
	if err != nil {
		return nil, fmt.Errorf("runtime final audio: encode provenance: %w", err)
	}
	asset, err := s.ResolveAndRegister(ctx, ResolveAssetCommand{
		Kind: KindFinalAudio, Reference: reference, SourceType: "runtime_final_audio",
		MetadataJSON: string(metadata), ExpectedSHA256: strings.ToLower(audio.SHA256), ExpectedSizeBytes: audio.SizeBytes,
		PreRegistrationValidation: func(probeCtx context.Context, path, _ string, _ int64) (*MediaMetadata, error) {
			if s == nil || s.mediaMetadata == nil {
				return nil, fmt.Errorf("runtime final audio: media metadata resolver unavailable")
			}
			media, probeErr := s.mediaMetadata.Resolve(probeCtx, path)
			if probeErr != nil {
				return nil, fmt.Errorf("runtime final audio: media probe failed: %w", probeErr)
			}
			if validateErr := validateFinalAudioMediaMetadata(media, registration); validateErr != nil {
				return nil, validateErr
			}
			return media, nil
		},
	})
	if err != nil {
		return nil, fmt.Errorf("runtime final audio: register verified output for job %s: %w", jobID, err)
	}
	if asset == nil || asset.AssetID != audio.AssetID || !strings.EqualFold(asset.SHA256, audio.SHA256) || asset.SizeBytes != audio.SizeBytes || asset.Kind != KindFinalAudio || asset.Status != AssetStatusReady || strings.TrimSpace(asset.VerifiedAt) == "" {
		return nil, fmt.Errorf("runtime final audio: registered identity does not match job %s plan", jobID)
	}
	if err := s.repo.LinkToJob(ctx, jobID, asset.AssetID, "final_audio", 0, true); err != nil {
		return nil, fmt.Errorf("runtime final audio: link verified output to job %s: %w", jobID, err)
	}
	// The active quarantine was caused by retries while this exact output had
	// no registry row. Clear it only after the output bytes and media contract
	// have passed the full registration pipeline above. Other input assets are
	// never released or exempted from AdmissionPreflight.
	if quarantine, ok := s.repo.(AssetQuarantineRepository); ok {
		if _, err := quarantine.ReleaseAssetQuarantine(ctx, asset.AssetID); err != nil {
			return nil, fmt.Errorf("runtime final audio: release verified output quarantine: %w", err)
		}
	}
	return asset, nil
}

func validateRuntimeFinalAudioContract(registration FinalAudioRegistration) error {
	if strings.ToLower(strings.TrimSpace(registration.Codec)) != "aac" || registration.SampleRateHz != 48_000 || registration.Channels != 2 || registration.DurationUS <= 0 {
		return fmt.Errorf("runtime final audio: plan requires AAC stereo 48000 Hz with a positive duration")
	}
	if registration.DurationUS > int64((24*time.Hour)/time.Microsecond) {
		return fmt.Errorf("runtime final audio: declared duration exceeds 24 hours")
	}
	return nil
}
