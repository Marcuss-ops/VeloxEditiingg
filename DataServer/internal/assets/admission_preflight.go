package assets

import (
	"context"
	"fmt"
	"math"
	"os"
	"strings"
	"time"
)

// AssetAdmissionRequirement is the immutable identity the compiled plan
// needs before it can be admitted to the job queue.
type AssetAdmissionRequirement struct {
	AssetID                   string
	SHA256                    string
	SizeBytes                 int64
	Kind                      string
	RequiredAudioSampleRateHz int
	RequiredAudioChannels     int
	AudioTrackSelected        bool
	Path                      string
	Paths                     []string
}

// AssetAdmissionItem is a bounded, path-aware admission result. It contains no
// storage paths, source URLs, or provider credentials.
type AssetAdmissionItem struct {
	AssetID          string   `json:"asset_id"`
	Paths            []string `json:"paths,omitempty"`
	State            string   `json:"state"`
	Issue            string   `json:"issue,omitempty"`
	QuarantineReason string   `json:"quarantine_reason,omitempty"`
	MediaDurationUS  int64    `json:"media_duration_us,omitempty"`
}

type AssetAdmissionReport struct {
	Items []AssetAdmissionItem `json:"items"`
}

type AssetAdmissionChecker interface {
	AdmissionPreflight(context.Context, []AssetAdmissionRequirement) (*AssetAdmissionReport, error)
}

// WorkerAssetAdmissionEvidence is optional repository evidence for
// worker-owned assets. Transfer state is availability evidence only; an
// identity row never substitutes for media metadata verification.
type WorkerAssetAdmissionEvidence interface {
	LookupWorkerAssetAdmissionEvidence(context.Context, string) (sha256 string, sizeBytes int64, verified, inProgress, mediaVerified bool, kind string, durationUS int64, verificationStatus string, err error)
}

type WorkerAssetAdmissionEvidenceV2 interface {
	LookupWorkerAssetAdmissionEvidenceV2(context.Context, string) (sha256 string, sizeBytes int64, verified, inProgress, mediaVerified bool, kind string, durationUS int64, verificationStatus string, audioSampleRateHz, audioChannels, audioTrackCount int, err error)
}

// AdmissionPreflight performs bounded registry and filesystem metadata checks.
// It never hashes or downloads asset bytes. Content identity is established at
// registration; job admission verifies that the immutable registry identity,
// size, and local file presence still agree before creating a job.
func (s *AssetService) AdmissionPreflight(ctx context.Context, requirements []AssetAdmissionRequirement) (*AssetAdmissionReport, error) {
	if s == nil || s.repo == nil {
		return nil, fmt.Errorf("asset admission preflight unavailable")
	}
	report := &AssetAdmissionReport{Items: make([]AssetAdmissionItem, 0, len(requirements))}
	for _, req := range requirements {
		item := AssetAdmissionItem{AssetID: strings.TrimSpace(req.AssetID)}
		item.Paths = append(item.Paths, req.Paths...)
		if len(item.Paths) == 0 && req.Path != "" {
			item.Paths = []string{req.Path}
		}
		if item.AssetID == "" {
			item.State, item.Issue = "REJECTED", "asset_id_empty"
			report.Items = append(report.Items, item)
			continue
		}
		if qrepo, ok := s.repo.(AssetQuarantineRepository); ok {
			quarantined, reason, qerr := qrepo.ActiveAssetQuarantine(ctx, item.AssetID, time.Now().UTC())
			if qerr != nil {
				return nil, fmt.Errorf("read active asset quarantine: %w", qerr)
			}
			if quarantined {
				item.State, item.Issue = "REJECTED", "asset_quarantined"
				item.QuarantineReason = reason
				report.Items = append(report.Items, item)
				continue
			}
		}
		rec, err := s.repo.GetByID(ctx, item.AssetID)
		if err != nil {
			return nil, fmt.Errorf("read asset registry: %w", err)
		}
		if rec == nil {
			var sha, mediaKind, verificationStatus string
			var size, durationUS int64
			var verified, inProgress, mediaVerified bool
			var audioRate, audioChannels, audioTracks int
			var evidenceErr error
			if detailed, ok := s.repo.(WorkerAssetAdmissionEvidenceV2); ok {
				sha, size, verified, inProgress, mediaVerified, mediaKind, durationUS, verificationStatus, audioRate, audioChannels, audioTracks, evidenceErr = detailed.LookupWorkerAssetAdmissionEvidenceV2(ctx, item.AssetID)
			} else if evidence, ok := s.repo.(WorkerAssetAdmissionEvidence); ok {
				sha, size, verified, inProgress, mediaVerified, mediaKind, durationUS, verificationStatus, evidenceErr = evidence.LookupWorkerAssetAdmissionEvidence(ctx, item.AssetID)
			} else {
				item.State, item.Issue = "REJECTED", "asset_not_registered"
				report.Items = append(report.Items, item)
				continue
			}
			if evidenceErr != nil {
				return nil, fmt.Errorf("read worker asset evidence: %w", evidenceErr)
			}
			if verified && (strings.TrimSpace(req.SHA256) == "" || req.SizeBytes <= 0) {
				item.State, item.Issue = "REJECTED", "asset_identity_required"
			} else if verified && (!strings.EqualFold(req.SHA256, sha) || req.SizeBytes != size) {
				item.State, item.Issue = "REJECTED", "asset_identity_stale"
			} else if verified && verificationStatus == "MEDIA_REJECTED" {
				item.State, item.Issue = "REJECTED", "worker_media_invalid"
			} else if verified && (requiresMediaMetadata(req.Kind, "") || strings.EqualFold(strings.TrimSpace(req.Kind), "image")) {
				audioKind := isAudioAdmissionKind(req.Kind)
				measured := mediaVerified && normalizedAdmissionKind(req.Kind) == normalizedAdmissionKind(mediaKind) &&
					(!requiresMediaMetadata(req.Kind, "") || durationUS > 0)
				audioFacts := audioRate > 0 && audioChannels > 0
				switch {
				case measured && audioKind && audioFacts && audioTracks > 1 && !req.AudioTrackSelected:
					// A measured multi-track audio asset is terminal: the worker
					// cannot pick the editorial track, only the plan can name it.
					item.State, item.Issue = "REJECTED", "audio_track_ambiguous"
				case measured && (!audioKind || audioFacts && audioTrackAdmissible(audioTracks, req.AudioTrackSelected)):
					if audioKind && (req.RequiredAudioSampleRateHz > 0 && audioRate != req.RequiredAudioSampleRateHz || req.RequiredAudioChannels > 0 && audioChannels != req.RequiredAudioChannels) {
						item.State, item.Issue = "REJECTED", "audio_profile_incompatible"
						break
					}
					item.State, item.MediaDurationUS = "READY_WORKER", durationUS
				case measured && audioKind:
					// Media verified, audio facts still unknown: targeted
					// verification, never an assumed 48 kHz stereo default.
					item.State, item.Issue = "PENDING_VERIFICATION", "worker_audio_facts_missing"
				default:
					item.State, item.Issue = "PENDING_VERIFICATION", "worker_media_metadata_unverified"
				}
			} else if verified {
				item.State = "READY_WORKER"
			} else if inProgress {
				item.State, item.Issue = "PENDING_VERIFICATION", "worker_asset_transfer_in_progress"
			} else {
				item.State, item.Issue = "REJECTED", "asset_not_registered"
			}
			report.Items = append(report.Items, item)
			continue
		}
		if rec.Status == AssetStatusQuarantined {
			item.State, item.Issue = "REJECTED", "asset_quarantined"
			report.Items = append(report.Items, item)
			continue
		}
		if rec.Status != AssetStatusReady {
			item.State, item.Issue = "REJECTED", "asset_not_ready"
			report.Items = append(report.Items, item)
			continue
		}
		if !validStockSourceSHA256(rec.SHA256) || rec.SizeBytes <= 0 || strings.TrimSpace(rec.VerifiedAt) == "" {
			item.State, item.Issue = "REJECTED", "asset_identity_unverified"
			report.Items = append(report.Items, item)
			continue
		}
		if req.SHA256 != "" && !strings.EqualFold(strings.TrimSpace(req.SHA256), rec.SHA256) || req.SizeBytes > 0 && req.SizeBytes != rec.SizeBytes {
			item.State, item.Issue = "REJECTED", "asset_identity_stale"
			report.Items = append(report.Items, item)
			continue
		}

		localReady, localMissing, err := s.admissionLocalBlob(rec)
		if err != nil {
			return nil, fmt.Errorf("inspect asset blob metadata: %w", err)
		}
		if !localReady {
			if !localMissing {
				item.State, item.Issue = "REJECTED", "asset_blob_corrupt"
				report.Items = append(report.Items, item)
				continue
			}
			external, sourceErr := s.admissionExternalSource(ctx, item.AssetID)
			if sourceErr != nil {
				return nil, fmt.Errorf("read registered asset sources: %w", sourceErr)
			}
			if !external {
				item.State, item.Issue = "REJECTED", "asset_blob_missing"
				report.Items = append(report.Items, item)
				continue
			}
			item.State = "READY_EXTERNAL"
		} else {
			item.State = "READY_LOCAL"
		}

		if requiresMediaMetadata(req.Kind, rec.MimeType) {
			metadata, metadataErr := s.repo.GetMediaMetadata(ctx, item.AssetID)
			if metadataErr != nil {
				return nil, fmt.Errorf("read verified media metadata: %w", metadataErr)
			}
			if !metadata.Verified() || metadata.DurationMs <= 0 || metadata.DurationMs > math.MaxInt64/1000 {
				item.State, item.Issue = "REJECTED", "media_metadata_unverified"
			} else if isAudioAdmissionKind(req.Kind) && (metadata.AudioCodec == "" || metadata.AudioSampleRate <= 0 || metadata.AudioChannels <= 0) {
				item.State, item.Issue = "PENDING_VERIFICATION", "worker_audio_facts_missing"
			} else if isAudioAdmissionKind(req.Kind) && (req.RequiredAudioSampleRateHz > 0 && metadata.AudioSampleRate != req.RequiredAudioSampleRateHz || req.RequiredAudioChannels > 0 && metadata.AudioChannels != req.RequiredAudioChannels) {
				item.State, item.Issue = "REJECTED", "audio_profile_incompatible"
			} else {
				item.MediaDurationUS = metadata.DurationMs * 1000
			}
		}
		report.Items = append(report.Items, item)
	}
	// Asset-level Andon (LEAN-09): aggregate deterministic rejection evidence.
	// A single job's failure never quarantines; three within 15 minutes do.
	if qrepo, ok := s.repo.(AssetQuarantineRepository); ok {
		policy := DefaultQuarantinePolicy()
		now := time.Now().UTC()
		for i := range report.Items {
			item := &report.Items[i]
			if item.State != "REJECTED" || item.AssetID == "" || item.Issue == "asset_quarantined" || item.Issue == "asset_id_empty" {
				continue
			}
			tripped, err := qrepo.RecordAssetAdmissionFailure(ctx, item.AssetID, item.Issue, now, policy.Window, policy.Threshold, policy.TTL)
			if err != nil {
				return nil, fmt.Errorf("record asset admission failure: %w", err)
			}
			if tripped {
				item.QuarantineReason = item.Issue
				item.Issue = "asset_quarantined"
			}
		}
	}
	return report, nil
}

func isAudioAdmissionKind(kind string) bool {
	return normalizedAdmissionKind(kind) == "audio"
}

// audioTrackAdmissible decides whether a measured track count may be
// admitted for an audio asset. Zero means unknown (evidence written before
// audio_track_count existed) and is not ambiguity: requiring a measured
// count would block every historical row forever. A measured multi-track
// container is ambiguous until the plan names the track it wants.
func audioTrackAdmissible(tracks int, selected bool) bool {
	switch {
	case tracks < 0:
		return false
	case tracks <= 1:
		return true
	default:
		return selected
	}
}

func (s *AssetService) admissionLocalBlob(rec *AssetRecord) (ready, missing bool, err error) {
	if rec == nil || strings.TrimSpace(rec.StorageKey) == "" {
		return false, true, nil
	}
	reader, ok := s.blobStore.(finalBlobReader)
	if !ok {
		return false, true, nil
	}
	file, err := reader.ReadFinal(rec.StorageKey)
	if err != nil {
		if errorsIsNotExist(err) {
			return false, true, nil
		}
		return false, false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return false, false, err
	}
	if !info.Mode().IsRegular() || info.Size() != rec.SizeBytes {
		return false, false, nil
	}
	return true, false, nil
}

func (s *AssetService) admissionExternalSource(ctx context.Context, assetID string) (bool, error) {
	if s.registry == nil {
		return false, nil
	}
	reader, ok := s.repo.(assetSourceReader)
	if !ok {
		return false, nil
	}
	sources, err := reader.ListSources(ctx, assetID)
	if err != nil {
		return false, err
	}
	for _, source := range sources {
		if s.registry.SupportsReference(source.SourceReference) {
			return true, nil
		}
	}
	return false, nil
}

func requiresMediaMetadata(kind, mimeType string) bool {
	kind = strings.ToLower(strings.TrimSpace(kind))
	mimeType = strings.ToLower(strings.TrimSpace(mimeType))
	return kind == "video" || kind == "audio" || kind == "final_audio" || strings.HasPrefix(mimeType, "video/") || strings.HasPrefix(mimeType, "audio/")
}

func normalizedAdmissionKind(kind string) string {
	kind = strings.ToLower(strings.TrimSpace(kind))
	if kind == "final_audio" {
		return "audio"
	}
	return kind
}

func errorsIsNotExist(err error) bool { return err != nil && (os.IsNotExist(err)) }
