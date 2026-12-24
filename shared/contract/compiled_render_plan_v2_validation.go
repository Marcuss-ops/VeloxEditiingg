package contract

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"strings"
)

// CompiledPlanV2DurationToleranceUS is the maximum allowed difference
// between the plan duration and the already-finalized audio duration.
// Duration mismatches are rejected rather than repaired with -shortest.
const CompiledPlanV2DurationToleranceUS int64 = 1_000

// CompiledRenderPlanV2ValidationError identifies one rejected V2 field.
type CompiledRenderPlanV2ValidationError struct {
	Path     string
	Issue    string
	Expected string
	Observed string
}

func (e CompiledRenderPlanV2ValidationError) Error() string {
	message := e.Path + ": " + e.Issue
	if e.Expected != "" {
		message += " (expected " + e.Expected
		if e.Observed != "" {
			message += ", observed " + e.Observed
		}
		message += ")"
	}
	return message
}

// CompiledRenderPlanV2ValidationErrors contains all semantic violations found
// in one plan. Returning all violations makes admission failures diagnosable
// without weakening the fail-closed decision.
type CompiledRenderPlanV2ValidationErrors []CompiledRenderPlanV2ValidationError

func (e CompiledRenderPlanV2ValidationErrors) Error() string {
	if len(e) == 0 {
		return ""
	}
	parts := make([]string, len(e))
	for i, violation := range e {
		parts[i] = violation.Error()
	}
	return strings.Join(parts, "; ")
}

// ValidateCompiledRenderPlanV2 validates the typed V2 document. It does not
// perform JSON decoding; callers receiving wire bytes should use
// DecodeCompiledRenderPlanV2 or ValidateCompiledRenderPlanV2JSON instead.
func ValidateCompiledRenderPlanV2(plan *CompiledRenderPlanV2) error {
	if plan == nil {
		return CompiledRenderPlanV2ValidationErrors{{
			Path:     "$",
			Issue:    "required",
			Expected: "CompiledRenderPlanV2",
			Observed: "nil",
		}}
	}

	var violations CompiledRenderPlanV2ValidationErrors
	if plan.PlanVersion != CompiledPlanVersionV2 {
		violations.add("plan_version", "unsupported_version", fmt.Sprint(CompiledPlanVersionV2), fmt.Sprint(plan.PlanVersion))
	}
	if plan.TimelineRevision <= 0 {
		violations.add("timeline_revision", "out_of_range", "positive integer", fmt.Sprint(plan.TimelineRevision))
	}
	if !isLowerSHA256(plan.TimelineSHA256) {
		violations.add("timeline_sha256", "invalid_sha256", "64 lowercase hexadecimal characters", plan.TimelineSHA256)
	}
	if plan.DurationUS <= 0 {
		violations.add("duration_us", "out_of_range", "positive microseconds", fmt.Sprint(plan.DurationUS))
	}

	validateOutputContract(&violations, plan.Output)
	validateFinalAudio(&violations, plan)
	stockPoolMode := plan.StockPool != nil
	if stockPoolMode {
		if plan.StockPool.SourceKind != "drive" {
			violations.add("stock_pool.source_kind", "unsupported_value", "drive", plan.StockPool.SourceKind)
		}
		if strings.TrimSpace(plan.StockPool.DriveFolderID) == "" {
			violations.add("stock_pool.drive_folder_id", "required", "non-empty Drive folder ID", "")
		}
		if plan.StockPool.Selection != "shuffle" {
			violations.add("stock_pool.selection", "unsupported_value", "shuffle", plan.StockPool.Selection)
		}
	}

	assetsByID := make(map[string]AssetRefV2, len(plan.Assets))
	if len(plan.Assets) == 0 {
		violations.add("assets", "empty", "at least one asset", "")
	}
	for index, asset := range plan.Assets {
		path := fmt.Sprintf("assets[%d]", index)
		validateAsset(&violations, path, asset)
		if asset.AssetID == "" {
			continue
		}
		if _, exists := assetsByID[asset.AssetID]; exists {
			violations.add(path+".asset_id", "duplicate", "unique asset_id", asset.AssetID)
			continue
		}
		assetsByID[asset.AssetID] = asset
	}

	if plan.FinalAudio.AssetID != "" {
		finalAudioAsset, ok := assetsByID[plan.FinalAudio.AssetID]
		if !ok {
			violations.add("final_audio.asset_id", "unknown_reference", "an asset_id in assets[]", plan.FinalAudio.AssetID)
		} else {
			if finalAudioAsset.Kind != "final_audio" {
				violations.add("final_audio.asset_id", "wrong_asset_kind", "final_audio", finalAudioAsset.Kind)
			}
			if finalAudioAsset.SHA256 != plan.FinalAudio.SHA256 {
				violations.add("final_audio.sha256", "asset_hash_mismatch", finalAudioAsset.SHA256, plan.FinalAudio.SHA256)
			}
			if finalAudioAsset.SizeBytes != plan.FinalAudio.SizeBytes {
				violations.add("final_audio.size_bytes", "asset_size_mismatch", fmt.Sprint(finalAudioAsset.SizeBytes), fmt.Sprint(plan.FinalAudio.SizeBytes))
			}
			if finalAudioAsset.DurationUS > 0 && !withinDuration(finalAudioAsset.DurationUS, plan.FinalAudio.DurationUS, CompiledPlanV2DurationToleranceUS) {
				violations.add("final_audio.duration_us", "asset_duration_mismatch", fmt.Sprint(finalAudioAsset.DurationUS), fmt.Sprint(plan.FinalAudio.DurationUS))
			}
		}
	}

	if len(plan.VideoTracks) == 0 {
		violations.add("video_tracks", "empty", "at least one video track", "")
	}
	totalFrames, totalFramesOK := outputFrameCount(plan.DurationUS, plan.Output.FPSNum, plan.Output.FPSDen)
	trackIDs := make(map[string]struct{}, len(plan.VideoTracks))
	segmentIDs := make(map[string]struct{})
	stockPoolSlots := 0
	for trackIndex, track := range plan.VideoTracks {
		trackPath := fmt.Sprintf("video_tracks[%d]", trackIndex)
		if strings.TrimSpace(track.TrackID) == "" {
			violations.add(trackPath+".track_id", "required", "non-empty string", track.TrackID)
		} else if _, exists := trackIDs[track.TrackID]; exists {
			violations.add(trackPath+".track_id", "duplicate", "unique track_id", track.TrackID)
		} else {
			trackIDs[track.TrackID] = struct{}{}
		}
		if len(track.Segments) == 0 {
			violations.add(trackPath+".segments", "empty", "at least one segment", "")
		}
		for segmentIndex, segment := range track.Segments {
			segmentPath := fmt.Sprintf("%s.segments[%d]", trackPath, segmentIndex)
			if segment.StockPoolSlot {
				stockPoolSlots++
				validateStockPoolSlot(&violations, segmentPath, segment, totalFrames, totalFramesOK, segmentIDs)
			} else {
				validateSegment(&violations, segmentPath, segment, assetsByID, totalFrames, totalFramesOK, segmentIDs)
			}
		}
	}
	if stockPoolMode && stockPoolSlots == 0 {
		violations.add("video_tracks", "missing_stock_pool_slot", "at least one stock_pool_slot segment", "0")
	}

	if len(violations) > 0 {
		return violations
	}
	return nil
}

// DecodeCompiledRenderPlanV2 strictly decodes, validates, and canonical-form
// checks a V2 JSON document. Unknown fields, trailing JSON, semantic errors,
// and non-canonical whitespace/order are all rejected.
func DecodeCompiledRenderPlanV2(data []byte) (*CompiledRenderPlanV2, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("compiled render plan v2: empty document")
	}

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var plan CompiledRenderPlanV2
	if err := decoder.Decode(&plan); err != nil {
		return nil, fmt.Errorf("compiled render plan v2: strict decode: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("compiled render plan v2: trailing JSON value")
		}
		return nil, fmt.Errorf("compiled render plan v2: trailing data: %w", err)
	}
	if err := ValidateCompiledRenderPlanV2(&plan); err != nil {
		return nil, err
	}

	canonical, err := plan.CanonicalJSON()
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(data, canonical) {
		return nil, fmt.Errorf("compiled render plan v2: document is not canonical JSON")
	}
	return &plan, nil
}

// ValidateCompiledRenderPlanV2JSON is the validation-oriented alias for the
// strict decoder. It returns the decoded plan for callers that need it after
// admission.
func ValidateCompiledRenderPlanV2JSON(data []byte) (*CompiledRenderPlanV2, error) {
	return DecodeCompiledRenderPlanV2(data)
}

// CompiledRenderPlanV2Present reports whether the raw payload declares the
// canonical compiled plan envelope (JSON or SHA key present). It is the single
// source of truth for every package deciding whether a payload carries a V2
// compiled plan.
func CompiledRenderPlanV2Present(raw map[string]interface{}) bool {
	if raw == nil {
		return false
	}
	_, hasJSON := raw[PayloadKeyCompiledRenderPlanJSON]
	_, hasSHA := raw[PayloadKeyCompiledRenderPlanSHA]
	return hasJSON || hasSHA
}

// DecodeCompiledRenderPlanV2Payload is the single TaskOffer-envelope boundary
// for a V2 compiled plan. It verifies the exact wire SHA and delegates the
// document checks to DecodeCompiledRenderPlanV2. A payload without either V2
// key returns (nil, nil) so legacy workers remain unaffected; a partial or
// malformed envelope fails closed.
func DecodeCompiledRenderPlanV2Payload(raw map[string]interface{}) (*CompiledRenderPlanV2, error) {
	if raw == nil {
		return nil, nil
	}
	planJSON, hasJSON := raw[PayloadKeyCompiledRenderPlanJSON]
	planSHA, hasSHA := raw[PayloadKeyCompiledRenderPlanSHA]
	if !hasJSON && !hasSHA {
		return nil, nil
	}
	if !hasJSON {
		return nil, fmt.Errorf("compiled render plan v2: %q is required when %q is present", PayloadKeyCompiledRenderPlanJSON, PayloadKeyCompiledRenderPlanSHA)
	}
	if !hasSHA {
		return nil, fmt.Errorf("compiled render plan v2: %q is required when %q is present", PayloadKeyCompiledRenderPlanSHA, PayloadKeyCompiledRenderPlanJSON)
	}

	rawJSON, ok := planJSON.(string)
	if !ok || strings.TrimSpace(rawJSON) == "" {
		return nil, fmt.Errorf("compiled render plan v2: %q must be a non-empty string", PayloadKeyCompiledRenderPlanJSON)
	}
	rawSHA, ok := planSHA.(string)
	if !ok || !isLowerSHA256(strings.TrimSpace(rawSHA)) {
		return nil, fmt.Errorf("compiled render plan v2: %q must be 64 lowercase hexadecimal characters", PayloadKeyCompiledRenderPlanSHA)
	}
	actual := sha256.Sum256([]byte(rawJSON))
	if rawSHA != hex.EncodeToString(actual[:]) {
		return nil, fmt.Errorf("compiled render plan v2: %q does not match %q", PayloadKeyCompiledRenderPlanSHA, PayloadKeyCompiledRenderPlanJSON)
	}
	plan, err := DecodeCompiledRenderPlanV2([]byte(rawJSON))
	if err != nil {
		return nil, err
	}
	return plan, nil
}

// ValidateCompiledRenderPlanV2Payload validates the TaskOffer envelope keys
// when a V2 compiled plan is present. Validation and decoding intentionally
// share DecodeCompiledRenderPlanV2Payload so callers cannot drift in hash or
// envelope semantics.
func ValidateCompiledRenderPlanV2Payload(raw map[string]interface{}) error {
	_, err := DecodeCompiledRenderPlanV2Payload(raw)
	return err
}

func validateOutputContract(violations *CompiledRenderPlanV2ValidationErrors, output OutputContractV2) {
	if output.Container != "mp4" {
		violations.add("output.container", "unsupported_value", "mp4", output.Container)
	}
	if strings.TrimSpace(output.VideoCodec) == "" {
		violations.add("output.video_codec", "required", "non-empty codec", output.VideoCodec)
	}
	if output.Width <= 0 {
		violations.add("output.width", "out_of_range", "positive integer", fmt.Sprint(output.Width))
	}
	if output.Height <= 0 {
		violations.add("output.height", "out_of_range", "positive integer", fmt.Sprint(output.Height))
	}
	if output.FPSNum <= 0 {
		violations.add("output.fps_num", "out_of_range", "positive integer", fmt.Sprint(output.FPSNum))
	}
	if output.FPSDen <= 0 {
		violations.add("output.fps_den", "out_of_range", "positive integer", fmt.Sprint(output.FPSDen))
	}
}

func validateFinalAudio(violations *CompiledRenderPlanV2ValidationErrors, plan *CompiledRenderPlanV2) {
	audio := plan.FinalAudio
	if audio.Mode != AudioModeFinalAudioCopy {
		violations.add("final_audio.mode", "unsupported_value", AudioModeFinalAudioCopy, audio.Mode)
	}
	if strings.TrimSpace(audio.AssetID) == "" {
		violations.add("final_audio.asset_id", "required", "asset_id", audio.AssetID)
	}
	if !isLowerSHA256(audio.SHA256) {
		violations.add("final_audio.sha256", "invalid_sha256", "64 lowercase hexadecimal characters", audio.SHA256)
	}
	if audio.SizeBytes <= 0 {
		violations.add("final_audio.size_bytes", "out_of_range", "positive bytes", fmt.Sprint(audio.SizeBytes))
	}
	if audio.Codec != "aac" {
		violations.add("final_audio.codec", "unsupported_value", "aac", audio.Codec)
	}
	if audio.SampleRateHz != 48_000 {
		violations.add("final_audio.sample_rate_hz", "unsupported_value", "48000", fmt.Sprint(audio.SampleRateHz))
	}
	if audio.Channels != 2 {
		violations.add("final_audio.channels", "unsupported_value", "2", fmt.Sprint(audio.Channels))
	}
	if audio.DurationUS <= 0 {
		violations.add("final_audio.duration_us", "out_of_range", "positive microseconds", fmt.Sprint(audio.DurationUS))
	} else if plan.DurationUS > 0 && !withinDuration(audio.DurationUS, plan.DurationUS, CompiledPlanV2DurationToleranceUS) {
		violations.add("final_audio.duration_us", "duration_mismatch", fmt.Sprintf("within %d microseconds of %d", CompiledPlanV2DurationToleranceUS, plan.DurationUS), fmt.Sprint(audio.DurationUS))
	}
	if audio.TimelineRevision != plan.TimelineRevision {
		violations.add("final_audio.timeline_revision", "timeline_revision_mismatch", fmt.Sprint(plan.TimelineRevision), fmt.Sprint(audio.TimelineRevision))
	}
	if audio.TimelineSHA256 != plan.TimelineSHA256 {
		violations.add("final_audio.timeline_sha256", "timeline_hash_mismatch", plan.TimelineSHA256, audio.TimelineSHA256)
	}
}

func validateAsset(violations *CompiledRenderPlanV2ValidationErrors, path string, asset AssetRefV2) {
	if source := asset.SourceCertificate; source != nil {
		if source.Validate() != nil || asset.Kind != "video" || source.SHA256 != asset.SHA256 || source.SizeBytes != asset.SizeBytes || source.Evidence.FrameCount != asset.FrameCount || source.DurationUS != asset.DurationUS || source.Evidence.Width != asset.Width || source.Evidence.Height != asset.Height || source.Evidence.ExtradataSHA256 != asset.ExtradataSHA256 {
			violations.add(path+".source_certificate", "source_evidence_mismatch", "complete certificate matching immutable source metadata", asset.AssetID)
		}
	}

	if strings.TrimSpace(asset.AssetID) == "" {
		violations.add(path+".asset_id", "required", "non-empty asset_id", asset.AssetID)
	}
	deferredDriveVideo := isDeferredDriveVideo(asset)
	if !deferredDriveVideo && !isLowerSHA256(asset.SHA256) {
		violations.add(path+".sha256", "invalid_sha256", "64 lowercase hexadecimal characters", asset.SHA256)
	}
	if asset.SizeBytes <= 0 && !deferredDriveVideo {
		violations.add(path+".size_bytes", "out_of_range", "positive bytes", fmt.Sprint(asset.SizeBytes))
	}
	if deferredDriveVideo && (strings.TrimSpace(asset.SHA256) != "" || asset.SizeBytes != 0) {
		if !isLowerSHA256(asset.SHA256) {
			violations.add(path+".sha256", "invalid_sha256", "64 lowercase hexadecimal characters when integrity metadata is present", asset.SHA256)
		}
		if asset.SizeBytes <= 0 {
			violations.add(path+".size_bytes", "out_of_range", "positive bytes when integrity metadata is present", fmt.Sprint(asset.SizeBytes))
		}
	}
	if asset.SourceKind != "" && asset.SourceKind != "drive" {
		violations.add(path+".source_kind", "unsupported_value", "drive", asset.SourceKind)
	}
	if asset.SourceKind == "drive" && !deferredDriveVideo {
		violations.add(path+".drive_file_id", "invalid_drive_source", "Drive video asset with drive_file_id", asset.DriveFileID)
	}
	if strings.TrimSpace(asset.Kind) == "" {
		violations.add(path+".kind", "required", "non-empty asset kind", asset.Kind)
	}
	if asset.DurationUS < 0 {
		violations.add(path+".duration_us", "out_of_range", "non-negative microseconds", fmt.Sprint(asset.DurationUS))
	}
	if asset.Width < 0 || asset.Height < 0 {
		violations.add(path, "invalid_dimensions", "non-negative width and height", fmt.Sprintf("%dx%d", asset.Width, asset.Height))
	}
	if asset.Kind == "video" || asset.Kind == "prepared_video_fragment" || asset.Kind == "final_audio" {
		if asset.DurationUS <= 0 {
			violations.add(path+".duration_us", "required", "positive microseconds for media assets", fmt.Sprint(asset.DurationUS))
		}
	}
}

func validateSegment(violations *CompiledRenderPlanV2ValidationErrors, path string, segment VideoSegmentV2, assets map[string]AssetRefV2, totalFrames int64, totalFramesOK bool, segmentIDs map[string]struct{}) {
	if strings.TrimSpace(segment.SegmentID) == "" {
		violations.add(path+".segment_id", "required", "non-empty segment_id", segment.SegmentID)
	} else if _, exists := segmentIDs[segment.SegmentID]; exists {
		violations.add(path+".segment_id", "duplicate", "unique segment_id", segment.SegmentID)
	} else {
		segmentIDs[segment.SegmentID] = struct{}{}
	}
	if strings.TrimSpace(segment.AssetID) == "" {
		violations.add(path+".asset_id", "required", "asset_id in assets[]", segment.AssetID)
	}
	asset, assetFound := assets[segment.AssetID]
	if !assetFound {
		violations.add(path+".asset_id", "unknown_reference", "an asset_id in assets[]", segment.AssetID)
	} else {
		deferredDriveVideo := isDeferredDriveVideo(asset)
		if !deferredDriveVideo && !isLowerSHA256(segment.SHA256) {
			violations.add(path+".sha256", "invalid_sha256", "64 lowercase hexadecimal characters", segment.SHA256)
		}
		if asset.Kind != "video" && asset.Kind != "prepared_video_fragment" {
			violations.add(path+".asset_id", "wrong_asset_kind", "video or prepared_video_fragment", asset.Kind)
		}
		if !deferredDriveVideo && segment.SHA256 != asset.SHA256 {
			violations.add(path+".sha256", "asset_hash_mismatch", asset.SHA256, segment.SHA256)
		}
		sourceDurationBound := assetSourceDurationUpperBoundUS(asset)
		if sourceEnd, ok := nonNegativeSum(segment.SourceInUS, segment.SourceDurationUS); !ok || sourceEnd > sourceDurationBound {
			violations.add(path, "source_range_out_of_bounds", fmt.Sprintf("source_in_us + source_duration_us <= %d", sourceDurationBound), fmt.Sprintf("%d + %d", segment.SourceInUS, segment.SourceDurationUS))
		}
	}
	if (segment.SourceStartFrame == nil) != (segment.SourceFrameCount == nil) {
		violations.add(path, "incomplete_source_frame_window", "source_start_frame and source_frame_count together", "one field is absent")
	} else if segment.SourceStartFrame != nil && segment.SourceFrameCount != nil {
		start, count := *segment.SourceStartFrame, *segment.SourceFrameCount
		if start < 0 {
			violations.add(path+".source_start_frame", "out_of_range", "non-negative source frame", fmt.Sprint(start))
		}
		if count <= 0 {
			violations.add(path+".source_frame_count", "out_of_range", "positive source frame count", fmt.Sprint(count))
		}
		end, endOK := nonNegativeSum(start, count)
		if !endOK {
			violations.add(path, "source_frame_range_overflow", "source_start_frame + source_frame_count within int64", "overflow")
		} else if assetFound && asset.FrameCount > 0 && end > asset.FrameCount {
			violations.add(path, "source_range_out_of_bounds", fmt.Sprintf("source frame end <= %d", asset.FrameCount), fmt.Sprintf("[%d,%d)", start, end))
		}
		if assetFound {
			certificate := asset.SourceCertificate
			if certificate == nil || certificate.Validate() != nil || certificate.SHA256 != asset.SHA256 || certificate.SizeBytes != asset.SizeBytes {
				violations.add(path, "source_frame_certificate_required", "valid certificate for the referenced asset", "missing or mismatched certificate")
			} else if endOK && start >= 0 && count > 0 {
				startUS, startOK := certifiedCFRMicrosecondsAtFrame(start, certificate.Evidence.FPSNum, certificate.Evidence.FPSDen)
				endUS, timeEndOK := certifiedCFRMicrosecondsAtFrame(end, certificate.Evidence.FPSNum, certificate.Evidence.FPSDen)
				if !startOK || !timeEndOK || end > certificate.Evidence.FrameCount || !withinDuration(segment.SourceInUS, startUS, 1) || !withinDuration(segment.SourceDurationUS, endUS-startUS, 1) {
					violations.add(path, "source_frame_time_mismatch", "microsecond range matching the certified half-open source frame window", fmt.Sprintf("frames=[%d,%d) time=[%d,%d)", start, end, segment.SourceInUS, segment.SourceInUS+segment.SourceDurationUS))
				}
			}
		}
	}
	if segment.TimelineStartFrame < 0 {
		violations.add(path+".timeline_start_frame", "out_of_range", "non-negative frame", fmt.Sprint(segment.TimelineStartFrame))
	}
	if segment.FrameCount <= 0 {
		violations.add(path+".frame_count", "out_of_range", "positive frame count", fmt.Sprint(segment.FrameCount))
	}
	if segment.SourceInUS < 0 {
		violations.add(path+".source_in_us", "out_of_range", "non-negative microseconds", fmt.Sprint(segment.SourceInUS))
	}
	if segment.SourceDurationUS <= 0 {
		violations.add(path+".source_duration_us", "out_of_range", "positive microseconds", fmt.Sprint(segment.SourceDurationUS))
	}
	if endFrame, ok := nonNegativeSum(segment.TimelineStartFrame, segment.FrameCount); !ok {
		violations.add(path, "timeline_range_overflow", "timeline_start_frame + frame_count within int64", "overflow")
	} else if totalFramesOK && endFrame > totalFrames {
		violations.add(path, "timeline_out_of_bounds", fmt.Sprintf("timeline end <= %d frames", totalFrames), fmt.Sprint(endFrame))
	}
}

func certifiedCFRMicrosecondsAtFrame(frame int64, fpsNum, fpsDen int) (int64, bool) {
	if frame < 0 || fpsNum <= 0 || fpsDen <= 0 {
		return 0, false
	}
	numerator := new(big.Int).Mul(big.NewInt(frame), big.NewInt(int64(fpsDen)))
	numerator.Mul(numerator, big.NewInt(1_000_000))
	denominator := big.NewInt(int64(fpsNum))
	numerator.Add(numerator, new(big.Int).Rsh(new(big.Int).Set(denominator), 1))
	numerator.Quo(numerator, denominator)
	if !numerator.IsInt64() {
		return 0, false
	}
	return numerator.Int64(), true
}

// assetSourceDurationUpperBoundUS preserves the exact frame boundary for a
// certified CFR source. DurationUS is stored as floor(frame_count / fps),
// while segment windows may be rounded up to the next integer microsecond.
// Permit that representation-only microsecond only when the source
// certificate proves the frame count and rational frame rate. Uncertified
// assets retain the strict integer duration bound.
func assetSourceDurationUpperBoundUS(asset AssetRefV2) int64 {
	certificate := asset.SourceCertificate
	if certificate == nil || certificate.Validate() != nil || asset.Kind != "video" ||
		certificate.SHA256 != asset.SHA256 || certificate.SizeBytes != asset.SizeBytes ||
		certificate.DurationUS != asset.DurationUS || certificate.Evidence.FrameCount != asset.FrameCount {
		return asset.DurationUS
	}
	frameRateNum := certificate.Evidence.FPSNum
	frameRateDen := certificate.Evidence.FPSDen
	if frameRateNum <= 0 || frameRateDen <= 0 {
		return asset.DurationUS
	}

	numerator := new(big.Int).Mul(big.NewInt(certificate.Evidence.FrameCount), big.NewInt(int64(frameRateDen)))
	numerator.Mul(numerator, big.NewInt(1_000_000))
	denominator := big.NewInt(int64(frameRateNum))
	quotient, remainder := new(big.Int), new(big.Int)
	quotient.QuoRem(numerator, denominator, remainder)
	if remainder.Sign() != 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if !quotient.IsInt64() {
		return asset.DurationUS
	}
	upperBound := quotient.Int64()
	if upperBound < asset.DurationUS || upperBound-asset.DurationUS > 1 {
		return asset.DurationUS
	}
	return upperBound
}

func validateStockPoolSlot(violations *CompiledRenderPlanV2ValidationErrors, path string, segment VideoSegmentV2, totalFrames int64, totalFramesOK bool, segmentIDs map[string]struct{}) {
	if strings.TrimSpace(segment.SegmentID) == "" {
		violations.add(path+".segment_id", "required", "non-empty string", segment.SegmentID)
	} else if _, exists := segmentIDs[segment.SegmentID]; exists {
		violations.add(path+".segment_id", "duplicate", "unique segment_id", segment.SegmentID)
	} else {
		segmentIDs[segment.SegmentID] = struct{}{}
	}
	if segment.AssetID != "" || segment.SHA256 != "" {
		violations.add(path, "stock_pool_slot_has_source", "no producer-selected asset or hash", segment.AssetID)
	}
	if segment.SourceInUS != 0 || segment.SourceDurationUS != 0 {
		violations.add(path, "stock_pool_slot_has_source_range", "zero source range; Master chooses source", fmt.Sprintf("%d + %d", segment.SourceInUS, segment.SourceDurationUS))
	}
	if segment.TimelineStartFrame < 0 {
		violations.add(path+".timeline_start_frame", "out_of_range", "non-negative frame", fmt.Sprint(segment.TimelineStartFrame))
	}
	if segment.FrameCount <= 0 {
		violations.add(path+".frame_count", "out_of_range", "positive frame count", fmt.Sprint(segment.FrameCount))
	}
	if endFrame, ok := nonNegativeSum(segment.TimelineStartFrame, segment.FrameCount); !ok {
		violations.add(path, "timeline_range_overflow", "timeline_start_frame + frame_count within int64", "overflow")
	} else if totalFramesOK && endFrame > totalFrames {
		violations.add(path, "timeline_out_of_bounds", fmt.Sprintf("timeline end <= %d frames", totalFrames), fmt.Sprint(endFrame))
	}
}

func isDeferredDriveVideo(asset AssetRefV2) bool {
	if asset.Kind != "video" {
		return false
	}
	if asset.SourceKind == "drive" && strings.TrimSpace(asset.DriveFileID) != "" {
		return true
	}
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(asset.AssetID)), "drive:")
}

func (e *CompiledRenderPlanV2ValidationErrors) add(path, issue, expected, observed string) {
	*e = append(*e, CompiledRenderPlanV2ValidationError{
		Path: path, Issue: issue, Expected: expected, Observed: observed,
	})
}

func isLowerSHA256(value string) bool {
	if len(value) != 64 || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func withinDuration(left, right, tolerance int64) bool {
	if left >= right {
		return left-right <= tolerance
	}
	return right-left <= tolerance
}

func nonNegativeSum(left, right int64) (int64, bool) {
	if left < 0 || right < 0 || left > int64(^uint64(0)>>1)-right {
		return 0, false
	}
	return left + right, true
}

func outputFrameCount(durationUS int64, fpsNum, fpsDen int) (int64, bool) {
	if durationUS <= 0 || fpsNum <= 0 || fpsDen <= 0 {
		return 0, false
	}
	numerator := new(big.Int).Mul(big.NewInt(durationUS), big.NewInt(int64(fpsNum)))
	denominator := new(big.Int).Mul(big.NewInt(int64(fpsDen)), big.NewInt(1_000_000))
	quotient, remainder := new(big.Int).QuoRem(numerator, denominator, new(big.Int))
	if remainder.Sign() > 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if !quotient.IsInt64() {
		return 0, false
	}
	return quotient.Int64(), true
}
