package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func validPlanForValidation() *CompiledRenderPlanV2 {
	plan := testCompiledRenderPlanV2()
	// The canonical fixture uses a source offset of 33.2s, so provide a
	// source asset long enough to contain that trim window. Validation also
	// requires the timeline binding to be a real SHA256 value.
	plan.Assets[0].DurationUS = 40_000_000
	plan.TimelineSHA256 = strings.Repeat("c", 64)
	plan.FinalAudio.TimelineSHA256 = plan.TimelineSHA256
	return plan
}

func canonicalPlanForValidation(t *testing.T) ([]byte, *CompiledRenderPlanV2) {
	t.Helper()
	plan := validPlanForValidation()
	data, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatalf("CanonicalJSON: %v", err)
	}
	return data, plan
}

func requireValidationPath(t *testing.T, err error, wantPath string) {
	t.Helper()
	if err == nil {
		t.Fatalf("validation returned nil, want violation at %s", wantPath)
	}
	var violations CompiledRenderPlanV2ValidationErrors
	if !errors.As(err, &violations) {
		t.Fatalf("error type = %T, want CompiledRenderPlanV2ValidationErrors: %v", err, err)
	}
	for _, violation := range violations {
		if violation.Path == wantPath {
			return
		}
	}
	t.Fatalf("validation paths = %v, want %s", validationPaths(violations), wantPath)
}

func validationPaths(violations CompiledRenderPlanV2ValidationErrors) []string {
	paths := make([]string, 0, len(violations))
	for _, violation := range violations {
		paths = append(paths, violation.Path)
	}
	return paths
}

func TestValidateCompiledRenderPlanV2_AcceptsValidPlan(t *testing.T) {
	plan := validPlanForValidation()
	if err := ValidateCompiledRenderPlanV2(plan); err != nil {
		t.Fatalf("valid plan rejected: %v", err)
	}
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatalf("CanonicalJSON: %v", err)
	}
	decoded, err := DecodeCompiledRenderPlanV2(canonical)
	if err != nil {
		t.Fatalf("DecodeCompiledRenderPlanV2: %v", err)
	}
	if decoded.PlanVersion != CompiledPlanVersionV2 || decoded.FinalAudio.Mode != AudioModeFinalAudioCopy {
		t.Fatalf("decoded plan identity = %+v", decoded)
	}
}

func TestPreparedFragmentCanBeMaterializedAtMultipleTimelinePlacements(t *testing.T) {
	const videoSHA = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	const audioSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	events := make([]map[string]any, 0, 10)
	for i := int64(0); i < 10; i++ {
		events = append(events, map[string]any{
			"asset_id": "prepared-fragment-01", "timeline_start_ms": i * 4_000,
			"source_start_ms": 0, "duration_ms": 1_000,
		})
	}
	renderManifest := map[string]any{
		"schema": "velox.render-manifest.v1",
		"canvas": map[string]any{"width": 1920, "height": 1080, "fps_num": 30, "fps_den": 1, "pixel_format": "yuv420p"},
		"assets": []map[string]any{
			{"id": "prepared-fragment-01", "uri": "velox-asset://prepared-fragment-01", "kind": "video", "sha256": videoSHA, "size_bytes": 4096, "duration_ms": 1_000},
			{"id": "voice-a", "uri": "velox-asset://voice-a", "kind": "audio", "sha256": strings.Repeat("b", 64), "size_bytes": 8192, "duration_ms": 40_000},
			{"id": "audio-master", "uri": "velox-asset://audio-master", "kind": "final_audio", "format": "audio/mp4", "sha256": audioSHA, "size_bytes": 8192, "duration_ms": 40_000},
		},
		"tracks": []map[string]any{
			{"id": "main", "kind": "video", "events": events},
			{"id": "voice", "kind": "voiceover", "events": []map[string]any{{"asset_id": "voice-a", "timeline_start_ms": 0, "duration_ms": 40_000}}},
		},
		"output": map[string]any{"container": "mp4", "video_codec": "h264", "audio_codec": "aac", "audio_sample_rate": 48_000, "audio_channels": 2},
	}
	plan, err := CompileRenderPlanV2FromManifest(renderManifest)
	if err != nil {
		t.Fatalf("compile render plan with repeated fragment references: %v", err)
	}
	if len(plan.VideoTracks) != 1 || len(plan.VideoTracks[0].Segments) != 10 {
		t.Fatalf("compiled segments = %+v, want 10 placements", plan.VideoTracks)
	}
	assetIndex := -1
	for i := range plan.Assets {
		if plan.Assets[i].AssetID == "prepared-fragment-01" {
			assetIndex = i
			break
		}
	}
	if assetIndex < 0 {
		t.Fatalf("compiled assets do not contain prepared fragment: %+v", plan.Assets)
	}

	manifest := PreparedVideoFragmentManifestV1{
		SchemaVersion: PreparedVideoFragmentSchemaVersionV1,
		ArtifactID:    "prepared-fragment-01", AssetKey: "prepared-fragment-key-01",
		SHA256: videoSHA, SizeBytes: 4096,
		ProfileID:  "VELOCITY_H264_MAIN_1080P30_V1",
		DurationUS: 1_000_000, FrameCount: 30,
		TimelineRevision: plan.TimelineRevision, TimelineSHA256: plan.TimelineSHA256,
		// The prepared artifact was originally rendered at one of the ten
		// timeline positions. Its content identity must remain reusable at the
		// other placements in the materialized plan.
		TimelineStartFrame: 360,
		FirstFrameKeyframe: true, ClosedGOP: true,
	}
	preparedAsset, err := manifest.AssetRefV2("video/mp4")
	if err != nil {
		t.Fatalf("manifest AssetRefV2: %v", err)
	}
	plan.Assets[assetIndex] = preparedAsset

	if err := ValidateCompiledRenderPlanV2(plan); err != nil {
		t.Fatalf("plan with repeated prepared-fragment placements rejected: %v", err)
	}
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatalf("materialize canonical plan: %v", err)
	}
	materialized, err := DecodeCompiledRenderPlanV2(canonical)
	if err != nil {
		t.Fatalf("decode materialized plan: %v", err)
	}
	if len(materialized.VideoTracks) != 1 || len(materialized.VideoTracks[0].Segments) != 10 {
		t.Fatalf("materialized segments = %+v, want 10 placements", materialized.VideoTracks)
	}
	if materialized.Assets[1].Kind != "prepared_video_fragment" || materialized.Assets[1].TimelineStartFrame != manifest.TimelineStartFrame {
		t.Fatalf("materialized prepared asset = %+v, want manifest timeline start %d", materialized.Assets[1], manifest.TimelineStartFrame)
	}
	if got := materialized.VideoTracks[0].Segments[3].TimelineStartFrame; got != manifest.TimelineStartFrame {
		t.Fatalf("placement 3 starts at frame %d, want the manifest's original frame %d", got, manifest.TimelineStartFrame)
	}
}

func TestValidateCompiledRenderPlanV2_AcceptsFolderStockPoolWithoutProducerSegments(t *testing.T) {
	plan := validPlanForValidation()
	plan.VideoTracks[0].Segments = []VideoSegmentV2{{SegmentID: "stock-window-1", StockPoolSlot: true, TimelineStartFrame: 0, FrameCount: 1800}}
	plan.StockPool = &StockPoolV2{SourceKind: "drive", DriveFolderID: "folder-123", Selection: "shuffle"}
	if err := ValidateCompiledRenderPlanV2(plan); err != nil {
		t.Fatalf("folder stock pool rejected: %v", err)
	}
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeCompiledRenderPlanV2(canonical); err != nil {
		t.Fatalf("decode folder stock pool: %v", err)
	}
	plan.VideoTracks[0].Segments = nil
	requireValidationPath(t, ValidateCompiledRenderPlanV2(plan), "video_tracks")
}

func TestValidateCompiledRenderPlanV2_AcceptsDeferredDriveStockWithoutProducerHash(t *testing.T) {
	plan := validPlanForValidation()
	video := &plan.Assets[0]
	video.AssetID = "drive:stock-file-01"
	video.AssetKey = "drive:stock-file-01"
	video.SourceKind = "drive"
	video.DriveFileID = "stock-file-01"
	video.SHA256 = ""
	video.SizeBytes = 0
	video.Kind = "video"
	plan.VideoTracks[0].Segments[0].AssetID = video.AssetID
	plan.VideoTracks[0].Segments[0].SHA256 = ""
	if err := ValidateCompiledRenderPlanV2(plan); err != nil {
		t.Fatalf("deferred Drive stock plan rejected: %v", err)
	}
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeCompiledRenderPlanV2(canonical); err != nil {
		t.Fatalf("canonical Drive stock plan failed strict decode: %v", err)
	}
}

func TestValidateCompiledRenderPlanV2_RequiresDeferredDriveIntegrityAsPair(t *testing.T) {
	tests := []struct {
		name string
		sha  string
		size int64
		path string
	}{
		{name: "hash without size", sha: strings.Repeat("a", 64), path: "assets[0].size_bytes"},
		{name: "size without hash", size: 12, path: "assets[0].sha256"},
		{name: "malformed hash", sha: "not-a-hash", size: 12, path: "assets[0].sha256"},
		{name: "negative size", size: -1, path: "assets[0].sha256"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plan := validPlanForValidation()
			asset := &plan.Assets[0]
			asset.AssetID = "drive:stock-file-01"
			asset.AssetKey = "drive:stock-file-01"
			asset.SourceKind = "drive"
			asset.DriveFileID = "stock-file-01"
			asset.Kind = "video"
			asset.SHA256 = test.sha
			asset.SizeBytes = test.size
			plan.VideoTracks[0].Segments[0].AssetID = asset.AssetID
			plan.VideoTracks[0].Segments[0].SHA256 = asset.SHA256
			requireValidationPath(t, ValidateCompiledRenderPlanV2(plan), test.path)
		})
	}
}

func TestValidateCompiledRenderPlanV2_RejectsCoreContractViolations(t *testing.T) {
	tests := []struct {
		name   string
		path   string
		mutate func(*CompiledRenderPlanV2)
	}{
		{"version", "plan_version", func(plan *CompiledRenderPlanV2) { plan.PlanVersion = 1 }},
		{"timeline revision", "timeline_revision", func(plan *CompiledRenderPlanV2) { plan.TimelineRevision = 0 }},
		{"timeline hash", "timeline_sha256", func(plan *CompiledRenderPlanV2) { plan.TimelineSHA256 = "bad" }},
		{"duration", "duration_us", func(plan *CompiledRenderPlanV2) { plan.DurationUS = 0 }},
		{"output width", "output.width", func(plan *CompiledRenderPlanV2) { plan.Output.Width = 0 }},
		{"output fps", "output.fps_den", func(plan *CompiledRenderPlanV2) { plan.Output.FPSDen = 0 }},
		{"audio mode", "final_audio.mode", func(plan *CompiledRenderPlanV2) { plan.FinalAudio.Mode = "AUDIO_MIX" }},
		{"audio codec", "final_audio.codec", func(plan *CompiledRenderPlanV2) { plan.FinalAudio.Codec = "opus" }},
		{"audio sample rate", "final_audio.sample_rate_hz", func(plan *CompiledRenderPlanV2) { plan.FinalAudio.SampleRateHz = 44_100 }},
		{"audio channels", "final_audio.channels", func(plan *CompiledRenderPlanV2) { plan.FinalAudio.Channels = 1 }},
		{"audio hash", "final_audio.sha256", func(plan *CompiledRenderPlanV2) { plan.FinalAudio.SHA256 = "bad" }},
		{"audio timeline revision", "final_audio.timeline_revision", func(plan *CompiledRenderPlanV2) { plan.FinalAudio.TimelineRevision++ }},
		{"audio timeline hash", "final_audio.timeline_sha256", func(plan *CompiledRenderPlanV2) { plan.FinalAudio.TimelineSHA256 = "other" }},
		{"audio duration", "final_audio.duration_us", func(plan *CompiledRenderPlanV2) { plan.FinalAudio.DurationUS += CompiledPlanV2DurationToleranceUS + 1 }},
		{"asset hash", "assets[0].sha256", func(plan *CompiledRenderPlanV2) { plan.Assets[0].SHA256 = "bad" }},
		{"segment hash binding", "video_tracks[0].segments[0].sha256", func(plan *CompiledRenderPlanV2) { plan.VideoTracks[0].Segments[0].SHA256 = strings.Repeat("c", 64) }},
		{"segment source offset", "video_tracks[0].segments[0].source_range_out_of_bounds", func(plan *CompiledRenderPlanV2) { plan.VideoTracks[0].Segments[0].SourceInUS = 40_000_000 }},
		{"segment frame count", "video_tracks[0].segments[0].frame_count", func(plan *CompiledRenderPlanV2) { plan.VideoTracks[0].Segments[0].FrameCount = 0 }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plan := validPlanForValidation()
			test.mutate(plan)
			err := ValidateCompiledRenderPlanV2(plan)
			if test.path == "video_tracks[0].segments[0].source_range_out_of_bounds" {
				if err == nil || !strings.Contains(err.Error(), "source_range_out_of_bounds") {
					t.Fatalf("source range error = %v", err)
				}
				return
			}
			requireValidationPath(t, err, test.path)
		})
	}
}

func TestValidateCompiledRenderPlanV2_RequiresCompleteBoundedSourceFrameWindow(t *testing.T) {
	plan := validPlanForValidation()
	start := int64(3)
	plan.VideoTracks[0].Segments[0].SourceStartFrame = &start
	plan.Assets[0].FrameCount = 100
	if err := ValidateCompiledRenderPlanV2(plan); err == nil || !strings.Contains(err.Error(), "incomplete_source_frame_window") {
		t.Fatalf("partial source frame window error = %v", err)
	}

	count := int64(98)
	plan.VideoTracks[0].Segments[0].SourceFrameCount = &count
	if err := ValidateCompiledRenderPlanV2(plan); err == nil || !strings.Contains(err.Error(), "source_range_out_of_bounds") {
		t.Fatalf("out-of-bounds source frame window error = %v", err)
	}
}

func TestValidateCompiledRenderPlanV2_BindsFrameWindowToCertificateAndTimeFields(t *testing.T) {
	plan := validPlanForValidation()
	source := sourceCertificateFixture(t)
	asset := &plan.Assets[0]
	asset.SHA256 = source.SHA256
	asset.SizeBytes = source.SizeBytes
	asset.DurationUS = source.DurationUS
	asset.FrameCount = source.Evidence.FrameCount
	asset.Width = source.Evidence.Width
	asset.Height = source.Evidence.Height
	asset.ProfileID = CanonicalVideoProfileV1Default.StreamProfile()
	asset.FirstFrameKeyframe = true
	asset.ClosedGOP = true
	asset.ExtradataSHA256 = source.Evidence.ExtradataSHA256
	asset.SourceCertificate = &source
	segment := &plan.VideoTracks[0].Segments[0]
	segment.SHA256 = source.SHA256
	segment.SourceInUS = 0
	segment.SourceDurationUS = 1_000_000
	start, count := int64(0), int64(24)
	segment.SourceStartFrame = &start
	segment.SourceFrameCount = &count

	if err := ValidateCompiledRenderPlanV2(plan); err != nil {
		t.Fatalf("matching certified frame/time window rejected: %v", err)
	}
	count = 23
	if err := ValidateCompiledRenderPlanV2(plan); err == nil || !strings.Contains(err.Error(), "source_frame_time_mismatch") {
		t.Fatalf("mismatched frame/time window error = %v", err)
	}
}

func TestCertifiedCFRMicrosecondsAtFrameUsesRationalRateAndRejectsOverflow(t *testing.T) {
	// 30000/1001 fps has non-integral microsecond frame boundaries. The wire
	// representation rounds each boundary to the nearest microsecond.
	got, ok := certifiedCFRMicrosecondsAtFrame(30_000, 30_000, 1_001)
	if !ok || got != 1_001_000_000 {
		t.Fatalf("30,000-frame boundary = (%d, %t), want (1001000000, true)", got, ok)
	}
	if _, ok := certifiedCFRMicrosecondsAtFrame(int64(^uint64(0)>>1), 1, 1); ok {
		t.Fatal("overflowing frame-to-time conversion accepted")
	}
}

func TestValidateCompiledRenderPlanV2_RejectsReferencesAndBounds(t *testing.T) {
	tests := []struct {
		name   string
		path   string
		mutate func(*CompiledRenderPlanV2)
	}{
		{"missing final audio asset", "final_audio.asset_id", func(plan *CompiledRenderPlanV2) { plan.FinalAudio.AssetID = "missing-audio" }},
		{"wrong final audio kind", "final_audio.asset_id", func(plan *CompiledRenderPlanV2) { plan.Assets[1].Kind = "video" }},
		{"missing segment asset", "video_tracks[0].segments[0].asset_id", func(plan *CompiledRenderPlanV2) { plan.VideoTracks[0].Segments[0].AssetID = "missing-video" }},
		{"wrong segment kind", "video_tracks[0].segments[0].asset_id", func(plan *CompiledRenderPlanV2) { plan.Assets[0].Kind = "audio" }},
		{"timeline beyond output", "video_tracks[0].segments[0]", func(plan *CompiledRenderPlanV2) {
			plan.VideoTracks[0].Segments[0].TimelineStartFrame = 1_799
			plan.VideoTracks[0].Segments[0].FrameCount = 2
		}},
		{"duplicate asset", "assets[1].asset_id", func(plan *CompiledRenderPlanV2) { plan.Assets[1].AssetID = plan.Assets[0].AssetID }},
		{"duplicate segment", "video_tracks[1].segments[0].segment_id", func(plan *CompiledRenderPlanV2) {
			plan.VideoTracks = append(plan.VideoTracks, VideoTrackV2{TrackID: "second", Segments: []VideoSegmentV2{plan.VideoTracks[0].Segments[0]}})
		}},
		{"empty track", "video_tracks[0].segments", func(plan *CompiledRenderPlanV2) { plan.VideoTracks[0].Segments = nil }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plan := validPlanForValidation()
			test.mutate(plan)
			err := ValidateCompiledRenderPlanV2(plan)
			if err == nil || !strings.Contains(err.Error(), test.path) {
				t.Fatalf("validation error = %v, want path/issue containing %q", err, test.path)
			}
		})
	}
}

func TestDecodeCompiledRenderPlanV2_RejectsUnknownAndTrailingJSON(t *testing.T) {
	canonical, _ := canonicalPlanForValidation(t)
	cases := []struct {
		name string
		data string
	}{
		{
			name: "unknown root field",
			data: string(canonical[:len(canonical)-1]) + `,"unexpected":true}`,
		},
		{
			name: "unknown nested field",
			data: strings.Replace(string(canonical), `"output":{"container":"mp4"`, `"output":{"unexpected":true,"container":"mp4"`, 1),
		},
		{
			name: "duplicate root field",
			data: string(canonical[:len(canonical)-1]) + `,"plan_version":2}`,
		},
		{
			name: "trailing json value",
			data: string(canonical) + `{}`,
		},
		{
			name: "non-canonical whitespace",
			data: "\n" + string(canonical),
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if _, err := DecodeCompiledRenderPlanV2([]byte(test.data)); err == nil {
				t.Fatal("invalid document was accepted")
			}
		})
	}
}

func TestValidateCompiledRenderPlanV2Payload_VerifiesExactEnvelopeSHA(t *testing.T) {
	canonical, _ := canonicalPlanForValidation(t)
	sum := sha256.Sum256(canonical)
	validSHA := hex.EncodeToString(sum[:])
	validPayload := map[string]interface{}{
		PayloadKeyCompiledRenderPlanJSON: string(canonical),
		PayloadKeyCompiledRenderPlanSHA:  validSHA,
	}
	if err := ValidateCompiledRenderPlanV2Payload(validPayload); err != nil {
		t.Fatalf("valid envelope rejected: %v", err)
	}

	cases := []struct {
		name    string
		payload map[string]interface{}
	}{
		{"missing json", map[string]interface{}{PayloadKeyCompiledRenderPlanSHA: validSHA}},
		{"missing sha", map[string]interface{}{PayloadKeyCompiledRenderPlanJSON: string(canonical)}},
		{"wrong json type", map[string]interface{}{PayloadKeyCompiledRenderPlanJSON: 42, PayloadKeyCompiledRenderPlanSHA: validSHA}},
		{"wrong sha type", map[string]interface{}{PayloadKeyCompiledRenderPlanJSON: string(canonical), PayloadKeyCompiledRenderPlanSHA: 42}},
		{"malformed sha", map[string]interface{}{PayloadKeyCompiledRenderPlanJSON: string(canonical), PayloadKeyCompiledRenderPlanSHA: "not-a-sha"}},
		{"mismatched sha", map[string]interface{}{PayloadKeyCompiledRenderPlanJSON: string(canonical), PayloadKeyCompiledRenderPlanSHA: strings.Repeat("f", 64)}},
		{"legacy absent", map[string]interface{}{"job_id": "legacy"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			err := ValidateCompiledRenderPlanV2Payload(test.payload)
			if test.name == "legacy absent" {
				if err != nil {
					t.Fatalf("legacy payload rejected: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("invalid envelope accepted")
			}
		})
	}
}

func TestValidateCompiledRenderPlanV2PayloadRejectsHashOfNonCanonicalDocument(t *testing.T) {
	canonical, _ := canonicalPlanForValidation(t)
	nonCanonical := "\n" + string(canonical)
	sum := sha256.Sum256([]byte(nonCanonical))
	payload := map[string]interface{}{
		PayloadKeyCompiledRenderPlanJSON: nonCanonical,
		PayloadKeyCompiledRenderPlanSHA:  hex.EncodeToString(sum[:]),
	}
	if err := ValidateCompiledRenderPlanV2Payload(payload); err == nil {
		t.Fatal("non-canonical document with matching hash was accepted")
	}
}

func TestValidateCompiledRenderPlanV2_AcceptsDurationAtToleranceBoundary(t *testing.T) {
	plan := validPlanForValidation()
	plan.FinalAudio.DurationUS += CompiledPlanV2DurationToleranceUS
	plan.Assets[1].DurationUS = plan.FinalAudio.DurationUS
	if err := ValidateCompiledRenderPlanV2(plan); err != nil {
		t.Fatalf("duration at tolerance boundary rejected: %v", err)
	}
}
