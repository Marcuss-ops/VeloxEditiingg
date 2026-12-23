package executors

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"velox-shared/contract"
	"velox-worker-agent/internal/chunkfactory"
	"velox-worker-agent/internal/executor"
	"velox-worker-agent/internal/publisher"
	"velox-worker-agent/internal/runtimeassets"
	"velox-worker-agent/internal/telemetry"
	"velox-worker-agent/pkg/logger"
	"velox-worker-agent/pkg/storage"
	"velox-worker-agent/pkg/video/pipeline"
	"velox-worker-agent/pkg/video/plan"
)

func useSuccessfulFinalMediaProbe(t *testing.T) {
	t.Helper()
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		return publisher.MediaProbe{
			HasVideo: true, HasAudio: true, VideoDurationSec: 1, AudioDurationSec: 1,
			VideoFrameCountExact: true, VideoTrackCount: 1, AudioTrackCount: 1,
			VideoCodec: "h264", VideoProfile: "High", VideoLevel: 40, VideoPixelFormat: "yuv420p",
			VideoTimeBaseNum: 1, VideoTimeBaseDen: 90000, VideoBFrames: 0,
			VideoExtradataHash: contract.CanonicalVideoExtradataSHA256,
			VideoFrameCount:    24, Width: 1920, Height: 1080, VideoFPSNum: 24, VideoFPSDen: 1,
			AudioCodec: "aac",
		}, nil
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })
}

func TestTimeBaseIsAtLeastAsPrecise(t *testing.T) {
	if !timeBaseIsAtLeastAsPrecise(1, 1_000_000, 1, 90_000) {
		t.Fatal("1/1,000,000 must be accepted as finer than canonical 1/90,000")
	}
	if !timeBaseIsAtLeastAsPrecise(1, 90_000, 1, 90_000) {
		t.Fatal("identical time base must be accepted")
	}
	if timeBaseIsAtLeastAsPrecise(1, 45_000, 1, 90_000) {
		t.Fatal("coarser 1/45,000 time base must be rejected")
	}
	if timeBaseIsAtLeastAsPrecise(0, 90_000, 1, 90_000) {
		t.Fatal("invalid observed time base must be rejected")
	}
}

func TestVerifyFinalVideoOutputRejectsWrongDecodedFrameCount(t *testing.T) {
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		return publisher.MediaProbe{
			HasVideo: true, HasAudio: true, VideoTrackCount: 1, AudioTrackCount: 1,
			VideoFrameCount: 23, VideoFrameCountExact: true,
			VideoDurationSec: 1, AudioDurationSec: 1, VideoCodec: "h264", VideoProfile: "High", VideoLevel: 40,
			VideoPixelFormat: "yuv420p", VideoFPSNum: 24, VideoFPSDen: 1,
			VideoTimeBaseNum: 1, VideoTimeBaseDen: 90000, Width: 1920, Height: 1080, AudioCodec: "aac",
		}, nil
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })

	plan := copyOnlyPlan(strings.Repeat("a", 64), strings.Repeat("b", 64), 100, 100)
	profile, err := validateCopyOnlyProfile(plan)
	if err != nil {
		t.Fatal(err)
	}
	_, err = verifyFinalVideoOutput(context.Background(), "unused-by-probe-stub", plan, profile, pipeline.RenderMetrics{Frames: 24})
	if err == nil || !strings.Contains(err.Error(), "exact frame count mismatch") {
		t.Fatalf("output verification error = %v, want exact decoded frame count rejection", err)
	}
}

func TestVerifyFinalVideoOutputKeepsMuxerFactsWhenProbeIsKilled(t *testing.T) {
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		return publisher.MediaProbe{}, publisher.ErrProbeKilled
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })

	plan := copyOnlyPlan(strings.Repeat("a", 64), strings.Repeat("b", 64), 100, 100)
	profile, err := validateCopyOnlyProfile(plan)
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := verifyFinalVideoOutput(context.Background(), "output.mp4", plan, profile, pipeline.RenderMetrics{Frames: 24})
	if err != nil {
		t.Fatalf("infrastructure probe failure rejected native mux facts: %v", err)
	}
	if metadata.Probe != "native_muxer" || metadata.ProbeStatus != "PROBE_SKIPPED_MUXER_CERTIFIED" || metadata.FrameCount != 24 || metadata.VideoDurationUS != plan.DurationUS {
		t.Fatalf("fallback metadata = %+v", metadata)
	}
}

func TestVerifyFinalVideoOutputKeepsPlanFactsWhenMuxerFrameCountIsUnavailable(t *testing.T) {
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		return publisher.MediaProbe{}, publisher.ErrProbeTimeout
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })

	plan := copyOnlyPlan(strings.Repeat("a", 64), strings.Repeat("b", 64), 100, 100)
	profile, err := validateCopyOnlyProfile(plan)
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := verifyFinalVideoOutput(context.Background(), "output.mp4", plan, profile, pipeline.RenderMetrics{})
	if err != nil {
		t.Fatalf("unavailable aggregate frame count rejected plan-certified output: %v", err)
	}
	if metadata.Probe != "native_muxer" || metadata.FrameCount != 24 || metadata.ProbeStatus != "PROBE_SKIPPED_MUXER_CERTIFIED" {
		t.Fatalf("fallback metadata = %+v", metadata)
	}
}

func TestVerifyFinalVideoOutputRejectsMuxerFrameCountMismatchOnProbeFailure(t *testing.T) {
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		return publisher.MediaProbe{}, publisher.ErrProbeKilled
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })

	plan := copyOnlyPlan(strings.Repeat("a", 64), strings.Repeat("b", 64), 100, 100)
	profile, err := validateCopyOnlyProfile(plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifyFinalVideoOutput(context.Background(), "output.mp4", plan, profile, pipeline.RenderMetrics{Frames: 23}); err == nil || !strings.Contains(err.Error(), "independent output ffprobe failed") {
		t.Fatalf("muxer frame count mismatch = %v, want fail-closed output validation", err)
	}
}

func TestVerifyFinalVideoOutputDoesNotSkipDeterministicProbeFailure(t *testing.T) {
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		return publisher.MediaProbe{}, errors.New("invalid MP4 stream")
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })

	plan := copyOnlyPlan(strings.Repeat("a", 64), strings.Repeat("b", 64), 100, 100)
	profile, err := validateCopyOnlyProfile(plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifyFinalVideoOutput(context.Background(), "output.mp4", plan, profile, pipeline.RenderMetrics{Frames: 24}); err == nil || !strings.Contains(err.Error(), "independent output ffprobe failed") {
		t.Fatalf("deterministic probe failure = %v, want fail-closed output validation", err)
	}
}

func TestWorkerReceiptVerifierRejectsTamperingAndExpiry(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	plan := copyOnlyPlan(strings.Repeat("a", 64), strings.Repeat("b", 64), 100, 100)
	now := time.Now().UTC()
	receipt, err := contract.NewCertifiedPlanReceiptV1(plan, "1.0.0", "master-key", now.Add(time.Minute), privateKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyCertifiedPlanReceipt(receipt, plan, publicKey, "master-key", now); err != nil {
		t.Fatalf("valid receipt rejected: %v", err)
	}
	if err := verifyCertifiedPlanReceipt(receipt, plan, publicKey, "other-key", now); err == nil {
		t.Fatal("receipt signed by an untrusted key id was accepted")
	}
	if err := verifyCertifiedPlanReceipt(receipt, plan, publicKey, "master-key", now.Add(time.Minute)); err == nil {
		t.Fatal("expired receipt was accepted")
	}
	plan.DurationUS++
	if err := verifyCertifiedPlanReceipt(receipt, plan, publicKey, "master-key", now); err == nil {
		t.Fatal("receipt was accepted after plan mutation")
	}
}

func TestDecodeCompiledPlanV2_RejectsLegacyNonV2Envelope(t *testing.T) {
	_, err := decodeCompiledPlanV2(executor.TaskSpec{
		ExecutorID: VideoAssembleCopyID,
		Payload:    map[string]interface{}{"job_id": "legacy-job"},
	})
	if err == nil || !strings.Contains(err.Error(), "compiled plan JSON must be present") {
		t.Fatalf("non-V2 envelope error = %v, want fail-closed missing-plan error", err)
	}
}

func TestValidateBindingRequiresAuthenticatedSparseRanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source.mp4")
	data := []byte("sparse-file-layout")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("a", 64)
	base := runtimeassets.Binding{AssetID: "source", Path: path, SHA256: sha, Size: int64(len(data)), Verified: true, Sparse: true}
	if err := validateBinding("source", sha, int64(len(data)), runtimeassets.Bindings{"source": base}); err == nil {
		t.Fatal("sparse binding without range proof was accepted")
	}
	base.VerifiedRanges = true
	if err := validateBinding("source", sha, int64(len(data)), runtimeassets.Bindings{"source": base}); err != nil {
		t.Fatalf("authenticated sparse binding rejected: %v", err)
	}
}

type copyOnlyRenderClient struct {
	planJSON []byte
}

// storageExecutionContext exposes the storage seam needed by this executor's
// tmpfs staging test. Other execution-context methods are intentionally unused.
type storageExecutionContext struct {
	executor.ExecutionContext
	resolver *storage.Resolver
}

func (c *storageExecutionContext) StorageResolver() *storage.Resolver { return c.resolver }

type recordingExecutionContext struct {
	executor.ExecutionContext
	recorder *telemetry.EventRecorder
}

func (c *recordingExecutionContext) Recorder() *telemetry.EventRecorder { return c.recorder }

func TestRecordOutputValidationPreservesSuccessAndFailure(t *testing.T) {
	started := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{name: "success", want: telemetry.StatusOK},
		{name: "failure", err: errors.New("ffprobe deadline exceeded"), want: telemetry.StatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := telemetry.NewEventRecorder()
			recordOutputValidation(&recordingExecutionContext{recorder: recorder}, started, started.Add(2*time.Second), tc.err)
			got := recorder.Snapshot()
			if len(got) != 1 || got[0].Phase != "output_validation" || got[0].DurationMS != 2000 || got[0].Status != tc.want {
				t.Fatalf("recorded validation = %+v, want one %s output_validation event lasting 2000ms", got, tc.want)
			}
			if tc.err != nil && got[0].ErrorMessage != tc.err.Error() {
				t.Fatalf("error message = %q, want %q", got[0].ErrorMessage, tc.err.Error())
			}
		})
	}
}

// keyframeUnsafeRenderClient always fails the native render with the exact
// keyframe-safety rejection emitted by the C++ packet mux. It records whether
// RenderCompiledPlanV2 was invoked so the test can prove the executor fails
// BEFORE publishing any output and never falls back to a transcode.
type keyframeUnsafeRenderClient struct {
	renderAttempted bool
}

func (c *keyframeUnsafeRenderClient) Render(context.Context, *plan.RenderPlan) error { return nil }

func (c *keyframeUnsafeRenderClient) RenderWithMetrics(context.Context, *plan.RenderPlan) (pipeline.RenderMetrics, error) {
	return pipeline.RenderMetrics{}, nil
}

func (c *keyframeUnsafeRenderClient) RenderCompiledPlanV2(_ context.Context, _ []byte, _ string) (pipeline.RenderMetrics, error) {
	c.renderAttempted = true
	return pipeline.RenderMetrics{}, errors.New("engine failed: exit status 1 (stderr=errore rendering: copy-only packet mux failed: copy-only source window must start on an exact video keyframe: /cache/base.mp4 source_in_us=60000000)")
}

func (c *copyOnlyRenderClient) Render(context.Context, *plan.RenderPlan) error { return nil }

func (c *copyOnlyRenderClient) RenderWithMetrics(context.Context, *plan.RenderPlan) (pipeline.RenderMetrics, error) {
	return pipeline.RenderMetrics{}, nil
}

func (c *copyOnlyRenderClient) RenderCompiledPlanV2(_ context.Context, data []byte, outputPath string) (pipeline.RenderMetrics, error) {
	c.planJSON = append([]byte(nil), data...)
	if err := os.WriteFile(outputPath, []byte("assembled"), 0o640); err != nil {
		return pipeline.RenderMetrics{}, err
	}
	return pipeline.RenderMetrics{TotalMs: 3}, nil
}

func copyOnlySHA(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func copyOnlyPlan(videoSHA, audioSHA string, videoSize, audioSize int64) *contract.CompiledRenderPlanV2 {
	const timelineSHA = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	return &contract.CompiledRenderPlanV2{
		PlanVersion: 2, TimelineRevision: 7, TimelineSHA256: timelineSHA, DurationUS: 1_000_000,
		Output: contract.OutputContractV2{
			Container: "mp4", VideoCodec: "h264", Width: 1920, Height: 1080,
			FPSNum: 24, FPSDen: 1, PixelFormat: "yuv420p", ProfileID: contract.CanonicalVideoProfileIDV1,
			CodecProfile: "high", CodecLevel: "4.0", GOPSize: 48, BFrames: 0,
			ClosedGOP: true, TimeBaseNum: 1, TimeBaseDen: 90000,
		},
		FinalAudio:  contract.FinalAudioV2{Mode: contract.AudioModeFinalAudioCopy, AssetID: "audio", SHA256: audioSHA, SizeBytes: audioSize, Codec: "aac", SampleRateHz: 48000, Channels: 2, DurationUS: 1_000_000, TimelineRevision: 7, TimelineSHA256: timelineSHA},
		VideoTracks: []contract.VideoTrackV2{{TrackID: "main", Segments: []contract.VideoSegmentV2{{SegmentID: "fragment-1", AssetID: "video", SHA256: videoSHA, TimelineStartFrame: 0, FrameCount: 24, SourceInUS: 0, SourceDurationUS: 1_000_000}}}},
		Assets: []contract.AssetRefV2{
			{AssetID: "video", SHA256: videoSHA, SizeBytes: videoSize, Kind: "prepared_video_fragment", MIME: "video/mp4", DurationUS: 1_000_000, Width: 1920, Height: 1080, ProfileID: contract.CanonicalVideoProfileIDV1, FrameCount: 24, TimelineRevision: 7, TimelineSHA256: timelineSHA, TimelineStartFrame: 0, FirstFrameKeyframe: true, ClosedGOP: true, ExtradataSHA256: contract.CanonicalVideoExtradataSHA256},
			{AssetID: "audio", SHA256: audioSHA, SizeBytes: audioSize, Kind: "final_audio", MIME: "audio/mp4", DurationUS: 1_000_000},
		},
	}
}

func BenchmarkValidateCopyOnlyPlan_ReusedPreparedAsset194Segments(b *testing.B) {
	const segmentCount = 194
	const sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	plan := copyOnlyPlan(sha, sha, 1024, 512)
	segments := make([]contract.VideoSegmentV2, segmentCount)
	for i := range segments {
		segments[i] = contract.VideoSegmentV2{
			SegmentID: fmt.Sprintf("segment-%03d", i), AssetID: "video", SHA256: sha,
			TimelineStartFrame: int64(i * 24), FrameCount: 24, SourceInUS: 0, SourceDurationUS: 1_000_000,
		}
	}
	plan.VideoTracks[0].Segments = segments
	plan.Assets[0].TimelineStartFrame = int64((segmentCount - 1) * 24)
	plan.DurationUS = segmentCount * 1_000_000
	plan.FinalAudio.DurationUS = plan.DurationUS
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := validateCopyOnlyPlan(plan); err != nil {
			b.Fatal(err)
		}
	}
}

func TestVideoAssembleCopy_UsesNativeV2WithoutFFmpegFallback(t *testing.T) {
	useSuccessfulFinalMediaProbe(t)
	video := []byte("prepared-video")
	audio := []byte("final-audio")
	videoSHA, audioSHA := copyOnlySHA(video), copyOnlySHA(audio)
	plan := copyOnlyPlan(videoSHA, audioSHA, int64(len(video)), int64(len(audio)))
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	client := &copyOnlyRenderClient{}
	runner := pipeline.NewRunner(nil, client, logger.New(logger.WarnLevel, os.Stderr))
	exec := NewVideoAssembleCopy(runner, t.TempDir())
	videoPath, audioPath := t.TempDir()+"/video.mp4", t.TempDir()+"/audio.m4a"
	if err := os.WriteFile(videoPath, video, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(audioPath, audio, 0o640); err != nil {
		t.Fatal(err)
	}
	spec := executorTaskSpec(VideoAssembleCopyID, "job-copy", canonical, plan)
	result, err := exec.Execute(runtimeassets.WithBindings(context.Background(), runtimeassets.Bindings{
		"video": {AssetID: "video", Path: videoPath, SHA256: videoSHA, Size: int64(len(video))},
		"audio": {AssetID: "audio", Path: audioPath, SHA256: audioSHA, Size: int64(len(audio))},
	}), nil, spec)
	if err != nil || result.Status != "succeeded" {
		t.Fatalf("Execute = %+v, %v", result, err)
	}
	if strings.Contains(string(client.planJSON), "ffmpeg") || !strings.Contains(string(client.planJSON), "bindings") {
		t.Fatalf("native wire document does not reflect copy-only boundary: %s", client.planJSON)
	}
	if result.RawMetrics == nil || result.RawMetrics.FramesEncoded != 0 {
		t.Fatalf("raw frames_encoded = %#v, want 0", result.RawMetrics)
	}
}

func TestVideoAssembleCopy_MuxesCertifiedSourceWindowWithoutPreparedFragment(t *testing.T) {
	useSuccessfulFinalMediaProbe(t)
	source := []byte("canonical-source-bytes")
	audio := []byte("final-audio")
	sourceSHA, audioSHA := copyOnlySHA(source), copyOnlySHA(audio)
	plan := copyOnlyPlan(sourceSHA, audioSHA, int64(len(source)), int64(len(audio)))
	asset := &plan.Assets[0]
	asset.Kind = "video"
	asset.DurationUS = 2_000_000
	asset.FrameCount = 48
	asset.TimelineRevision = 0
	asset.TimelineSHA256 = ""
	asset.TimelineStartFrame = 0
	asset.ExtradataSHA256 = contract.CanonicalVideoExtradataSHA256
	plan.VideoTracks[0].Segments[0].SourceInUS = 1_000_000

	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	sourcePath, audioPath := filepath.Join(t.TempDir(), "source.mp4"), filepath.Join(t.TempDir(), "audio.m4a")
	if err := os.WriteFile(sourcePath, source, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(audioPath, audio, 0o640); err != nil {
		t.Fatal(err)
	}
	client := &copyOnlyRenderClient{}
	exec := NewVideoAssembleCopy(pipeline.NewRunner(nil, client, logger.New(logger.WarnLevel, os.Stderr)), t.TempDir())
	spec := executorTaskSpec(VideoAssembleCopyID, "job-direct-window", canonical, plan)
	result, err := exec.Execute(runtimeassets.WithBindings(context.Background(), runtimeassets.Bindings{
		"video": {AssetID: "video", Path: sourcePath, SHA256: sourceSHA, Size: int64(len(source))},
		"audio": {AssetID: "audio", Path: audioPath, SHA256: audioSHA, Size: int64(len(audio))},
	}), nil, spec)
	if err != nil || result.Status != "succeeded" {
		t.Fatalf("direct source-window assembly = %+v, %v", result, err)
	}
	var sent contract.CompiledRenderPlanV2
	if err := json.Unmarshal(client.planJSON, &sent); err != nil {
		t.Fatalf("decode native packet-mux plan: %v", err)
	}
	videoAssetKind := ""
	for _, asset := range sent.Assets {
		if asset.AssetID == "video" {
			videoAssetKind = asset.Kind
			break
		}
	}
	if len(sent.VideoTracks) != 1 || sent.VideoTracks[0].Segments[0].SourceInUS != 1_000_000 || videoAssetKind != "video" {
		t.Fatalf("native mux did not receive the certified direct source window: %+v", sent.VideoTracks)
	}
}

func TestValidateCopyOnlyPlan_AllowsSamePreparedAssetAtMultiplePlacements(t *testing.T) {
	videoSHA, audioSHA := strings.Repeat("a", 64), strings.Repeat("b", 64)
	plan := copyOnlyPlan(videoSHA, audioSHA, 100, 100)
	plan.DurationUS = 2_000_000
	plan.VideoTracks[0].Segments = append(plan.VideoTracks[0].Segments,
		contract.VideoSegmentV2{SegmentID: "fragment-2", AssetID: "video", SHA256: videoSHA, TimelineStartFrame: 24, FrameCount: 24, SourceInUS: 0, SourceDurationUS: 1_000_000})
	if err := validateCopyOnlyPlan(plan); err != nil {
		t.Fatalf("validateCopyOnlyPlan rejected a shared prepared asset at a second placement: %v", err)
	}

	plan.Assets[0].TimelineStartFrame = 48 // not a placement that references this asset
	if err := validateCopyOnlyPlan(plan); !errors.Is(err, ErrCopyOnlyCertification) {
		t.Fatalf("validateCopyOnlyPlan error = %v, want certification failure for unreferenced manifest placement", err)
	}
}

func TestValidateCopyOnlyPlan_SharedAsset500Segments(t *testing.T) {
	const placements = 500
	videoSHA, audioSHA := strings.Repeat("a", 64), strings.Repeat("b", 64)
	plan := copyOnlyPlan(videoSHA, audioSHA, 100, 100)
	segments := make([]contract.VideoSegmentV2, 0, placements)
	for index := 0; index < placements; index++ {
		segments = append(segments, contract.VideoSegmentV2{
			SegmentID: fmt.Sprintf("fragment-%04d", index+1), AssetID: "video", SHA256: videoSHA,
			TimelineStartFrame: int64(index * 24), FrameCount: 24, SourceInUS: 0, SourceDurationUS: 1_000_000,
		})
	}
	plan.VideoTracks[0].Segments = segments
	plan.DurationUS = placements * 1_000_000
	plan.FinalAudio.DurationUS = plan.DurationUS
	plan.Assets[0].TimelineStartFrame = int64((placements - 1) * 24)

	started := time.Now()
	if err := validateCopyOnlyPlan(plan); err != nil {
		t.Fatalf("validateCopyOnlyPlan rejected %d placements of one prepared asset: %v", placements, err)
	}
	// This is a functional ceiling, not a complexity proof: it fails a plan
	// that walks the timeline quadratically hard enough to matter at 500
	// placements, while the benchmark below is the regression gate that makes
	// an O(n^2) merge visible.
	if elapsed := time.Since(started); elapsed > 20*time.Millisecond {
		t.Fatalf("validateCopyOnlyPlan took %s for %d placements, want < 20ms", elapsed, placements)
	}
}

func BenchmarkValidateCopyOnlyPlan_SharedAsset1000Segments(b *testing.B) {
	const segmentCount = 1000
	videoSHA, audioSHA := strings.Repeat("a", 64), strings.Repeat("b", 64)
	plan := copyOnlyPlan(videoSHA, audioSHA, 1024, 512)
	segments := make([]contract.VideoSegmentV2, segmentCount)
	for i := range segments {
		segments[i] = contract.VideoSegmentV2{
			SegmentID: fmt.Sprintf("segment-%04d", i), AssetID: "video", SHA256: videoSHA,
			TimelineStartFrame: int64(i * 24), FrameCount: 24, SourceInUS: 0, SourceDurationUS: 1_000_000,
		}
	}
	plan.VideoTracks[0].Segments = segments
	plan.Assets[0].TimelineStartFrame = int64((segmentCount - 1) * 24)
	plan.DurationUS = segmentCount * 1_000_000
	plan.FinalAudio.DurationUS = plan.DurationUS
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := validateCopyOnlyPlan(plan); err != nil {
			b.Fatal(err)
		}
	}
}

func TestValidateCopyOnlyPlan_AllowsCertifiedSourceWindow(t *testing.T) {
	videoSHA, audioSHA := strings.Repeat("a", 64), strings.Repeat("b", 64)
	plan := copyOnlyPlan(videoSHA, audioSHA, 100, 100)
	asset := &plan.Assets[0]
	asset.Kind = "video"
	asset.DurationUS = 2_000_000
	asset.FrameCount = 48
	asset.TimelineRevision = 0
	asset.TimelineSHA256 = ""
	asset.TimelineStartFrame = 0
	asset.ExtradataSHA256 = contract.CanonicalVideoExtradataSHA256
	plan.VideoTracks[0].Segments[0].SourceInUS = 1_000_000
	if err := validateCopyOnlyPlan(plan); err != nil {
		t.Fatalf("validateCopyOnlyPlan rejected a fully certified direct source window: %v", err)
	}
}

func TestVideoAssembleCopy_ProbesLegacyFinalFragmentBeforeStrictMuxValidation(t *testing.T) {
	video := []byte("verified-worker-fragment")
	audio := []byte("final-audio")
	videoSHA, audioSHA := copyOnlySHA(video), copyOnlySHA(audio)
	plan := copyOnlyPlan(videoSHA, audioSHA, int64(len(video)), int64(len(audio)))
	asset := &plan.Assets[0]
	asset.AssetID = "final-fragment-verified"
	asset.AssetKey = asset.AssetID
	asset.Kind = "video"
	asset.ExtradataSHA256 = ""
	plan.VideoTracks[0].Segments[0].AssetID = asset.AssetID
	plan.VideoTracks[0].Segments[0].SHA256 = videoSHA

	if err := validateCopyOnlyPlanWithUnprobedFragments(plan); err != nil {
		t.Fatalf("signed fragment metadata was rejected before worker probing: %v", err)
	}
	if err := validateCopyOnlyPlan(plan); err == nil {
		t.Fatal("strict plan validation accepted a missing extradata proof")
	}
	videoPath := filepath.Join(t.TempDir(), "fragment.mp4")
	audioPath := filepath.Join(t.TempDir(), "audio.m4a")
	if err := os.WriteFile(videoPath, video, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(audioPath, audio, 0o600); err != nil {
		t.Fatal(err)
	}
	bindings := runtimeassets.Bindings{
		asset.AssetID: {AssetID: asset.AssetID, Path: videoPath, SHA256: videoSHA, Size: int64(len(video)), Verified: true},
		"audio":       {AssetID: "audio", Path: audioPath, SHA256: audioSHA, Size: int64(len(audio)), Verified: true},
	}
	profile := contract.CanonicalVideoProfileV1Default
	assembler := NewVideoAssembleCopy(nil, t.TempDir()).(*videoAssembleCopyExecutor)
	assembler.sourceInspector.sourceProbeFn = func(context.Context, string) (windowSourceProbe, error) {
		return windowSourceProbe{
			FrameCount: 24, ExactFrameCount: 24, CodecName: profile.Codec, Profile: profile.CodecProfile,
			Level: 40, Width: profile.Width, Height: profile.Height, PixelFormat: profile.PixelFormat,
			FPSNum: 24, FPSDen: 1, AverageFPSNum: 24, AverageFPSDen: 1,
			TimeBaseNum: 1, TimeBaseDen: 90000, StartTimeVerified: true,
			ExtradataSHA: contract.CanonicalVideoExtradataSHA256, KeyframeTimes: []float64{0},
		}, nil
	}
	if err := validateBindings(plan, bindings); err != nil {
		t.Fatalf("exact worker binding rejected: %v", err)
	}
	if err := assembler.certifyWorkerOwnedFragments(context.Background(), plan, bindings); err != nil {
		t.Fatalf("canonical worker probe rejected: %v", err)
	}
	if asset.ExtradataSHA256 != contract.CanonicalVideoExtradataSHA256 {
		t.Fatalf("probed extradata = %q", asset.ExtradataSHA256)
	}
	if err := validateCopyOnlyPlan(plan); err != nil {
		t.Fatalf("strict plan validation rejected probed fragment: %v", err)
	}
}

func TestVideoAssembleCopy_EmitsReusableChunkManifestWhenEnabled(t *testing.T) {
	useSuccessfulFinalMediaProbe(t)
	video := []byte("prepared-video")
	audio := []byte("final-audio")
	videoSHA, audioSHA := copyOnlySHA(video), copyOnlySHA(audio)
	plan := copyOnlyPlan(videoSHA, audioSHA, int64(len(video)), int64(len(audio)))
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	store, err := chunkfactory.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	client := &copyOnlyRenderClient{}
	runner := pipeline.NewRunner(nil, client, logger.New(logger.WarnLevel, os.Stderr))
	exec := NewVideoAssembleCopyWithChunkStore(runner, t.TempDir(), store)
	videoPath, audioPath := t.TempDir()+"/video.mp4", t.TempDir()+"/audio.m4a"
	if err := os.WriteFile(videoPath, video, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(audioPath, audio, 0o640); err != nil {
		t.Fatal(err)
	}
	const jobID = "job-chunk-manifest"
	result, err := exec.Execute(runtimeassets.WithBindings(context.Background(), runtimeassets.Bindings{
		"video": {AssetID: "video", Path: videoPath, SHA256: videoSHA, Size: int64(len(video))},
		"audio": {AssetID: "audio", Path: audioPath, SHA256: audioSHA, Size: int64(len(audio))},
	}), nil, executorTaskSpec(VideoAssembleCopyID, jobID, canonical, plan))
	if err != nil || result.Status != "succeeded" {
		t.Fatalf("Execute = %+v, %v", result, err)
	}
	data, err := os.ReadFile(store.ManifestPath(jobID))
	if err != nil {
		t.Fatal(err)
	}
	var manifest chunkfactory.Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Version != chunkfactory.ManifestVersion || len(manifest.Chunks) != 1 {
		t.Fatalf("manifest = %+v; want v%d with one chunk", manifest, chunkfactory.ManifestVersion)
	}
	chunk, err := store.GetChunk(manifest.Chunks[0].ChunkID)
	if err != nil || chunk == nil {
		t.Fatalf("stored chunk = %+v, %v", chunk, err)
	}
	if chunk.PayloadSHA256 != videoSHA || chunk.SizeBytes != int64(len(video)) {
		t.Fatalf("stored chunk identity = %+v", chunk)
	}
}

func TestVideoAssembleCopy_UsesArtifactStagingResolver(t *testing.T) {
	useSuccessfulFinalMediaProbe(t)
	video := []byte("prepared-video")
	audio := []byte("final-audio")
	videoSHA, audioSHA := copyOnlySHA(video), copyOnlySHA(audio)
	plan := copyOnlyPlan(videoSHA, audioSHA, int64(len(video)), int64(len(audio)))
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	resolver, err := storage.New(storage.Config{
		CacheDir: filepath.Join(root, "cache"), TempDir: filepath.Join(root, "temp"), ArtifactDir: filepath.Join(root, "artifact"),
		ArtifactStaging: storage.ArtifactStagingConfig{Enabled: true, Dir: filepath.Join(root, "shm"), MaxPercent: 99, ReserveBytes: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := resolver.EnsureDirs(); err != nil {
		t.Fatal(err)
	}
	client := &copyOnlyRenderClient{}
	runner := pipeline.NewRunner(nil, client, logger.New(logger.WarnLevel, os.Stderr))
	exec := NewVideoAssembleCopy(runner, filepath.Join(root, "legacy-output"))
	videoPath, audioPath := filepath.Join(root, "video.mp4"), filepath.Join(root, "audio.m4a")
	if err := os.WriteFile(videoPath, video, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(audioPath, audio, 0o640); err != nil {
		t.Fatal(err)
	}
	spec := executorTaskSpec(VideoAssembleCopyID, "job-copy-staging", canonical, plan)
	result, err := exec.Execute(runtimeassets.WithBindings(context.Background(), runtimeassets.Bindings{
		"video": {AssetID: "video", Path: videoPath, SHA256: videoSHA, Size: int64(len(video))},
		"audio": {AssetID: "audio", Path: audioPath, SHA256: audioSHA, Size: int64(len(audio))},
	}), &storageExecutionContext{resolver: resolver}, spec)
	if err != nil || result.Status != "succeeded" {
		t.Fatalf("Execute = %+v, %v", result, err)
	}
	if len(result.Outputs) != 1 || !strings.HasPrefix(result.Outputs[0].URI, resolver.Config().ArtifactStaging.Dir) {
		t.Fatalf("output URI = %+v; want ARTIFACT_STAGING root %q", result.Outputs, resolver.Config().ArtifactStaging.Dir)
	}
}

// TestVideoAssembleCopy_RejectsNonKeyframeSafeCut pins the fail-closed
// keyframe-safety gate (plan §9): a source window that does not start on an
// exact video keyframe is rejected with COPY_ONLY_NOT_KEYFRAME_SAFE, produces
// NO output artifact, and — crucially — is never silently repaired by a
// decode→encode fallback. The executor only ever calls the native packet mux;
// there is no transcode path to fall back to.
func TestVideoAssembleCopy_RejectsNonKeyframeSafeCut(t *testing.T) {
	video := []byte("prepared-video")
	audio := []byte("final-audio")
	videoSHA, audioSHA := copyOnlySHA(video), copyOnlySHA(audio)
	plan := copyOnlyPlan(videoSHA, audioSHA, int64(len(video)), int64(len(audio)))
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}

	client := &keyframeUnsafeRenderClient{}
	runner := pipeline.NewRunner(nil, client, logger.New(logger.WarnLevel, os.Stderr))
	outputRoot := t.TempDir()
	exec := NewVideoAssembleCopy(runner, outputRoot)

	videoPath, audioPath := filepath.Join(outputRoot, "video.mp4"), filepath.Join(outputRoot, "audio.m4a")
	if err := os.WriteFile(videoPath, video, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(audioPath, audio, 0o640); err != nil {
		t.Fatal(err)
	}
	spec := executorTaskSpec(VideoAssembleCopyID, "job-keyframe-unsafe", canonical, plan)
	result, err := exec.Execute(runtimeassets.WithBindings(context.Background(), runtimeassets.Bindings{
		"video": {AssetID: "video", Path: videoPath, SHA256: videoSHA, Size: int64(len(video))},
		"audio": {AssetID: "audio", Path: audioPath, SHA256: audioSHA, Size: int64(len(audio))},
	}), nil, spec)
	if err != nil {
		t.Fatalf("Execute returned error (executors surface failures in the result): %v", err)
	}
	if result.Status != "failed" || result.ErrorCode != "COPY_ONLY_NOT_KEYFRAME_SAFE" {
		t.Fatalf("result = %+v; want failed/COPY_ONLY_NOT_KEYFRAME_SAFE", result)
	}
	if !client.renderAttempted {
		t.Fatalf("native render was never attempted; the keyframe gate must run after plan validation")
	}
	// No output must be published: the executor failed before the artifact
	// step, and there is no decode→encode fallback that could emit one.
	if len(result.Outputs) != 0 {
		t.Fatalf("rejected render published outputs: %+v", result.Outputs)
	}
	if _, statErr := os.Stat(filepath.Join(outputRoot, "job-keyframe-unsafe.mp4")); !os.IsNotExist(statErr) {
		t.Fatalf("rejected render left an output artifact: %v", statErr)
	}
}

// TestVideoAssembleCopy_AcceptsFragmentedProfileWhenGateOpen pins the
// completed hand-off: fMP4 changes only the final mux layout, so prepared
// source assets retain the canonical stream profile identity.
func TestVideoAssembleCopy_AcceptsFragmentedProfileWhenGateOpen(t *testing.T) {
	enableFMP4GateForTest(t)
	t.Setenv("VELOX_FMP4_STREAM_PROFILE", "1")
	video := []byte("prepared-video")
	audio := []byte("final-audio")
	videoSHA, audioSHA := copyOnlySHA(video), copyOnlySHA(audio)
	plan := copyOnlyPlan(videoSHA, audioSHA, int64(len(video)), int64(len(audio)))
	plan.Output.ProfileID = contract.CanonicalVideoProfileFMP4StreamV1
	canonical, err := plan.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	client := &copyOnlyRenderClient{}
	runner := pipeline.NewRunner(nil, client, logger.New(logger.WarnLevel, os.Stderr))
	exec := NewVideoAssembleCopy(runner, t.TempDir())
	spec := executorTaskSpec(VideoAssembleCopyID, "job-fmp4", canonical, plan)
	if err := exec.Validate(spec); err != nil {
		t.Fatalf("Validate error = %v; want fragmented profile admission", err)
	}
}

func TestValidateFragmentedMP4OutputRequiresNativeEvidenceAndMoof(t *testing.T) {
	path := filepath.Join(t.TempDir(), "output.mp4")
	boxBytes := func(kind string, payload []byte) []byte {
		var header [8]byte
		binary.BigEndian.PutUint32(header[:4], uint32(8+len(payload)))
		copy(header[4:], kind)
		return append(header[:], payload...)
	}
	if err := os.WriteFile(path, bytes.Join([][]byte{
		boxBytes("ftyp", []byte("isom")),
		boxBytes("moov", []byte("init")),
		boxBytes("moof", []byte("fragment")),
	}, nil), 0o640); err != nil {
		t.Fatal(err)
	}
	native := pipeline.RenderMetrics{ConcatMode: "packet_copy", OutputDurable: true}
	if err := validateFragmentedMP4Output(path, native); err != nil {
		t.Fatalf("valid fMP4 rejected: %v", err)
	}

	if err := os.WriteFile(path, boxBytes("moov", []byte("progressive")), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := validateFragmentedMP4Output(path, native); err == nil || !strings.Contains(err.Error(), "no moof") {
		t.Fatalf("missing moof error = %v; want explicit moof rejection", err)
	}

	native.BackwardSeekSeen = true
	if err := validateFragmentedMP4Output(path, native); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("backward seek error = %v; want append-only rejection", err)
	}
}

func TestCopyOnlyRawMetricsProjectsNativePacketCopyFacts(t *testing.T) {
	plan := &contract.CompiledRenderPlanV2{VideoTracks: []contract.VideoTrackV2{{Segments: []contract.VideoSegmentV2{{}, {}}}}}
	metrics := copyOnlyRawMetrics(plan, pipeline.RenderMetrics{
		TotalBytesRead: 1234, StorageBytesRead: 1000, StorageBytesWritten: 2000,
		CPUUserMs: 7, CPUSystemMs: 3, TotalMs: 250, DurationSec: 2.5,
		SpeedX: 9, EncodePasses: 0, SegmentsTotal: 2, SegmentsPacketCopy: 2,
		PacketCopyRatio: 100, EngineSpawnCount: 1, EngineExternalSpawnCount: 0,
		FirstOutputWriteMS: 4, TrailerToPublishUS: 6000,
	}, executor.ArtifactRef{SizeBytes: 4096, Hash: "sha"})
	if metrics.InputBytes != 1234 || metrics.OutputFileSize != 4096 || metrics.CpuTimeMs != 10 ||
		metrics.DiskReadBytes != 1000 || metrics.DiskWriteBytes != 2000 || metrics.VideoConcatMs != 250 ||
		metrics.SegmentsPacketCopy != 2 || metrics.PacketCopyRatio != 100 || !metrics.FinalConcatStreamCopy ||
		metrics.ProcessSpawnCount != 1 || metrics.OutputFinalizeMs != 6 {
		t.Fatalf("native packet-copy metrics projection = %+v", metrics)
	}
}

func TestCopyOnlyRenderErrorCode(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"nil error defaults to generic", nil, "PACKET_COPY_FAILED"},
		{"exact keyframe rejection", errors.New("engine failed: copy-only source window must start on an exact video keyframe: /c.mp4 source_in_us=60000000"), "COPY_ONLY_NOT_KEYFRAME_SAFE"},
		{"mixed-path keyframe rejection", errors.New("segment_execution_rejected: source window is not keyframe-safe for packet copy (segment 0)"), "COPY_ONLY_NOT_KEYFRAME_SAFE"},
		{"unrelated mux failure stays generic", errors.New("engine failed: copy-only packet mux failed: avformat_alloc_output_context2"), "PACKET_COPY_FAILED"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := copyOnlyRenderErrorCode(tc.err); got != tc.want {
				t.Fatalf("copyOnlyRenderErrorCode(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

func executorTaskSpec(id, jobID string, canonical []byte, plan *contract.CompiledRenderPlanV2) executor.TaskSpec {
	sha := contract.HashCompiledPlanV2(canonical)
	return executor.TaskSpec{Version: 1, JobID: jobID, ExecutorID: id, Payload: map[string]interface{}{
		contract.PayloadKeyCompiledRenderPlanJSON: string(canonical), contract.PayloadKeyCompiledRenderPlanSHA: sha,
	}}
}
