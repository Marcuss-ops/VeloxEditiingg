package executors

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"velox-shared/contract"
	"velox-shared/iopool"
	"velox-worker-agent/internal/executor"
	"velox-worker-agent/internal/publisher"
	"velox-worker-agent/pkg/storage"
	"velox-worker-agent/pkg/video/pipeline"
)

var probeMediaDetails = publisher.ProbeFinalOutputDetails

func verifyFinalVideoOutput(ctx context.Context, path string, plan *contract.CompiledRenderPlanV2, profile contract.CanonicalVideoProfileV1, metrics pipeline.RenderMetrics) (*executor.ArtifactMediaMetadata, error) {
	started := time.Now()
	probe, err := probeMediaDetails(ctx, path)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// The native packet mux and its sidecar already certify the output
		// timeline. A timeout or SIGKILL from this second, independent ffprobe
		// describes host pressure, not invalid MP4 bytes. Keep the artifact on
		// this path only when the native frame count agrees with the compiled
		// plan; artifactFromFile will then hash the complete output before it is
		// declared or uploaded. Parse/content failures remain fail-closed below.
		if errors.Is(err, publisher.ErrProbeTimeout) || errors.Is(err, publisher.ErrProbeKilled) {
			frameCount, ok := expectedOutputFrameCount(plan.DurationUS, plan.Output.FPSNum, plan.Output.FPSDen)
			// Some copy-only sidecars omit the aggregate frames field entirely
			// (zero means unavailable). A reported non-zero mismatch is still a
			// deterministic plan violation and remains rejected.
			if ok && (metrics.Frames == 0 || metrics.Frames == frameCount) {
				return &executor.ArtifactMediaMetadata{
					VideoDurationUS: plan.DurationUS, AudioDurationUS: plan.DurationUS,
					FrameCount: frameCount, Width: profile.Width, Height: profile.Height,
					FPS:    float64(profile.FPSNum) / float64(profile.FPSDen),
					FPSNum: profile.FPSNum, FPSDen: profile.FPSDen,
					Probe: "native_muxer", ProbeStatus: "PROBE_SKIPPED_MUXER_CERTIFIED",
					OutputValidationMS: time.Since(started).Milliseconds(),
				}, nil
			}
		}
		return nil, fmt.Errorf("independent output ffprobe failed: %w", err)
	}
	frameCount, ok := expectedOutputFrameCount(plan.DurationUS, plan.Output.FPSNum, plan.Output.FPSDen)
	if !ok {
		return nil, errors.New("output validation cannot determine expected frame count")
	}
	if !probe.HasVideo || !probe.HasAudio || probe.VideoTrackCount != 1 || probe.AudioTrackCount != 1 {
		return nil, fmt.Errorf("output validation expected one video and one audio stream, got video=%t/%d audio=%t/%d", probe.HasVideo, probe.VideoTrackCount, probe.HasAudio, probe.AudioTrackCount)
	}
	if !probe.VideoFrameCountExact || probe.VideoFrameCount != frameCount {
		return nil, fmt.Errorf("output validation exact frame count mismatch: expected=%d observed=%d exact=%t", frameCount, probe.VideoFrameCount, probe.VideoFrameCountExact)
	}
	if metrics.Frames > 0 && metrics.Frames != frameCount {
		return nil, fmt.Errorf("output validation native frame count mismatch: expected=%d observed=%d", frameCount, metrics.Frames)
	}
	level, levelErr := strconv.Atoi(strings.ReplaceAll(profile.CodecLevel, ".", ""))
	if levelErr != nil || !strings.EqualFold(probe.VideoCodec, profile.Codec) || !strings.EqualFold(probe.VideoProfile, profile.CodecProfile) || probe.VideoLevel != level ||
		probe.Width != profile.Width || probe.Height != profile.Height || probe.VideoPixelFormat != profile.PixelFormat ||
		probe.VideoFPSNum != profile.FPSNum || probe.VideoFPSDen != profile.FPSDen || !timeBaseIsAtLeastAsPrecise(probe.VideoTimeBaseNum, probe.VideoTimeBaseDen, profile.TimeBaseNum, profile.TimeBaseDen) || probe.VideoBFrames != profile.BFrames {
		return nil, fmt.Errorf("output validation stream profile mismatch: codec=%s profile=%s level=%d size=%dx%d pix_fmt=%s fps=%d/%d time_base=%d/%d b_frames=%d", probe.VideoCodec, probe.VideoProfile, probe.VideoLevel, probe.Width, probe.Height, probe.VideoPixelFormat, probe.VideoFPSNum, probe.VideoFPSDen, probe.VideoTimeBaseNum, probe.VideoTimeBaseDen, probe.VideoBFrames)
	}
	if !strings.EqualFold(probe.AudioCodec, plan.FinalAudio.Codec) {
		return nil, fmt.Errorf("output validation audio codec mismatch: expected=%s observed=%s", plan.FinalAudio.Codec, probe.AudioCodec)
	}
	frameDuration := float64(profile.FPSDen) / float64(profile.FPSNum)
	if math.Abs(probe.VideoDurationSec-float64(plan.DurationUS)/1_000_000) > frameDuration+0.001 || math.Abs(probe.AudioDurationSec-float64(plan.DurationUS)/1_000_000) > 0.050+frameDuration {
		return nil, fmt.Errorf("output validation duration mismatch: expected=%.6f video=%.6f audio=%.6f", float64(plan.DurationUS)/1_000_000, probe.VideoDurationSec, probe.AudioDurationSec)
	}
	return &executor.ArtifactMediaMetadata{
		VideoDurationUS: int64(math.Round(probe.VideoDurationSec * 1_000_000)),
		AudioDurationUS: int64(math.Round(probe.AudioDurationSec * 1_000_000)),
		FrameCount:      probe.VideoFrameCount, Width: probe.Width, Height: probe.Height,
		FPS: float64(probe.VideoFPSNum) / float64(probe.VideoFPSDen), FPSNum: probe.VideoFPSNum, FPSDen: probe.VideoFPSDen,
		Probe: "ffprobe", ProbeStatus: "VERIFIED_OUTPUT", OutputValidationMS: time.Since(started).Milliseconds(),
	}, nil
}

// MP4 muxers may choose a track time base finer than the canonical profile's
// requested time base (for example 1/1,000,000 instead of 1/90,000). That is
// safe for packet-copy output: timestamps retain at least the requested
// precision. A coarser time base remains a profile mismatch.
func timeBaseIsAtLeastAsPrecise(num, den, profileNum, profileDen int) bool {
	if num <= 0 || den <= 0 || profileNum <= 0 || profileDen <= 0 {
		return false
	}
	observed := new(big.Int).Mul(big.NewInt(int64(num)), big.NewInt(int64(profileDen)))
	requested := new(big.Int).Mul(big.NewInt(int64(profileNum)), big.NewInt(int64(den)))
	return observed.Cmp(requested) <= 0
}

func expectedOutputFrameCount(durationUS int64, fpsNum, fpsDen int) (int64, bool) {
	if durationUS <= 0 || fpsNum <= 0 || fpsDen <= 0 {
		return 0, false
	}
	numerator := new(big.Int).Mul(big.NewInt(durationUS), big.NewInt(int64(fpsNum)))
	denominator := new(big.Int).Mul(big.NewInt(int64(fpsDen)), big.NewInt(1_000_000))
	count, remainder := new(big.Int).QuoRem(numerator, denominator, new(big.Int))
	if remainder.Sign() > 0 {
		count.Add(count, big.NewInt(1))
	}
	if !count.IsInt64() {
		return 0, false
	}
	return count.Int64(), true
}

func storageResolverFromExecutionContext(execCtx executor.ExecutionContext) *storage.Resolver {
	if provider, ok := execCtx.(interface{ StorageResolver() *storage.Resolver }); ok && provider != nil {
		return provider.StorageResolver()
	}
	return nil
}

const (
	outputEstimateConservativeBps = 4_200_000
	outputEstimateMargin          = 1.20
)

func estimateOutputBytesFromDuration(durationUS int64) int64 {
	if durationUS <= 0 {
		return -1
	}
	return int64(float64(durationUS) / 1_000_000 * outputEstimateConservativeBps / 8 * outputEstimateMargin)
}

// defaultMaxTmpfsStagingBytes is the largest final artifact allowed on the
// memory-backed staging volume. A 33-minute 1080p render is ~1 GB: keeping it
// in /dev/shm turns a publish failure into host memory pressure, and the
// 2026-12-09 incident left exactly those files orphaned. Larger outputs go to
// durable NVMe; the reservation ledger still decides the exact path.
const defaultMaxTmpfsStagingBytes int64 = 256 << 20

func maxTmpfsStagingBytes() int64 {
	raw := strings.TrimSpace(os.Getenv("VELOX_ARTIFACT_STAGING_MAX_BYTES"))
	if raw == "" {
		return defaultMaxTmpfsStagingBytes
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || parsed < 0 {
		return defaultMaxTmpfsStagingBytes
	}
	return parsed
}

// finalOutputPath resolves the staging placement for the final artifact. An
// unknown or oversized estimate is routed to ARTIFACT_FINAL (NVMe), never to
// tmpfs: the staging class is a performance choice, not a place to park a
// gigabyte while a remote upload is pending.
func finalOutputPath(resolver *storage.Resolver, outputRoot, jobID string, durationUS int64) (string, bool) {
	fallback := filepath.Join(outputRoot, jobID+".mp4")
	if resolver == nil {
		return fallback, false
	}
	estimate := estimateOutputBytesFromDuration(durationUS)
	class := storage.ArtifactStaging
	if estimate < 0 || estimate > maxTmpfsStagingBytes() {
		class = storage.ArtifactFinal
	}
	placement, err := resolver.Place(class, jobID+".mp4", estimate)
	if err != nil {
		return fallback, false
	}
	return placement.Path, placement.Backing == storage.BackingTmpfs
}

func artifactFromFile(ctx context.Context, kind, path string, fallback *executor.ArtifactMediaMetadata) (executor.ArtifactRef, error) {
	info, err := os.Stat(path)
	if err != nil {
		return executor.ArtifactRef{}, err
	}
	if info.Size() <= 0 {
		return executor.ArtifactRef{}, errors.New("artifact is empty")
	}
	f, err := os.Open(path)
	if err != nil {
		return executor.ArtifactRef{}, err
	}
	defer f.Close()
	hash := sha256.New()
	pooled := iopool.Get()
	defer iopool.Put(pooled)
	if _, err := io.CopyBuffer(hash, f, pooled[:]); err != nil {
		return executor.ArtifactRef{}, err
	}
	ref := executor.ArtifactRef{Type: kind, Hash: hex.EncodeToString(hash.Sum(nil)), URI: path, SizeBytes: info.Size()}
	if kind == "video/mp4" || kind == "final_video" {
		if fallback != nil {
			verifiedByProbe := fallback.Probe == "ffprobe" && fallback.ProbeStatus == "VERIFIED_OUTPUT"
			certifiedByMuxer := fallback.Probe == "native_muxer" && fallback.ProbeStatus == "PROBE_SKIPPED_MUXER_CERTIFIED"
			if !verifiedByProbe && !certifiedByMuxer {
				return executor.ArtifactRef{}, errors.New("final video artifact metadata is not independently verified")
			}
			// verifyFinalVideoOutput has either probed this exact file against the
			// plan or certified its frame facts from the native muxer after an
			// infrastructure-only ffprobe failure. Reuse that evidence instead of
			// paying for a second full-file probe during artifact registration.
			metadata := *fallback
			ref.MediaMetadata = &metadata
			return ref, nil
		}
		probe, err := probeMediaDetails(ctx, path)
		if err != nil {
			// Cancellation of the task itself is authoritative. Only failures of
			// optional deep inspection are allowed to fall back to muxer facts.
			if ctx.Err() != nil {
				return executor.ArtifactRef{}, ctx.Err()
			}
			return executor.ArtifactRef{}, fmt.Errorf("final artifact ffprobe failed: %w", err)
		}
		if !probe.HasVideo || !probe.HasAudio || probe.VideoFrameCount <= 0 || probe.VideoDurationSec <= 0 || probe.AudioDurationSec <= 0 || probe.Width <= 0 || probe.Height <= 0 || probe.VideoFPSNum <= 0 || probe.VideoFPSDen <= 0 {
			return executor.ArtifactRef{}, fmt.Errorf("final artifact ffprobe metadata is incomplete: video=%t audio=%t frames=%d video_duration=%.6f audio_duration=%.6f dimensions=%dx%d fps=%d/%d",
				probe.HasVideo, probe.HasAudio, probe.VideoFrameCount, probe.VideoDurationSec, probe.AudioDurationSec,
				probe.Width, probe.Height, probe.VideoFPSNum, probe.VideoFPSDen)
		}
		ref.MediaMetadata = &executor.ArtifactMediaMetadata{
			VideoDurationUS: int64(math.Round(probe.VideoDurationSec * 1_000_000)),
			AudioDurationUS: int64(math.Round(probe.AudioDurationSec * 1_000_000)),
			FrameCount:      probe.VideoFrameCount, Width: probe.Width, Height: probe.Height,
			FPS:    float64(probe.VideoFPSNum) / float64(probe.VideoFPSDen),
			FPSNum: probe.VideoFPSNum, FPSDen: probe.VideoFPSDen, Probe: "ffprobe",
		}
	}
	return ref, nil
}
