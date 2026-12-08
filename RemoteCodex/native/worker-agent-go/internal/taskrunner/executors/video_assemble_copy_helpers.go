package executors

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"time"

	"velox-shared/iopool"
	"velox-worker-agent/internal/executor"
	"velox-worker-agent/internal/publisher"
	"velox-worker-agent/pkg/storage"
)

var probeMediaDetails = publisher.ProbeMediaDetails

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

func artifactFromFile(kind, path string) (executor.ArtifactRef, error) {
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
		probeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		probe, err := probeMediaDetails(probeCtx, path)
		if err != nil {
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
