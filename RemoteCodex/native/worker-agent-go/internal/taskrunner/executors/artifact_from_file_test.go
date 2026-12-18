package executors

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"velox-worker-agent/internal/executor"
	"velox-worker-agent/internal/publisher"
)

// artifact_from_file_test.go pins the streaming SHA-256 in artifactFromFile:
// the executor finalize hash must equal a whole-buffer sha256.Sum256 for the
// same bytes (digest contract), while never buffering the file in memory.

func TestArtifactFromFile_HashMatchesBufferedSHA(t *testing.T) {
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		return publisher.MediaProbe{
			HasVideo: true, HasAudio: true, VideoDurationSec: 5.25, AudioDurationSec: 5.25,
			VideoFrameCount: 126, Width: 1920, Height: 1080, VideoFPSNum: 24, VideoFPSDen: 1,
		}, nil
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })

	dir := t.TempDir()
	path := filepath.Join(dir, "out.mp4")

	// Exceed the 1 MiB copy buffer so the streamer is forced to read more
	// than one chunk; this catches a short-read or premature-Sum bug that a
	// tiny fixture would miss.
	content := make([]byte, (1<<20)+137)
	for i := range content {
		content[i] = byte(i * 31)
	}
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	got, err := artifactFromFile(context.Background(), "video/mp4", path, nil)
	if err != nil {
		t.Fatalf("artifactFromFile: %v", err)
	}

	want := sha256.Sum256(content)
	if got.Hash != hex.EncodeToString(want[:]) {
		t.Fatalf("streamed hash = %s, want %s", got.Hash, hex.EncodeToString(want[:]))
	}
	if got.SizeBytes != int64(len(content)) {
		t.Fatalf("SizeBytes = %d, want %d", got.SizeBytes, len(content))
	}
	if got.URI != path {
		t.Fatalf("URI = %q, want %q", got.URI, path)
	}
	if got.Type != "video/mp4" {
		t.Fatalf("Type = %q, want %q", got.Type, "video/mp4")
	}
	if got.MediaMetadata == nil {
		t.Fatal("final video artifact did not include required ffprobe metadata")
	}
	if got.MediaMetadata.VideoDurationUS != 5_250_000 || got.MediaMetadata.AudioDurationUS != 5_250_000 ||
		got.MediaMetadata.FrameCount != 126 || got.MediaMetadata.Width != 1920 || got.MediaMetadata.Height != 1080 ||
		got.MediaMetadata.FPS != 24 || got.MediaMetadata.FPSNum != 24 || got.MediaMetadata.FPSDen != 1 {
		t.Fatalf("media metadata = %+v, want exact ffprobe facts", got.MediaMetadata)
	}
}

func TestArtifactFromFile_RejectsMissingFFprobeMetadata(t *testing.T) {
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		return publisher.MediaProbe{}, errors.New("ffprobe unavailable")
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })

	path := filepath.Join(t.TempDir(), "out.mp4")
	if err := os.WriteFile(path, []byte("not a verified media artifact"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	if _, err := artifactFromFile(context.Background(), "video/mp4", path, nil); err == nil {
		t.Fatal("final video artifact without ffprobe metadata must fail")
	}
}

func TestArtifactFromFile_RejectsEmptyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.mp4")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	if _, err := artifactFromFile(context.Background(), "video/mp4", path, nil); err == nil {
		t.Fatal("artifactFromFile on an empty file must fail")
	}
}

func TestArtifactFromFile_MissingFileFails(t *testing.T) {
	dir := t.TempDir()
	if _, err := artifactFromFile(context.Background(), "video/mp4", filepath.Join(dir, "nope.mp4"), nil); err == nil {
		t.Fatal("artifactFromFile on a missing file must fail")
	}
}

func TestArtifactFromFile_UnverifiedMuxerFactsCannotSkipProbe(t *testing.T) {
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		return publisher.MediaProbe{}, errors.New("ffprobe unavailable")
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })

	path := filepath.Join(t.TempDir(), "out.mp4")
	content := []byte("muxer-certified-output")
	if err := os.WriteFile(path, content, 0o640); err != nil {
		t.Fatal(err)
	}
	fallback := &executor.ArtifactMediaMetadata{
		VideoDurationUS: 5_000_000, AudioDurationUS: 5_000_000,
		FrameCount: 120, Width: 1920, Height: 1080, FPS: 24, FPSNum: 24, FPSDen: 1,
	}
	if _, err := artifactFromFile(context.Background(), "video/mp4", path, fallback); err == nil {
		t.Fatal("unverified native muxer metadata bypassed the independent output probe")
	}
}

func TestArtifactFromFile_ReusesIndependentlyVerifiedOutput(t *testing.T) {
	previousProbe := probeMediaDetails
	probeMediaDetails = func(context.Context, string) (publisher.MediaProbe, error) {
		t.Fatal("verified output should not be probed a second time")
		return publisher.MediaProbe{}, nil
	}
	t.Cleanup(func() { probeMediaDetails = previousProbe })

	path := filepath.Join(t.TempDir(), "out.mp4")
	content := []byte("verified-output")
	if err := os.WriteFile(path, content, 0o640); err != nil {
		t.Fatal(err)
	}
	verified := &executor.ArtifactMediaMetadata{
		VideoDurationUS: 5_000_000, AudioDurationUS: 5_000_000,
		FrameCount: 120, Width: 1920, Height: 1080, FPS: 24, FPSNum: 24, FPSDen: 1,
		Probe: "ffprobe", ProbeStatus: "VERIFIED_OUTPUT",
	}
	got, err := artifactFromFile(context.Background(), "video/mp4", path, verified)
	if err != nil {
		t.Fatalf("verified output metadata failed artifact: %v", err)
	}
	if got.Hash != func() string { sum := sha256.Sum256(content); return hex.EncodeToString(sum[:]) }() {
		t.Fatalf("artifact hash = %q, want hash of verified output", got.Hash)
	}
	if got.MediaMetadata == nil || got.MediaMetadata.Probe != "ffprobe" || got.MediaMetadata.ProbeStatus != "VERIFIED_OUTPUT" || got.MediaMetadata.FrameCount != 120 {
		t.Fatalf("metadata = %+v, want original independent probe facts", got.MediaMetadata)
	}
}
