package executors

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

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

	got, err := artifactFromFile("video/mp4", path)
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
	if _, err := artifactFromFile("video/mp4", path); err == nil {
		t.Fatal("final video artifact without ffprobe metadata must fail")
	}
}

func TestArtifactFromFile_RejectsEmptyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.mp4")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	if _, err := artifactFromFile("video/mp4", path); err == nil {
		t.Fatal("artifactFromFile on an empty file must fail")
	}
}

func TestArtifactFromFile_MissingFileFails(t *testing.T) {
	dir := t.TempDir()
	if _, err := artifactFromFile("video/mp4", filepath.Join(dir, "nope.mp4")); err == nil {
		t.Fatal("artifactFromFile on a missing file must fail")
	}
}
