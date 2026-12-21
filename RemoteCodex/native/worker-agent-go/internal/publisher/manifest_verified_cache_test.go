package publisher

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestVerifiedManifestRetriesFailedProbe(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	probe := filepath.Join(dir, "ffprobe")
	writeProbe := func(body string) {
		t.Helper()
		if err := os.WriteFile(probe, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, "clip.mp4")
	data := []byte("verified media fixture")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	size := int64(len(data))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ComputeVerifiedLocalManifest(ctx, path, digest, size); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request: %v", err)
	}

	writeProbe("exit 1")
	manifest, err := ComputeVerifiedLocalManifest(context.Background(), path, digest, size)
	if err != nil || manifest.FfprobeOK || manifest.FfprobeErr == "" {
		t.Fatalf("failed probe: manifest=%+v err=%v", manifest, err)
	}
	if _, err := os.Stat(verifiedManifestSidecarPath(path, digest)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed probe should leave no sidecar, stat error=%v", err)
	}

	// Model a negative cache entry written by an older worker.
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := persistVerifiedManifestSidecar(path, entryFromOutputManifest(manifest, info.ModTime().UnixNano(), ProbeMetadata)); err != nil {
		t.Fatal(err)
	}
	writeProbe(`printf '%s\n' '{"streams":[{"codec_type":"video","codec_name":"h264","width":32,"height":32},{"codec_type":"audio","codec_name":"aac"}]}'`)
	manifest, err = ComputeVerifiedLocalManifest(context.Background(), path, digest, size)
	if err != nil || !manifest.FfprobeValid {
		t.Fatalf("recovered probe: manifest=%+v err=%v", manifest, err)
	}

	writeProbe("exit 1")
	manifest, err = ComputeVerifiedLocalManifest(context.Background(), path, digest, size)
	if err != nil || !manifest.FfprobeValid {
		t.Fatalf("successful sidecar reuse: manifest=%+v err=%v", manifest, err)
	}
}
