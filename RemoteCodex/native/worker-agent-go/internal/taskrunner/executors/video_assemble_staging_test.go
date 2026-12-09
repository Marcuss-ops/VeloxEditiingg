package executors

import (
	"path/filepath"
	"strings"
	"testing"

	"velox-worker-agent/pkg/storage"
)

// TestFinalOutputPathKeepsLargeArtifactsOffTmpfs pins the staging ceiling: a
// 33-minute 1080p render is ~1 GB, and the 2026-12-09 incident left files that
// size in /dev/shm after a failed publish.
func TestFinalOutputPathKeepsLargeArtifactsOffTmpfs(t *testing.T) {
	root := t.TempDir()
	resolver, err := storage.New(storage.Config{
		CacheDir:    filepath.Join(root, "cache"),
		TempDir:     filepath.Join(root, "temp"),
		ArtifactDir: filepath.Join(root, "artifact"),
		ArtifactStaging: storage.ArtifactStagingConfig{
			Enabled: true, Dir: filepath.Join(root, "shm"), MaxPercent: 99, ReserveBytes: 1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := resolver.EnsureDirs(); err != nil {
		t.Fatal(err)
	}

	// 33 minutes: the estimate is far above the 256 MB tmpfs ceiling.
	path, tmpfs := finalOutputPath(resolver, filepath.Join(root, "legacy"), "long-job", 33*60*1_000_000)
	if tmpfs {
		t.Fatalf("33-minute output resolved to tmpfs: %s", path)
	}
	if !strings.HasPrefix(path, resolver.Config().ArtifactDir) {
		t.Fatalf("path = %s, want ARTIFACT_FINAL root %s", path, resolver.Config().ArtifactDir)
	}

	// A short output may still use the tmpfs staging lane.
	short, shortTmpfs := finalOutputPath(resolver, filepath.Join(root, "legacy"), "short-job", 10*1_000_000)
	if !shortTmpfs || !strings.HasPrefix(short, resolver.Config().ArtifactStaging.Dir) {
		t.Fatalf("short output = %s tmpfs=%v, want ARTIFACT_STAGING", short, shortTmpfs)
	}
}

// TestFinalOutputPathHonoursEnvironmentCeiling proves the ceiling is an
// operator knob, not a hard-coded surprise.
func TestFinalOutputPathHonoursEnvironmentCeiling(t *testing.T) {
	root := t.TempDir()
	resolver, err := storage.New(storage.Config{
		CacheDir:    filepath.Join(root, "cache"),
		TempDir:     filepath.Join(root, "temp"),
		ArtifactDir: filepath.Join(root, "artifact"),
		ArtifactStaging: storage.ArtifactStagingConfig{
			Enabled: true, Dir: filepath.Join(root, "shm"), MaxPercent: 99, ReserveBytes: 1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := resolver.EnsureDirs(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VELOX_ARTIFACT_STAGING_MAX_BYTES", "1024")

	path, tmpfs := finalOutputPath(resolver, filepath.Join(root, "legacy"), "job", 10*1_000_000)
	if tmpfs {
		t.Fatalf("output resolved to tmpfs despite a 1 KiB ceiling: %s", path)
	}
}
