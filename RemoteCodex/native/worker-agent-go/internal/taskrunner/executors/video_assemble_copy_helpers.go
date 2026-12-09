package executors

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"velox-shared/iopool"
	"velox-worker-agent/internal/executor"
	"velox-worker-agent/pkg/storage"
)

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
	return executor.ArtifactRef{Type: kind, Hash: hex.EncodeToString(hash.Sum(nil)), URI: path, SizeBytes: info.Size()}, nil
}
