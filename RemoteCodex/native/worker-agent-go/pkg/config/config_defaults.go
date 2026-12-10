// Package config / config_defaults.go — safe-by-default value population.
//
// DefaultConfig builds a fresh WorkerConfig with sensible defaults;
// applyDefaults back-fills fields missing from older JSON configs. Both
// paths converge on the same defaulting code so there is a single source
// of truth for fallback values.
package config

import (
	"os"

	"velox-shared/identity"
)

// DefaultTmpfsThresholdBytes is the default size gate for StorageResolver
// tmpfs placement (Fase E1): ATTEMPT_TEMP files strictly smaller than this
// may land on TmpfsDir; at/above it they always land on TempDir (NVMe).
// 64 MiB is a benchmarked starting point for small manifests, concat lists,
// metadata, small audio fragments and control files — never large
// intermediates or the final artifact.
const DefaultTmpfsThresholdBytes int64 = 64 * 1024 * 1024

const (
	DefaultAssetDownloadConcurrency                 = 8
	DefaultPublisherConcurrency                     = 4
	DefaultProgressivePartConcurrency               = 4
	DefaultAssetChunkedDownloadThresholdBytes int64 = 64 * 1024 * 1024
	DefaultAssetChunkedDownloadConcurrency          = 4
	// DefaultPrefetchMaxConcurrent is the per-worker prefetch pool. Two
	// serialized every asset of every prefetched job behind a 2-slot gate,
	// while the worker still refused to start a claim until StrictPrefetch
	// finished: raising the pool is the safe lever, not removing the strict
	// boundary. Six is the audited first step (DefaultAssetDownloadConcurrency
	// is 8; prefetch is metadata+asset work, not a full render).
	DefaultPrefetchMaxConcurrent               = 6
	DefaultPrefetchByteBudget            int64 = 20 * 1024 * 1024 * 1024
	DefaultPrefetchRAMBudgetBytes        int64 = 512 * 1024 * 1024
	DefaultPrefetchRAMMaxAssetBytes      int64 = 128 * 1024 * 1024
	DefaultPrefetchDiskRestrictedPercent       = 70
	DefaultPrefetchDiskCriticalPercent         = 85
	DefaultPrefetchDiskRecoveryPercent         = 75
)

// Artifact tmpfs staging (ARTIFACT_STAGING) safe defaults. The feature is
// opt-in (ArtifactTmpfsEnabled=false), but the tuning knobs always hold
// sane values so toggling VELOX_ARTIFACT_TMPFS_ENABLED on later cannot pair
// with a zero max-percent or a zero reserve.
const (
	DefaultArtifactTmpfsMaxPercent         = 65
	DefaultArtifactTmpfsReserveBytes int64 = 512 * 1024 * 1024 // 512 MiB
)

// Cache pressure-eviction defaults (RW-PROD cache pressure controller):
// evict only above the high watermark, stop at the low watermark
// (hysteresis), bounded batch, and a 30s tick cadence.
const (
	DefaultCacheHighWatermarkPercent = 80
	DefaultCacheLowWatermarkPercent  = 72
	DefaultCacheEvictionBatchSize    = 128
	DefaultCacheEvictionIntervalSecs = 30
)

// Background integrity-scrubber defaults. The scrubber is opt-in
// (CacheScrubEnabled=false), but the tuning knobs always hold sane values so
// toggling VELOX_CACHE_SCRUB_ENABLED on later cannot pair with a zero budget
// or interval. A 256 MiB budget per hour re-verifies the cache slowly enough
// that a render's NVMe headroom is never contended.
const (
	DefaultCacheScrubIntervalSecs    = 3600
	DefaultCacheScrubBytesPerPass    = 256 * 1024 * 1024 // 256 MiB
	DefaultCacheScrubMaxBlobsPerPass = 8
)

// GenerateWorkerID creates a unique worker ID in the format "worker-{8-char-hex}".
//
// Implementation lives in shared/identity so that the Velox master server and
// the worker agent share the exact same entropy source and format. This
// keeps ID-generation stable across the ecosystem and avoids drift.
func GenerateWorkerID() string {
	return identity.GenerateWorkerID()
}

// DefaultConfig creates a WorkerConfig with sensible default values.
// If workDir is empty, it defaults to "/opt/velox".
//
// DefaultConfig intentionally does NOT set `Environment` — that decision
// is owned by applyDefaults() so the JSON path (applyDefaults → applyEnvOverrides)
// and the DefaultConfig path (applyDefaults → applyEnvOverrides) converge on
// the same code. Setting it here would create a second source of truth.
func DefaultConfig(workDir string) *WorkerConfig {
	if workDir == "" {
		workDir = "/opt/velox"
	}

	return &WorkerConfig{
		MasterURL:       "http://localhost:8000",
		WorkerID:        GenerateWorkerID(),
		WorkerName:      "velox-worker",
		WorkDir:         workDir,
		LogLevel:        "info",
		BundleVersion:   "",
		ProtocolVersion: "v3",
		MaxActiveJobs:   0,    // auto-size from available CPU capacity; positive values override
		HealthPort:      8081, // Health HTTP endpoint for Docker HEALTHCHECK
		PrometheusPort:  9090, // Prometheus metrics endpoint
		WorkerSecret:    "",   // Set via EnvWorkerSecret or credential-file fallback
	}
}

// applyDefaults fills in backward-compatible defaults for fields that may be
// missing from older config files.
func (c *WorkerConfig) applyDefaults() {
	if c == nil {
		return
	}
	if c.HealthPort == 0 {
		c.HealthPort = 8081
	}
	if c.PrometheusPort == 0 {
		c.PrometheusPort = 9090
	}
	// RW-PROD-004: default disk-free floor in MiB. The disk watcher
	// (composition root) downsamples to bytes for ReadyState.SetDiskState.
	// 256 MiB matches the bootstrap output smoke-test envelope.
	if c.MinDiskFreeMB <= 0 {
		c.MinDiskFreeMB = 256
	}
	// Environment safe-by-default. The actual env-var overlay
	// (`VELOX_ENV`) runs after this in `applyEnvOverrides`; both layers
	// land on "production" if the operator never declares anything.
	if c.Environment == "" {
		c.Environment = "production"
	}
	// Step 6/8: canonical root for ALL mutable worker state. Wired
	// into StateDirValidator (fail-fast) and consumed by the
	// cache/blob constructors. Default "/var/lib/velox/worker"
	// matches canonical_worker_runtime.yml (UID 10001 mounts the
	// host /var/lib/velox/worker into the container at the same
	// path). Operators can pin to a different root via VELOX_STATE_DIR.
	if c.StateDir == "" {
		c.StateDir = "/var/lib/velox/worker"
	}
	// RW-PROD-002: output & scratch directories for the C++ engine.
	// Main.go injects VELOX_VIDEO_ENGINE_CPP_BIN as a CLI override
	// later; these defaults keep the doctor functional even when
	// the operator has not set the env var.
	if c.OutputDir == "" {
		c.OutputDir = "/tmp/velox/scene-composite"
	}
	if c.TempDir == "" {
		c.TempDir = os.TempDir() + "/velox-worker"
	}
	// Fase E1: tmpfs backing stays OPT-OUT (empty disables it) but the
	// size gate always has a benchmarked default so a configured
	// tmpfs_dir can never pair with a zero/negative threshold.
	if c.TmpfsThresholdBytes <= 0 {
		c.TmpfsThresholdBytes = DefaultTmpfsThresholdBytes
	}
	// Artifact tmpfs staging: the feature stays opt-out, but the tuning
	// knobs are repaired so an enabled staging never pairs with a
	// zero/negative max-percent or reserve. Validate() enforces the
	// [1,99] range on the operator-supplied value.
	if c.ArtifactTmpfsMaxPercent <= 0 {
		c.ArtifactTmpfsMaxPercent = DefaultArtifactTmpfsMaxPercent
	}
	if c.ArtifactTmpfsReserveBytes <= 0 {
		c.ArtifactTmpfsReserveBytes = DefaultArtifactTmpfsReserveBytes
	}
	// Cache pressure-eviction tuning: safe defaults so a missing/invalid
	// value can never pair a zero watermark or batch with the cleanup loop.
	// Validate() enforces the low<high hysteresis and [1,100] range on the
	// operator-supplied values.
	if c.CacheHighWatermarkPercent <= 0 {
		c.CacheHighWatermarkPercent = DefaultCacheHighWatermarkPercent
	}
	if c.CacheLowWatermarkPercent <= 0 {
		c.CacheLowWatermarkPercent = DefaultCacheLowWatermarkPercent
	}
	if c.CacheEvictionBatchSize <= 0 {
		c.CacheEvictionBatchSize = DefaultCacheEvictionBatchSize
	}
	if c.CacheEvictionIntervalSecs <= 0 {
		c.CacheEvictionIntervalSecs = DefaultCacheEvictionIntervalSecs
	}
	// Background integrity scrubber: opt-in via CacheScrubEnabled, but the
	// interval/byte-budget/blob-count knobs are repaired so an enabled scrub
	// never pairs with a zero value. Validate() fail-closes on the enabled
	// combination.
	if c.CacheScrubIntervalSecs <= 0 {
		c.CacheScrubIntervalSecs = DefaultCacheScrubIntervalSecs
	}
	if c.CacheScrubBytesPerPass <= 0 {
		c.CacheScrubBytesPerPass = DefaultCacheScrubBytesPerPass
	}
	if c.CacheScrubMaxBlobsPerPass <= 0 {
		c.CacheScrubMaxBlobsPerPass = DefaultCacheScrubMaxBlobsPerPass
	}
	if c.AssetDownloadConcurrency <= 0 {
		c.AssetDownloadConcurrency = DefaultAssetDownloadConcurrency
	}
	if c.PublisherConcurrency <= 0 {
		c.PublisherConcurrency = DefaultPublisherConcurrency
	}
	if c.RenderX264Preset == "" {
		c.RenderX264Preset = "medium"
	}
	// Keep the historical seek-friendly output by default. The env override
	// is applied after defaults, so VELOX_RENDER_FASTSTART=false remains the
	// explicit low-latency opt-out for production workers.
	if !c.RenderFastStartSet {
		c.RenderFastStart = true
	}
	if c.ProgressivePartConcurrency <= 0 {
		c.ProgressivePartConcurrency = DefaultProgressivePartConcurrency
	}
	// Chunked-download tuning is safe-by-default even when the feature is off:
	// the threshold and concurrency always hold sane values so toggling
	// VELOX_ASSET_CHUNKED_DOWNLOAD on later cannot pair with a zero/negative
	// threshold or a zero pool.
	if c.AssetChunkedDownloadThresholdBytes <= 0 {
		c.AssetChunkedDownloadThresholdBytes = DefaultAssetChunkedDownloadThresholdBytes
	}
	if c.AssetChunkedDownloadConcurrency <= 0 {
		c.AssetChunkedDownloadConcurrency = DefaultAssetChunkedDownloadConcurrency
	}
	// A legacy config that never mentioned chunked download gets the
	// parallel path (one TCP stream on a >=64 MiB asset was the bottleneck).
	// An explicit JSON/env false is preserved via AssetChunkedDownloadSet.
	if !c.AssetChunkedDownloadSet {
		c.AssetChunkedDownloadEnabled = true
		c.AssetChunkedDownloadSet = true
	}
	if c.PrefetchHorizonJobs <= 0 {
		c.PrefetchHorizonJobs = 3
	}
	if c.PrefetchProtectionLookaheadJobs <= 0 {
		c.PrefetchProtectionLookaheadJobs = 10
	}
	if c.PrefetchMaxConcurrent <= 0 {
		c.PrefetchMaxConcurrent = DefaultPrefetchMaxConcurrent
	}
	if c.PrefetchByteBudget <= 0 {
		c.PrefetchByteBudget = DefaultPrefetchByteBudget
	}
	if c.PrefetchDiskRestrictedPercent <= 0 {
		c.PrefetchDiskRestrictedPercent = DefaultPrefetchDiskRestrictedPercent
	}
	if c.PrefetchDiskCriticalPercent <= 0 {
		c.PrefetchDiskCriticalPercent = DefaultPrefetchDiskCriticalPercent
	}
	if c.PrefetchDiskRecoveryPercent <= 0 {
		c.PrefetchDiskRecoveryPercent = DefaultPrefetchDiskRecoveryPercent
	}
	if c.PrefetchRAMBudgetBytes <= 0 {
		c.PrefetchRAMBudgetBytes = DefaultPrefetchRAMBudgetBytes
	}
	if c.PrefetchRAMMaxAssetBytes <= 0 {
		c.PrefetchRAMMaxAssetBytes = DefaultPrefetchRAMMaxAssetBytes
	}
	if c.PrefetchRAMMinFutureRefs <= 0 {
		c.PrefetchRAMMinFutureRefs = 2
	}
	if c.PrefetchRAMMaxNextUseDistance <= 0 {
		c.PrefetchRAMMaxNextUseDistance = 3
	}
	if c.VideoEngineCppBin == "" {
		c.VideoEngineCppBin = "velox-render-cpp"
	}
}
