package fleet

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"velox-server/internal/store"
)

// WorkerConfigPayload is the allowlisted worker.env surface exposed through
// the Master. Arbitrary environment mutation is intentionally forbidden.
type WorkerConfigPayload struct {
	AudioMixStrategy string `json:"audio_mix_strategy,omitempty"`
	AudioMixProfile  *int   `json:"audio_mix_profile,omitempty"`
	// AssetDownloadConcurrency caps the worker's canonical byte-transfer pool.
	// The bounded range prevents an operator typo from creating an unbounded
	// connection/memory storm on a production worker.
	AssetDownloadConcurrency *int `json:"asset_download_concurrency,omitempty"`
	// PrefetchMaxConcurrent controls how many future assets may be admitted at
	// once. It must remain below AssetDownloadConcurrency so foreground asset
	// resolution always retains one transfer slot.
	PrefetchMaxConcurrent *int `json:"prefetch_max_concurrent,omitempty"`
	// CacheIdleTTLSeconds retains unleased, unprotected source assets for reuse.
	// Disk pressure and explicit cache reservations still control eviction.
	CacheIdleTTLSeconds *int `json:"cache_idle_ttl_seconds,omitempty"`
	// FMP4StreamProfile opens (1) or closes (0) the fragmented-MP4 admission
	// gate (VELOX_FMP4_STREAM_PROFILE) on an ALREADY-INSTALLED worker. It is
	// the canonical rollout path: deploy/runtime/worker.env.example only
	// seeds fresh hosts, and hand-editing worker.env is forbidden by
	// docs/operations/worker-rollout-paths.md §5. It is an admission gate,
	// never a job selector: jobs must still arrive with
	// output.profile_id=velox-h264-fmp4-stream-v1.
	FMP4StreamProfile          *int   `json:"fmp4_stream_profile,omitempty"`
	MasterPlanReceiptPublicKey string `json:"master_plan_receipt_public_key,omitempty"`
	MasterPlanReceiptKeyID     string `json:"master_plan_receipt_key_id,omitempty"`
}

// WorkerConfigExecutor updates the worker through the root-owned helper
// installed by prepare-host.sh. The SSH client never receives an arbitrary
// shell script or an operator-supplied path.
type WorkerConfigExecutor struct{ SSH BackendSSHClient }

func ValidReceiptKeyID(value string) bool {
	if len(value) == 0 || len(value) > 64 {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}

func NewWorkerConfigExecutor(ssh BackendSSHClient) *WorkerConfigExecutor {
	return &WorkerConfigExecutor{SSH: ssh}
}

func (e *WorkerConfigExecutor) ValidateProductionBackends() error {
	if e == nil || e.SSH == nil {
		return errors.New("worker config SSH client is not wired")
	}
	return nil
}

func (e *WorkerConfigExecutor) Execute(ctx context.Context, op *store.Operation) error {
	if err := e.ValidateProductionBackends(); err != nil {
		return fmt.Errorf("worker config: %w", err)
	}
	if op == nil || op.WorkerID == "" {
		return errors.New("worker config: worker_id is required")
	}
	var payload WorkerConfigPayload
	if err := json.Unmarshal(op.Payload, &payload); err != nil {
		return fmt.Errorf("worker config: invalid payload: %w", err)
	}
	if payload.AudioMixStrategy == "" && payload.AudioMixProfile == nil && payload.AssetDownloadConcurrency == nil && payload.PrefetchMaxConcurrent == nil && payload.CacheIdleTTLSeconds == nil && payload.FMP4StreamProfile == nil && payload.MasterPlanReceiptPublicKey == "" && payload.MasterPlanReceiptKeyID == "" {
		return errors.New("worker config: no supported settings requested")
	}
	command := "sudo -n /usr/local/sbin/velox-worker-set-config"
	if payload.AudioMixStrategy != "" {
		if payload.AudioMixStrategy != "legacy" && payload.AudioMixStrategy != "optimized" && payload.AudioMixStrategy != "auto" {
			return fmt.Errorf("worker config: invalid audio_mix_strategy %q", payload.AudioMixStrategy)
		}
		command += " --audio-mix-strategy " + payload.AudioMixStrategy
	}
	if payload.AudioMixProfile != nil {
		if *payload.AudioMixProfile != 0 && *payload.AudioMixProfile != 1 {
			return fmt.Errorf("worker config: invalid audio_mix_profile %d", *payload.AudioMixProfile)
		}
		command += fmt.Sprintf(" --audio-mix-profile %d", *payload.AudioMixProfile)
	}
	if payload.AssetDownloadConcurrency != nil {
		if *payload.AssetDownloadConcurrency < 1 || *payload.AssetDownloadConcurrency > 128 {
			return fmt.Errorf("worker config: asset_download_concurrency must be in [1,128], got %d", *payload.AssetDownloadConcurrency)
		}
		command += fmt.Sprintf(" --asset-download-concurrency %d", *payload.AssetDownloadConcurrency)
	}
	if payload.PrefetchMaxConcurrent != nil {
		if *payload.PrefetchMaxConcurrent < 1 || *payload.PrefetchMaxConcurrent > 127 {
			return fmt.Errorf("worker config: prefetch_max_concurrent must be in [1,127], got %d", *payload.PrefetchMaxConcurrent)
		}
		command += fmt.Sprintf(" --prefetch-max-concurrent %d", *payload.PrefetchMaxConcurrent)
	}
	if payload.CacheIdleTTLSeconds != nil {
		if *payload.CacheIdleTTLSeconds < 60 || *payload.CacheIdleTTLSeconds > 604800 {
			return fmt.Errorf("worker config: cache_idle_ttl_seconds must be in [60,604800], got %d", *payload.CacheIdleTTLSeconds)
		}
		command += fmt.Sprintf(" --cache-idle-ttl-seconds %d", *payload.CacheIdleTTLSeconds)
	}
	if payload.FMP4StreamProfile != nil {
		if *payload.FMP4StreamProfile != 0 && *payload.FMP4StreamProfile != 1 {
			return fmt.Errorf("worker config: invalid fmp4_stream_profile %d", *payload.FMP4StreamProfile)
		}
		command += fmt.Sprintf(" --fmp4-stream-profile %d", *payload.FMP4StreamProfile)
	}
	if payload.MasterPlanReceiptPublicKey != "" || payload.MasterPlanReceiptKeyID != "" {
		publicKey, err := base64.StdEncoding.DecodeString(payload.MasterPlanReceiptPublicKey)
		if err != nil || len(publicKey) != 32 || !ValidReceiptKeyID(payload.MasterPlanReceiptKeyID) {
			return errors.New("worker config: valid Ed25519 receipt public key and key id are required together")
		}
		command += " --master-plan-receipt-public-key " + payload.MasterPlanReceiptPublicKey
		command += " --master-plan-receipt-key-id " + payload.MasterPlanReceiptKeyID
	}
	if _, err := e.SSH.Run(ctx, op.WorkerID, command); err != nil {
		return fmt.Errorf("worker config: apply helper: %w", err)
	}
	return nil
}
