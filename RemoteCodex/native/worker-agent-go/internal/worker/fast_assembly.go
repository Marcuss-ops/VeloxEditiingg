package worker

import (
	"context"
	"fmt"
	"strings"
	"time"

	"velox-shared/assetref"
	videoContract "velox-shared/contract"
	"velox-shared/contract/assembly"
	"velox-worker-agent/internal/downloader"
	"velox-worker-agent/internal/executor"
	"velox-worker-agent/internal/prefetch"
	"velox-worker-agent/internal/taskrunner"
	"velox-worker-agent/internal/telemetry"
)

const fastAssemblyExecutorID = videoContract.VideoAssemblyCopyExecutorID

// FastAssemblyCertificate is emitted only after profile validation, complete
// local bindings, the strict copy-only executor, and output hash validation
// have all succeeded. It is a certificate of the path taken, not a lifecycle
// mutation of the master-owned task.
type FastAssemblyCertificate struct {
	JobID            string    `json:"job_id"`
	ProfileID        string    `json:"profile_id"`
	TimelineRevision uint64    `json:"timeline_revision"`
	PreparationHash  string    `json:"preparation_hash"`
	AssetCount       int       `json:"asset_count"`
	ConcatMode       string    `json:"concat_mode"`
	PacketCopy       bool      `json:"packet_copy"`
	FramesDecoded    int64     `json:"frames_decoded"`
	FramesEncoded    int64     `json:"frames_encoded"`
	CertifiedAt      time.Time `json:"certified_at"`
}

// FastAssemblyOutcome combines the task report and the copy-only certificate.
type FastAssemblyOutcome struct {
	Report      *taskrunner.TaskExecutionReport
	Certificate FastAssemblyCertificate
}

// ApplyFinalManifestDeltaAndFastAssemble is the atomic control-plane entry
// point for late-bound assembly. It accepts the delta, waits for its local
// artifact resolution, and starts assembly only when the resulting manifest
// is READY. A PREPARING manifest can therefore never consume an execution
// slot through this method.
func (w *Worker) ApplyFinalManifestDeltaAndFastAssemble(ctx context.Context, delta assembly.FinalManifestDelta, spec executor.TaskSpec) (prefetch.FinalManifestResult, FastAssemblyOutcome, error) {
	manifest, err := w.ApplyFinalManifestDelta(ctx, delta)
	if err != nil {
		return prefetch.FinalManifestResult{}, FastAssemblyOutcome{}, err
	}
	if !manifest.Ready {
		return manifest, FastAssemblyOutcome{}, fmt.Errorf("fast assembly deferred: final manifest state is %s", manifest.State)
	}
	outcome, err := w.RunReadyFastAssembly(ctx, spec)
	return manifest, outcome, err
}

// RunReadyFastAssembly runs the zero-download assembly path for a compiled
// RenderPlanV2. It refuses to start unless the Final Manifest is READY and
// every plan asset has a verified local binding. The existing
// video.assemble.copy.v1 executor then performs its own independent profile,
// stream-identity, keyframe, concat and packet-copy gates.
func (w *Worker) RunReadyFastAssembly(ctx context.Context, spec executor.TaskSpec) (FastAssemblyOutcome, error) {
	if w == nil {
		return FastAssemblyOutcome{}, fmt.Errorf("worker: nil worker")
	}
	if spec.ExecutorID != fastAssemblyExecutorID {
		return FastAssemblyOutcome{}, fmt.Errorf("fast assembly requires executor %q, got %q", fastAssemblyExecutorID, spec.ExecutorID)
	}
	manifestResult := w.FinalAssemblyManifestSnapshot()
	if !manifestResult.Ready || manifestResult.State != prefetch.FinalManifestReady {
		return FastAssemblyOutcome{}, fmt.Errorf("fast assembly refused: final manifest is %s, want READY", manifestResult.State)
	}
	if manifestResult.Manifest.JobID != spec.JobID {
		return FastAssemblyOutcome{}, fmt.Errorf("fast assembly job_id=%q does not match manifest job_id=%q", spec.JobID, manifestResult.Manifest.JobID)
	}
	if w.taskRunner == nil {
		return FastAssemblyOutcome{}, fmt.Errorf("fast assembly requires a configured task runner")
	}
	plan, err := decodeFastAssemblyPlan(spec)
	if err != nil {
		return FastAssemblyOutcome{}, err
	}
	profile, err := videoContract.KnownCanonicalVideoProfileV1(plan.Output.ProfileID)
	if err != nil {
		return FastAssemblyOutcome{}, fmt.Errorf("fast assembly profile gate: %w", err)
	}
	if manifestResult.Manifest.ExpectedProfile != profile.ProfileID {
		return FastAssemblyOutcome{}, fmt.Errorf("fast assembly profile mismatch: manifest=%q plan=%q", manifestResult.Manifest.ExpectedProfile, profile.ProfileID)
	}
	if uint64(plan.TimelineRevision) != manifestResult.Manifest.TimelineRevision || !sameFastDigest(plan.TimelineSHA256, manifestResult.Manifest.TimelineHash) {
		return FastAssemblyOutcome{}, fmt.Errorf("fast assembly timeline identity does not match final manifest")
	}

	assetsReady, assetsMissing := w.fastAssemblyAssetAvailability(plan, manifestResult)
	telemetry.GetPrometheusMetrics().RecordAssemblyExecution(assetsReady, assetsMissing, 0)
	if assetsMissing > 0 {
		if repairErr := w.rePrefetchFastAssemblyAssets(ctx, spec.JobID, plan); repairErr != nil {
			return FastAssemblyOutcome{}, fmt.Errorf("fast assembly asset gate: %d assets are missing or unverifiable at execution; fail-closed re-prefetch failed: %w", assetsMissing, repairErr)
		}
		return FastAssemblyOutcome{}, fmt.Errorf("fast assembly asset gate: %d assets were missing or unverifiable at execution; assets were re-prefetched and this attempt was refused for a fresh preparation pass", assetsMissing)
	}
	bindings, err := w.fastAssemblyBindings(plan, manifestResult)
	if err != nil {
		return FastAssemblyOutcome{}, err
	}
	// Record binding evidence: this is the exact point where we know
	// which file the renderer will consume. Emit asset.binding_consumed
	// for each asset so the attempt timeline proves prefetch consumed
	// the prefetched file.
	w.recordBindingEvidence(ctx, spec.JobID, plan, manifestResult, bindings)
	report, err := w.taskRunner.RunWithBindings(ctx, spec, bindings)
	if err != nil {
		return FastAssemblyOutcome{Report: &report}, fmt.Errorf("fast assembly execution: %w", err)
	}
	if report.Status != "succeeded" {
		return FastAssemblyOutcome{Report: &report}, fmt.Errorf("fast assembly failed: code=%q detail=%q", report.ErrorCode, report.ErrorDetail)
	}
	certificate, err := certifyFastAssembly(spec.JobID, manifestResult.Manifest, plan, report)
	if err != nil {
		return FastAssemblyOutcome{Report: &report}, err
	}
	return FastAssemblyOutcome{Report: &report, Certificate: certificate}, nil
}

// rePrefetchFastAssemblyAssets repairs cache availability after the metric
// gate detects a missing asset. It resolves every manifest entry because the
// cache resolver can cheaply certify existing hits and fetch only missing
// bytes. The current attempt remains failed closed; a later attempt must pass
// the normal prepared-asset and binding checks again.
func (w *Worker) rePrefetchFastAssemblyAssets(ctx context.Context, jobID string, plan *videoContract.CompiledRenderPlanV2) error {
	resolver := w.assetCacheResolver()
	if resolver == nil {
		return fmt.Errorf("cache resolver unavailable")
	}
	for _, asset := range fastAssemblyPlanAssets(plan) {
		assetKey := strings.TrimSpace(asset.AssetKey)
		if assetKey == "" {
			assetKey = asset.AssetID
		}
		if assetKey == "" {
			return fmt.Errorf("asset manifest has no asset key or id")
		}
		_, err := resolver.Resolve(ctx, downloader.DownloadRequest{
			JobID: jobID, AssetKey: assetref.AssetKey(assetKey), AssetID: asset.AssetID,
			Role: downloader.RoleFromString(asset.Kind), Source: "worker_direct_source",
			SourceURI: w.sourceLocator(asset.AssetID), SHA256: assetref.ContentHash(asset.SHA256),
			SizeBytes: asset.SizeBytes, MIMEType: asset.MIME, Priority: downloader.DefaultPriority,
		})
		if err != nil {
			return fmt.Errorf("asset %s: %w", asset.AssetID, err)
		}
	}
	return nil
}

func decodeFastAssemblyPlan(spec executor.TaskSpec) (*videoContract.CompiledRenderPlanV2, error) {
	plan, err := videoContract.DecodeCompiledRenderPlanV2Payload(spec.Payload)
	if err != nil {
		return nil, fmt.Errorf("fast assembly plan decode: %w", err)
	}
	if plan == nil {
		return nil, fmt.Errorf("fast assembly requires a compiled RenderPlanV2 JSON payload")
	}
	if plan.Output.ProfileID == "" {
		return nil, fmt.Errorf("fast assembly profile gate: output.profile_id is required")
	}
	return plan, nil
}

func certifyFastAssembly(jobID string, manifest assembly.FinalAssemblyManifest, plan *videoContract.CompiledRenderPlanV2, report taskrunner.TaskExecutionReport) (FastAssemblyCertificate, error) {
	if report.RawMetrics == nil {
		return FastAssemblyCertificate{}, fmt.Errorf("fast assembly certificate rejected: raw metrics are missing")
	}
	concatMode := report.RawMetrics.ConcatMode
	if concatMode != "packet_copy" {
		return FastAssemblyCertificate{}, fmt.Errorf("fast assembly certificate rejected: concat_mode=%q, want packet_copy", concatMode)
	}
	if !report.RawMetrics.FinalConcatStreamCopy {
		return FastAssemblyCertificate{}, fmt.Errorf("fast assembly certificate rejected: packet_copy=false, want true")
	}
	if len(report.Outputs) != 1 || strings.TrimSpace(report.Outputs[0].Hash) == "" || report.Outputs[0].SizeBytes <= 0 {
		return FastAssemblyCertificate{}, fmt.Errorf("fast assembly certificate rejected: final output lacks verified hash/size")
	}
	return FastAssemblyCertificate{
		JobID: jobID, ProfileID: plan.Output.ProfileID, TimelineRevision: manifest.TimelineRevision,
		PreparationHash: manifest.PreparationHash, AssetCount: len(plan.Assets), ConcatMode: concatMode,
		PacketCopy: true, FramesDecoded: report.RawMetrics.FramesDecoded,
		FramesEncoded: report.RawMetrics.FramesEncoded, CertifiedAt: time.Now().UTC(),
	}, nil
}

func sameFastDigest(left, right string) bool {
	left = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(left)), "sha256:")
	right = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(right)), "sha256:")
	return left != "" && left == right
}
