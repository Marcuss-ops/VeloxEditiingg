package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"reflect"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/taskgraph"
	"velox-shared/contract"
)

func (h *Handlers) assetAdmissionEnvelope(ctx context.Context, req SubmitJobRequest, plan *contract.CompiledRenderPlanV2, identity intakeIdentity) (int, gin.H, bool) {
	if plan == nil {
		return 0, nil, false
	}
	if req.RuntimeAssetsPending && !identity.DryRun {
		return 0, nil, false
	}
	if req.RuntimeAssetsPending && identity.DryRun {
		for _, asset := range plan.Assets {
			if asset.Kind == "video" {
				return http.StatusUnprocessableEntity, gin.H{"ok": false, "error_code": "VIDEO_CERTIFICATION_DEFERRED", "asset_id": asset.AssetID, "retryable": false, "message": "dry run cannot certify deferred assets; certify and read back the immutable source before rendering"}, true
			}
		}
	}
	requirements, conflict := compiledPlanAssetRequirements(plan)
	if conflict != nil {
		return http.StatusUnprocessableEntity, gin.H{
			"ok": false, "error": "invalid_asset_identity", "message": "compiled plan contains conflicting asset identities",
		}, true
	}
	if len(requirements) == 0 {
		return 0, nil, false
	}
	if h == nil || h.assetAdmissionChecker == nil {
		// Isolated handler tests that do not construct the production bootstrap
		// omit Config. A configured server must fail closed if the checker is
		// not wired.
		if h == nil || h.cfg == nil {
			return 0, nil, false
		}
		return http.StatusServiceUnavailable, gin.H{
			"ok": false, "error": "asset_preflight_unavailable", "message": "asset admission dependencies are not configured",
		}, true
	}
	report, err := h.assetAdmissionChecker.AdmissionPreflight(ctx, requirements)
	if err != nil {
		return http.StatusServiceUnavailable, gin.H{
			"ok": false, "error": "asset_preflight_unavailable", "message": "asset admission could not read required metadata",
		}, true
	}
	if report == nil {
		return http.StatusServiceUnavailable, gin.H{
			"ok": false, "error": "asset_preflight_unavailable", "message": "asset admission returned no result",
		}, true
	}
	expected := make(map[string]struct{}, len(requirements))
	for _, requirement := range requirements {
		expected[requirement.AssetID] = struct{}{}
	}
	seen := make(map[string]struct{}, len(report.Items))
	var details []gin.H
	verifiedDurations := make(map[string]int64, len(report.Items))
	for _, item := range report.Items {
		if _, ok := expected[item.AssetID]; !ok {
			return http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_preflight_unavailable", "message": "asset admission returned an unrelated result"}, true
		}
		if _, duplicate := seen[item.AssetID]; duplicate {
			return http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_preflight_unavailable", "message": "asset admission returned duplicate results"}, true
		}
		seen[item.AssetID] = struct{}{}
		if item.State != "READY_LOCAL" && item.State != "READY_EXTERNAL" && item.State != "READY_WORKER" {
			path := "compiled_render_plan.assets"
			if len(item.Paths) > 0 {
				path = item.Paths[0]
			}
			details = append(details, gin.H{"path": path, "asset_id": item.AssetID, "issue": item.Issue})
			continue
		}
		if item.MediaDurationUS > 0 {
			verifiedDurations[item.AssetID] = item.MediaDurationUS
		}
	}
	if len(seen) != len(expected) {
		return http.StatusServiceUnavailable, gin.H{"ok": false, "error": "asset_preflight_unavailable", "message": "asset admission returned incomplete results"}, true
	}
	for i := range plan.Assets {
		asset := plan.Assets[i]
		if asset.Kind != "video" {
			continue
		}
		// Production routes always have the live worker registry. Keep isolated
		// handler fixtures usable, while a configured service fails closed when
		// either the certifier capability or the persistent registry is absent.
		if h == nil || h.workerRegistry == nil {
			if h != nil && h.cfg != nil {
				return http.StatusServiceUnavailable, gin.H{
					"ok": false, "error_code": "VIDEO_SOURCE_CERTIFICATION_UNAVAILABLE",
					"asset_id": asset.AssetID, "retryable": true,
				}, true
			}
			continue
		}
		certifierAvailable := false
		assemblyAvailable := false
		for _, worker := range h.workerRegistry.ListLiveCapabilitySnapshot(time.Now().UTC()) {
			if hasVideoSourceCertification(worker) {
				certifierAvailable = true
			}
			if hasVideoAssemblyCopyWorker(worker) {
				assemblyAvailable = true
			}
		}
		if !certifierAvailable {
			return http.StatusServiceUnavailable, gin.H{"ok": false, "error_code": "VIDEO_SOURCE_CERTIFICATION_UNAVAILABLE", "asset_id": asset.AssetID, "retryable": true}, true
		}
		if !assemblyAvailable {
			return http.StatusServiceUnavailable, gin.H{"ok": false, "error_code": "VIDEO_ASSEMBLY_UNAVAILABLE", "asset_id": asset.AssetID, "retryable": true}, true
		}
		if h == nil || h.assetService == nil {
			if h.cfg != nil {
				return http.StatusServiceUnavailable, gin.H{"ok": false, "error_code": "VIDEO_CERTIFICATE_REGISTRY_UNAVAILABLE", "asset_id": asset.AssetID}, true
			}
			continue
		}
		certificate, found, certErr := h.assetService.GetVideoSourceCertificate(ctx, asset.SHA256)
		if certErr != nil {
			return http.StatusServiceUnavailable, gin.H{"ok": false, "error_code": "VIDEO_CERTIFICATE_LOOKUP_FAILED", "asset_id": asset.AssetID}, true
		}
		if !found {
			return http.StatusUnprocessableEntity, gin.H{
				"ok": false, "error_code": "VIDEO_CERTIFICATE_REQUIRED", "asset_id": asset.AssetID,
				"sha256": asset.SHA256, "retryable": false,
				"message": "video source must be certified by the current worker capability before rendering",
			}, true
		}
		if asset.SourceCertificate == nil {
			return http.StatusUnprocessableEntity, gin.H{
				"ok": false, "error_code": "VIDEO_CERTIFICATE_REQUIRED", "asset_id": asset.AssetID,
				"sha256": asset.SHA256, "retryable": false,
				"message": "attach the verified source certificate to the canonical plan before rendering",
			}, true
		}
		if !reflect.DeepEqual(asset.SourceCertificate, certificate) {
			return http.StatusUnprocessableEntity, gin.H{"ok": false, "error_code": "VIDEO_CERTIFICATE_MISMATCH", "asset_id": asset.AssetID, "sha256": asset.SHA256, "retryable": false}, true
		}
	}
	if len(details) > 0 {
		return http.StatusUnprocessableEntity, gin.H{
			"ok": false, "error": "invalid_assets", "message": "one or more compiled plan assets are unavailable or have stale identity", "details": details,
		}, true
	}

	// Validate source windows against the registry's verified duration, not a
	// producer-supplied duration in the plan. This only changes a private copy
	// used for validation; persisted plan bytes and hashes remain untouched.
	verifiedPlan := *plan
	verifiedPlan.Assets = append([]contract.AssetRefV2(nil), plan.Assets...)
	for i := range verifiedPlan.Assets {
		if verifiedPlan.Assets[i].SourceCertificate == nil {
			if durationUS := verifiedDurations[verifiedPlan.Assets[i].AssetID]; durationUS > 0 {
				verifiedPlan.Assets[i].DurationUS = durationUS
			}
		}
	}
	if durationUS := verifiedDurations[verifiedPlan.FinalAudio.AssetID]; durationUS > 0 {
		verifiedPlan.FinalAudio.DurationUS = durationUS
	}
	if violation := certifiedSourceWindowPastEnd(&verifiedPlan); violation != nil {
		return http.StatusUnprocessableEntity, gin.H{
			"ok": false, "error_code": "WINDOW_PAST_SOURCE", "retryable": false,
			"asset_id": violation.AssetID, "segment_id": violation.SegmentID,
			"requested_start_frame": violation.StartFrame, "requested_end_frame": violation.EndFrame,
			"available_frames": violation.AvailableFrames, "excess_frames": violation.EndFrame - violation.AvailableFrames,
		}, true
	}
	if err := contract.ValidateCompiledRenderPlanV2(&verifiedPlan); err != nil {
		return http.StatusUnprocessableEntity, gin.H{
			"ok": false, "error": "invalid_plan_range", "message": "compiled plan exceeds verified media bounds",
			"details": []gin.H{{"path": "compiled_render_plan.video_tracks", "issue": "source_range_exceeds_verified_duration"}},
		}, true
	}
	return 0, nil, false
}

type sourceWindowViolation struct {
	AssetID, SegmentID                    string
	StartFrame, EndFrame, AvailableFrames int64
}

func certifiedSourceWindowPastEnd(plan *contract.CompiledRenderPlanV2) *sourceWindowViolation {
	assets := make(map[string]contract.AssetRefV2, len(plan.Assets))
	for _, asset := range plan.Assets {
		assets[asset.AssetID] = asset
	}
	for _, track := range plan.VideoTracks {
		for _, segment := range track.Segments {
			asset := assets[segment.AssetID]
			certificate := asset.SourceCertificate
			if asset.Kind != "video" || certificate == nil || certificate.Evidence.FPSNum <= 0 || certificate.Evidence.FPSDen <= 0 {
				continue
			}
			endUS := segment.SourceInUS + segment.SourceDurationUS
			if segment.SourceInUS < 0 || segment.SourceDurationUS <= 0 || endUS < segment.SourceInUS {
				continue
			}
			startFrame, startOK := nearestSourceFrame(segment.SourceInUS, certificate.Evidence.FPSNum, certificate.Evidence.FPSDen)
			endFrame, endOK := nearestSourceFrame(endUS, certificate.Evidence.FPSNum, certificate.Evidence.FPSDen)
			if startOK && endOK && endFrame > certificate.Evidence.FrameCount {
				return &sourceWindowViolation{AssetID: asset.AssetID, SegmentID: segment.SegmentID, StartFrame: startFrame, EndFrame: endFrame, AvailableFrames: certificate.Evidence.FrameCount}
			}
		}
	}
	return nil
}

func nearestSourceFrame(timeUS int64, fpsNum, fpsDen int) (int64, bool) {
	if timeUS < 0 || fpsNum <= 0 || fpsDen <= 0 {
		return 0, false
	}
	numerator := new(big.Int).Mul(big.NewInt(timeUS), big.NewInt(int64(fpsNum)))
	denominator := new(big.Int).Mul(big.NewInt(1_000_000), big.NewInt(int64(fpsDen)))
	quotient, remainder := new(big.Int).QuoRem(numerator, denominator, new(big.Int))
	if new(big.Int).Mul(remainder, big.NewInt(2)).Cmp(denominator) >= 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if !quotient.IsInt64() {
		return 0, false
	}
	return quotient.Int64(), true
}

// validateFinalizedPlanAdmission checks the exact plan that is about to be
// committed to the task graph. It is shared by synchronous FINALIZE and the
// durable async finalizer, after source selection/certification has completed.
type videoSourceCertificateReader interface {
	GetVideoSourceCertificate(context.Context, string) (*contract.VideoSourceCertificateV1, bool, error)
}

type runtimeFinalAudioRegistrar interface {
	RegisterRuntimeFinalAudioForJob(context.Context, string, string, contract.FinalAudioV2) (*voiceoverassets.Asset, error)
}

func runtimeFinalAudioSourceReference(audio contract.FinalAudioV2, bindings []map[string]interface{}) (string, bool) {
	assetID := strings.TrimSpace(audio.AssetID)
	sha := strings.ToLower(strings.TrimSpace(audio.SHA256))
	if assetID == "" || len(sha) != 64 || audio.SizeBytes <= 0 {
		return "", false
	}
	for _, binding := range bindings {
		if binding == nil || !strings.EqualFold(strings.TrimSpace(runtimeBindingString(binding, "role")), "final_audio") {
			continue
		}
		id := strings.TrimSpace(runtimeBindingString(binding, "asset_id"))
		if id == "" {
			id = strings.TrimSpace(runtimeBindingString(binding, "asset_key"))
		}
		if id != assetID || !strings.EqualFold(strings.TrimSpace(runtimeBindingString(binding, "sha256")), sha) || runtimeBindingInt64(binding, "size_bytes") != audio.SizeBytes {
			continue
		}
		for _, key := range []string{"source_uri", "url"} {
			if reference := strings.TrimSpace(runtimeBindingString(binding, key)); reference != "" {
				return reference, true
			}
		}
	}
	return "", false
}

// ErrFinalizeAdmissionTerminal marks a finalize admission rejection that can
// never resolve by waiting (bad identity, rejected asset, bounds violation).
// The runtime finalizer maps it to the typed FINALIZE_ADMISSION_REJECTED code.
var ErrFinalizeAdmissionTerminal = errors.New("finalize admission rejected")

type pendingAssetAdmissionError struct {
	Missing []taskgraph.RuntimeMissingAsset
	Reason  string
}

func (e *pendingAssetAdmissionError) Error() string {
	return "asset admission pending verification: " + e.Reason
}

func validateFinalizedPlanAdmission(ctx context.Context, checker voiceoverassets.AssetAdmissionChecker, certReader videoSourceCertificateReader, planJSON string, runtimeAssets ...[]map[string]interface{}) error {
	if strings.TrimSpace(planJSON) == "" {
		return nil
	}
	var plan contract.CompiledRenderPlanV2
	if err := json.Unmarshal([]byte(planJSON), &plan); err != nil {
		return fmt.Errorf("decode finalized compiled plan: %w", err)
	}
	if err := validatePlanSourceCertificates(ctx, certReader, &plan); err != nil {
		return err
	}
	requirements, err := compiledPlanAssetRequirements(&plan)
	if err != nil {
		return fmt.Errorf("finalized compiled plan has conflicting asset identity")
	}
	if len(requirements) == 0 {
		return nil
	}
	// Producer-owned final_audio may not yet be in the Master catalog when the
	// HTTP FINALIZE arrives. Its exact runtime binding allows the durable
	// finalizer to wait for worker byte/media evidence; it never substitutes for
	// that evidence or lets an unverified plan reach the task graph.
	var bindings []map[string]interface{}
	if len(runtimeAssets) > 0 {
		bindings = runtimeAssets[0]
	}
	finalAudioRuntimeBound := hasExactRuntimeFinalAudioBinding(plan.FinalAudio, bindings)
	// Certified video sources are intentionally stored as immutable evidence,
	// not as Master-owned blobs in `assets` (see PutVideoSourceCertificate).
	// validatePlanSourceCertificates above binds each plan SHA to the exact
	// persisted worker certificate, so requiring an unrelated assets row here
	// rejects valid Drive sources after FINALIZE. Keep registry admission for
	// audio, images, and any other non-video inputs.
	verifiedDurations := make(map[string]int64, len(plan.Assets))
	certifiedVideos := make(map[string]struct{}, len(plan.Assets))
	for _, asset := range plan.Assets {
		if !strings.EqualFold(strings.TrimSpace(asset.Kind), "video") || asset.SourceCertificate == nil {
			continue
		}
		certifiedVideos[asset.AssetID] = struct{}{}
		if asset.SourceCertificate.DurationUS > 0 {
			verifiedDurations[asset.AssetID] = asset.SourceCertificate.DurationUS
		}
	}
	registryRequirements := requirements[:0]
	for _, requirement := range requirements {
		if _, certified := certifiedVideos[requirement.AssetID]; certified && strings.EqualFold(strings.TrimSpace(requirement.Kind), "video") {
			continue
		}
		registryRequirements = append(registryRequirements, requirement)
	}
	requirements = registryRequirements
	if checker == nil {
		if len(requirements) > 0 {
			return fmt.Errorf("asset admission checker is not configured")
		}
	}
	if len(requirements) > 0 {
		report, err := checker.AdmissionPreflight(ctx, requirements)
		if err != nil {
			return fmt.Errorf("read finalized asset admission metadata: %w", err)
		}
		if report == nil {
			return fmt.Errorf("asset admission returned no report")
		}
		expected := make(map[string]struct{}, len(requirements))
		kindByID := make(map[string]string, len(requirements))
		for _, requirement := range requirements {
			expected[requirement.AssetID] = struct{}{}
			kindByID[requirement.AssetID] = requirement.Kind
		}
		seen := make(map[string]struct{}, len(report.Items))
		for _, item := range report.Items {
			if _, ok := expected[item.AssetID]; !ok {
				return fmt.Errorf("asset admission returned an unrelated result")
			}
			if _, duplicate := seen[item.AssetID]; duplicate {
				return fmt.Errorf("asset admission returned duplicate results")
			}
			seen[item.AssetID] = struct{}{}
			if item.State != "READY_LOCAL" && item.State != "READY_EXTERNAL" && item.State != "READY_WORKER" {
				if finalAudioRuntimeBound && strings.EqualFold(item.AssetID, strings.TrimSpace(plan.FinalAudio.AssetID)) && item.Issue == "asset_not_registered" {
					return &pendingAssetAdmissionError{
						Missing: []taskgraph.RuntimeMissingAsset{{AssetID: item.AssetID, Role: "final_audio", Status: "VERIFYING"}},
						Reason:  "worker_final_audio_evidence_missing",
					}
				}
				if item.State == "PENDING_VERIFICATION" {
					role := kindByID[item.AssetID]
					if len(item.Paths) > 0 && strings.Contains(item.Paths[0], "final_audio") {
						role = "final_audio"
					}
					return &pendingAssetAdmissionError{Missing: []taskgraph.RuntimeMissingAsset{{AssetID: item.AssetID, Role: role, Status: "VERIFYING"}}, Reason: item.Issue}
				}
				// A finalized plan may reference an asset whose immutable
				// registration is still in flight (runtime-produced asset with a
				// binding in this request). Wait for the evidence instead of
				// failing the job on the first read (LEAN-01).
				if item.Issue == "asset_not_registered" && hasRuntimeAssetBinding(bindings, item.AssetID) {
					role := kindByID[item.AssetID]
					return &pendingAssetAdmissionError{
						Missing: []taskgraph.RuntimeMissingAsset{{AssetID: item.AssetID, Role: role, Status: "VERIFYING"}},
						Reason:  "worker_runtime_asset_evidence_missing",
					}
				}
				return fmt.Errorf("%w: finalized asset %s is not admitted (%s)", ErrFinalizeAdmissionTerminal, item.AssetID, item.Issue)
			}
			if item.MediaDurationUS > 0 {
				verifiedDurations[item.AssetID] = item.MediaDurationUS
			}
		}
		if len(seen) != len(expected) {
			return fmt.Errorf("asset admission returned incomplete results")
		}
	}
	verifiedPlan := plan
	verifiedPlan.Assets = append([]contract.AssetRefV2(nil), plan.Assets...)
	for i := range verifiedPlan.Assets {
		if verifiedPlan.Assets[i].SourceCertificate != nil {
			applySourceCertificateMediaMetadata(&verifiedPlan.Assets[i])
		} else if durationUS := verifiedDurations[verifiedPlan.Assets[i].AssetID]; durationUS > 0 {
			verifiedPlan.Assets[i].DurationUS = durationUS
		}
	}
	if durationUS := verifiedDurations[verifiedPlan.FinalAudio.AssetID]; durationUS > 0 {
		verifiedPlan.FinalAudio.DurationUS = durationUS
	}
	if err := contract.ValidateCompiledRenderPlanV2(&verifiedPlan); err != nil {
		return fmt.Errorf("finalized plan exceeds verified media bounds: %w", err)
	}
	return nil
}

func hasExactRuntimeFinalAudioBinding(audio contract.FinalAudioV2, bindings []map[string]interface{}) bool {
	assetID := strings.TrimSpace(audio.AssetID)
	sha := strings.ToLower(strings.TrimSpace(audio.SHA256))
	if assetID == "" || len(sha) != 64 || audio.SizeBytes <= 0 {
		return false
	}
	for _, binding := range bindings {
		if binding == nil || !strings.EqualFold(strings.TrimSpace(runtimeBindingString(binding, "role")), "final_audio") {
			continue
		}
		id := strings.TrimSpace(runtimeBindingString(binding, "asset_id"))
		if id == "" {
			id = strings.TrimSpace(runtimeBindingString(binding, "asset_key"))
		}
		if id != assetID || !strings.EqualFold(strings.TrimSpace(runtimeBindingString(binding, "sha256")), sha) || runtimeBindingInt64(binding, "size_bytes") != audio.SizeBytes {
			continue
		}
		if strings.TrimSpace(runtimeBindingString(binding, "source_uri")) != "" || strings.TrimSpace(runtimeBindingString(binding, "url")) != "" {
			return true
		}
	}
	return false
}

// applySourceCertificateMediaMetadata fills the media projection required by
// CompiledRenderPlanV2 validation from the same immutable proof. Accepted
// producer plans can predate worker certification, so validating the copied
// plan with an attached certificate but empty media fields would incorrectly
// report source_evidence_mismatch.
func applySourceCertificateMediaMetadata(asset *contract.AssetRefV2) {
	if asset == nil || asset.SourceCertificate == nil {
		return
	}
	certificate := asset.SourceCertificate
	asset.DurationUS = certificate.DurationUS
	asset.Width = certificate.Evidence.Width
	asset.Height = certificate.Evidence.Height
	asset.ProfileID = certificate.ProfileID
	asset.FrameCount = certificate.Evidence.FrameCount
	asset.FirstFrameKeyframe = certificate.Evidence.FirstFrameKeyframe
	asset.ClosedGOP = true
	asset.ExtradataSHA256 = certificate.Evidence.ExtradataSHA256
}

func validatePlanSourceCertificates(ctx context.Context, reader videoSourceCertificateReader, plan *contract.CompiledRenderPlanV2) error {
	for i := range plan.Assets {
		asset := &plan.Assets[i]
		if asset.Kind != "video" {
			continue
		}
		if reader == nil {
			// Rendered assembly fragments without a source certificate are
			// admitted below through their worker-probed media identity.
			if asset.SourceCertificate == nil && isPreparedAssemblyVideo(*asset, plan.Output.ProfileID) {
				continue
			}
			return fmt.Errorf("VIDEO_CERTIFICATE_REGISTRY_UNAVAILABLE asset_id=%q", asset.AssetID)
		}
		stored, found, err := reader.GetVideoSourceCertificate(ctx, asset.SHA256)
		if err != nil {
			return fmt.Errorf("VIDEO_CERTIFICATE_LOOKUP_FAILED asset_id=%q: %w", asset.AssetID, err)
		}
		if !found {
			// Rendered assembly fragments can be worker-owned instead of
			// source-certified. AdmissionPreflight requires their fresh exact
			// identity and probed media metadata.
			if asset.SourceCertificate == nil && isPreparedAssemblyVideo(*asset, plan.Output.ProfileID) {
				continue
			}
			return fmt.Errorf("VIDEO_CERTIFICATE_REQUIRED asset_id=%q sha256=%q", asset.AssetID, asset.SHA256)
		}
		if !strings.EqualFold(strings.TrimSpace(asset.SHA256), stored.SHA256) || asset.SizeBytes != stored.SizeBytes {
			return fmt.Errorf("VIDEO_CERTIFICATE_MISMATCH asset_id=%q sha256=%q", asset.AssetID, asset.SHA256)
		}
		if asset.SourceCertificate == nil {
			// Accepted producer plans can predate worker certification. Bind the
			// plan copy to the exact current registry proof; never write this
			// enrichment back into the persisted accepted manifest.
			asset.SourceCertificate = stored
		} else if !reflect.DeepEqual(stored, asset.SourceCertificate) {
			return fmt.Errorf("VIDEO_CERTIFICATE_MISMATCH asset_id=%q sha256=%q", asset.AssetID, asset.SHA256)
		}
	}
	return nil
}

func isPreparedAssemblyVideo(asset contract.AssetRefV2, outputProfileID string) bool {
	return strings.HasPrefix(strings.TrimSpace(asset.AssetID), "final-fragment-") &&
		asset.ProfileID != "" && asset.ProfileID == outputProfileID && asset.FrameCount > 0 &&
		asset.Width > 0 && asset.Height > 0 && asset.FirstFrameKeyframe && asset.ClosedGOP &&
		strings.TrimSpace(asset.ExtradataSHA256) != ""
}

func compiledPlanAssetRequirements(plan *contract.CompiledRenderPlanV2) ([]voiceoverassets.AssetAdmissionRequirement, error) {
	if plan == nil {
		return nil, nil
	}
	byID := make(map[string]voiceoverassets.AssetAdmissionRequirement, len(plan.Assets)+1)
	order := make([]string, 0, len(plan.Assets)+1)
	add := func(assetID, sha string, size int64, kind, path string) error {
		assetID = strings.TrimSpace(assetID)
		if assetID == "" {
			return nil
		}
		req := voiceoverassets.AssetAdmissionRequirement{AssetID: assetID, SHA256: strings.TrimSpace(sha), SizeBytes: size, Kind: kind, Path: path, Paths: []string{path}}
		if previous, ok := byID[assetID]; ok {
			if !strings.EqualFold(previous.SHA256, req.SHA256) || previous.SizeBytes != req.SizeBytes {
				return fmt.Errorf("conflicting identity")
			}
			previous.Paths = append(previous.Paths, path)
			byID[assetID] = previous
			return nil
		}
		byID[assetID] = req
		order = append(order, assetID)
		return nil
	}
	for i, asset := range plan.Assets {
		// A deferred Drive source has no resolved asset identity yet. PREPARE
		// reserves it, then FINALIZE replaces it with worker-certified identity
		// and runs this same admission check before the render task is released.
		if strings.EqualFold(strings.TrimSpace(asset.Kind), "video") &&
			strings.EqualFold(strings.TrimSpace(asset.SourceKind), "drive") &&
			strings.TrimSpace(asset.DriveFileID) != "" && strings.TrimSpace(asset.SHA256) == "" && asset.SizeBytes == 0 {
			continue
		}
		if err := add(asset.AssetID, asset.SHA256, asset.SizeBytes, asset.Kind, fmt.Sprintf("compiled_render_plan.assets.%d", i)); err != nil {
			return nil, err
		}
	}
	if err := add(plan.FinalAudio.AssetID, plan.FinalAudio.SHA256, plan.FinalAudio.SizeBytes, "audio", "compiled_render_plan.final_audio"); err != nil {
		return nil, err
	}
	if audio, ok := byID[strings.TrimSpace(plan.FinalAudio.AssetID)]; ok {
		audio.RequiredAudioSampleRateHz = plan.FinalAudio.SampleRateHz
		audio.RequiredAudioChannels = plan.FinalAudio.Channels
		byID[strings.TrimSpace(plan.FinalAudio.AssetID)] = audio
	}
	requirements := make([]voiceoverassets.AssetAdmissionRequirement, 0, len(order))
	for _, assetID := range order {
		requirements = append(requirements, byID[assetID])
	}
	return requirements, nil
}

// hasRuntimeAssetBinding reports whether the request carries any runtime asset
// binding for the asset ID, regardless of role. It is used to distinguish an
// asset that the finalizer is actively producing from an unknown reference.
func hasRuntimeAssetBinding(bindings []map[string]interface{}, assetID string) bool {
	assetID = strings.TrimSpace(assetID)
	if assetID == "" {
		return false
	}
	for _, binding := range bindings {
		if binding == nil {
			continue
		}
		id := strings.TrimSpace(runtimeBindingString(binding, "asset_id"))
		if id == "" {
			id = strings.TrimSpace(runtimeBindingString(binding, "asset_key"))
		}
		if id == assetID {
			return true
		}
	}
	return false
}
