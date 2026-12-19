package executors

import (
	"context"
	"fmt"
	"strings"

	"velox-shared/contract"
	"velox-worker-agent/internal/runtimeassets"
)

// certifyWorkerOwnedFragments fills the decoder-configuration identity that
// older signed manifests omitted for worker-produced final fragments. The
// exact bound bytes are hashed before this call; a complete LibAV probe must
// then match the canonical profile, exact frame count, duration and keyframe
// evidence before strict packet-copy validation is allowed to continue.
func (e *videoAssembleCopyExecutor) certifyWorkerOwnedFragments(ctx context.Context, plan *contract.CompiledRenderPlanV2, bindings runtimeassets.Bindings) error {
	if e == nil || plan == nil {
		return fmt.Errorf("%w: worker fragment certification is unavailable", ErrCopyOnlyCertification)
	}
	profile, err := validateCopyOnlyProfile(plan)
	if err != nil {
		return err
	}
	if e.sourceInspector == nil {
		return fmt.Errorf("%w: LibAV source inspector is not configured", ErrCopyOnlyCertification)
	}
	revision, err := contract.VideoWindowPreparationRevision(profile, contract.CanonicalPreparationQualityPolicyDefault)
	if err != nil {
		return fmt.Errorf("%w: resolve canonical probe revision: %v", ErrCopyOnlyCertification, err)
	}
	for i := range plan.Assets {
		asset := &plan.Assets[i]
		if !strings.HasPrefix(asset.AssetID, "final-fragment-") || strings.TrimSpace(asset.ExtradataSHA256) != "" {
			continue
		}
		if asset.Kind != "video" || asset.ProfileID != profile.StreamProfile() || asset.FrameCount <= 0 || asset.DurationUS <= 0 ||
			asset.Width != profile.Width || asset.Height != profile.Height || !asset.FirstFrameKeyframe || !asset.ClosedGOP {
			return fmt.Errorf("%w: incomplete signed metadata for worker fragment %q", ErrCopyOnlyCertification, asset.AssetID)
		}
		binding, ok := bindings[asset.AssetID]
		if !ok || strings.TrimSpace(binding.Path) == "" {
			return fmt.Errorf("%w: worker fragment %q has no verified local binding", ErrCopyOnlyCertification, asset.AssetID)
		}
		probe, err := e.sourceInspector.probeSource(ctx, binding.Path, asset.SHA256)
		if err != nil {
			return fmt.Errorf("%w: probe worker fragment %q: %v", ErrCopyOnlyCertification, asset.AssetID, err)
		}
		certificate, err := sourceCertificateFromProbe(probe, *asset, profile.ProfileID, revision, profile)
		if err != nil {
			return fmt.Errorf("%w: worker fragment %q is not canonical: %v", ErrCopyOnlyCertification, asset.AssetID, err)
		}
		if certificate.DurationUS != asset.DurationUS || certificate.Evidence.FrameCount != asset.FrameCount ||
			certificate.Evidence.Width != asset.Width || certificate.Evidence.Height != asset.Height ||
			certificate.Evidence.ExtradataSHA256 != contract.CanonicalVideoExtradataSHA256 {
			return fmt.Errorf("%w: probed worker fragment %q does not match signed duration, dimensions, frames or decoder configuration", ErrCopyOnlyCertification, asset.AssetID)
		}
		asset.ExtradataSHA256 = certificate.Evidence.ExtradataSHA256
	}
	return nil
}
