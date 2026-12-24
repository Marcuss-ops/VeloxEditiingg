package pipeline

import (
	"context"
	"fmt"
	"strings"

	voiceoverassets "velox-server/internal/assets"
	"velox-shared/contract"
)

// planBoundsError is the typed intake rejection for compiled plan bounds
// violations discovered before a job exists (LEAN-02).
type planBoundsError struct {
	Code      string
	Message   string
	AssetID   string
	SegmentID string
	Details   []map[string]interface{}
}

func (e *planBoundsError) Error() string { return e.Message }

// validateSubmitPlanBounds enforces source-window bounds at submit time.
// It binds verified media durations when an admission checker is available,
// then runs the same contract validation the worker would run, so an invalid
// plan never enters the queue, the prefetch planner or a worker lease.
func validateSubmitPlanBounds(ctx context.Context, checker voiceoverassets.AssetAdmissionChecker, plan *contract.CompiledRenderPlanV2) *planBoundsError {
	if plan == nil {
		return nil
	}
	verified := *plan
	verified.Assets = append([]contract.AssetRefV2(nil), plan.Assets...)
	if checker != nil {
		requirements, err := compiledPlanAssetRequirements(plan)
		if err == nil && len(requirements) > 0 {
			report, reportErr := checker.AdmissionPreflight(ctx, requirements)
			if reportErr == nil && report != nil {
				durations := make(map[string]int64, len(report.Items))
				for _, item := range report.Items {
					if item.MediaDurationUS > 0 {
						durations[item.AssetID] = item.MediaDurationUS
					}
				}
				for i := range verified.Assets {
					if verified.Assets[i].SourceCertificate == nil {
						if durationUS := durations[verified.Assets[i].AssetID]; durationUS > 0 {
							verified.Assets[i].DurationUS = durationUS
						}
					}
				}
				if durationUS := durations[verified.FinalAudio.AssetID]; durationUS > 0 {
					verified.FinalAudio.DurationUS = durationUS
				}
			}
		}
	}
	if violation := certifiedSourceWindowPastEnd(&verified); violation != nil {
		return &planBoundsError{
			Code:    "PLAN_SOURCE_RANGE_OUT_OF_BOUNDS",
			Message: "compiled plan source window exceeds verified media duration",
			AssetID: violation.AssetID, SegmentID: violation.SegmentID,
			Details: []map[string]interface{}{{
				"path": "compiled_render_plan.video_tracks", "issue": "source_range_out_of_bounds",
				"asset_id": violation.AssetID, "segment_id": violation.SegmentID,
				"requested_start_frame": violation.StartFrame,
				"requested_end_frame":   violation.EndFrame,
				"available_frames":      violation.AvailableFrames,
				"excess_frames":         violation.EndFrame - violation.AvailableFrames,
			}},
		}
	}
	if err := contract.ValidateCompiledRenderPlanV2(&verified); err != nil {
		return &planBoundsError{
			Code:    "PLAN_BOUNDS_REJECTED",
			Message: fmt.Sprintf("compiled plan exceeds verified media bounds: %v", err),
			Details: []map[string]interface{}{{"path": "compiled_render_plan", "issue": "plan_bounds_invalid", "detail": strings.TrimSpace(err.Error())}},
		}
	}
	return nil
}
