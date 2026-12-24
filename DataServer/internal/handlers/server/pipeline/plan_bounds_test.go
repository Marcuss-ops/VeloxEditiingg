package pipeline

import (
	"context"
	"testing"

	"velox-shared/contract"
)

func TestValidateSubmitPlanBoundsRejectsSourceWindowPastCertificate(t *testing.T) {
	plan := &contract.CompiledRenderPlanV2{
		Assets: []contract.AssetRefV2{{
			AssetID: "video-1", Kind: "video", DurationUS: 8_000_000,
			SourceCertificate: &contract.VideoSourceCertificateV1{
				DurationUS: 8_000_000,
				Evidence: contract.VideoWindowOutputEvidenceV1{
					FPSNum: 30, FPSDen: 1, FrameCount: 240,
				},
			},
		}},
		VideoTracks: []contract.VideoTrackV2{{
			TrackID: "track-1",
			Segments: []contract.VideoSegmentV2{{
				SegmentID: "seg-1", AssetID: "video-1",
				SourceInUS: 0, SourceDurationUS: 36_000_000,
			}},
		}},
	}
	err := validateSubmitPlanBounds(context.Background(), nil, plan)
	if err == nil {
		t.Fatal("expected plan bounds rejection")
	}
	if err.Code != "PLAN_SOURCE_RANGE_OUT_OF_BOUNDS" {
		t.Fatalf("code=%q, want PLAN_SOURCE_RANGE_OUT_OF_BOUNDS (%v)", err.Code, err)
	}
	if err.AssetID != "video-1" || err.SegmentID != "seg-1" {
		t.Fatalf("unexpected identity: asset=%q segment=%q", err.AssetID, err.SegmentID)
	}
}

func TestValidateSubmitPlanBoundsAcceptsInBoundsWindow(t *testing.T) {
	plan := &contract.CompiledRenderPlanV2{
		Assets: []contract.AssetRefV2{{
			AssetID: "video-1", Kind: "video", DurationUS: 8_000_000,
			SourceCertificate: &contract.VideoSourceCertificateV1{
				DurationUS: 8_000_000,
				Evidence: contract.VideoWindowOutputEvidenceV1{
					FPSNum: 30, FPSDen: 1, FrameCount: 240,
				},
			},
		}},
		VideoTracks: []contract.VideoTrackV2{{
			TrackID: "track-1",
			Segments: []contract.VideoSegmentV2{{
				SegmentID: "seg-1", AssetID: "video-1",
				SourceInUS: 0, SourceDurationUS: 4_000_000,
			}},
		}},
	}
	err := validateSubmitPlanBounds(context.Background(), nil, plan)
	if err != nil && err.Code == "PLAN_SOURCE_RANGE_OUT_OF_BOUNDS" {
		t.Fatalf("in-bounds window flagged as out of bounds: %v", err)
	}
}
