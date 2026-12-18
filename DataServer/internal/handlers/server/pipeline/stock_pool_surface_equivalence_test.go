package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/config"
	"velox-shared/contract"

	"github.com/gin-gonic/gin"
)

type readyAssetAdmission struct{}

func (readyAssetAdmission) AdmissionPreflight(_ context.Context, requirements []voiceoverassets.AssetAdmissionRequirement) (*voiceoverassets.AssetAdmissionReport, error) {
	items := make([]voiceoverassets.AssetAdmissionItem, 0, len(requirements))
	for _, req := range requirements {
		items = append(items, voiceoverassets.AssetAdmissionItem{AssetID: req.AssetID, State: "READY_LOCAL"})
	}
	return &voiceoverassets.AssetAdmissionReport{Items: items}, nil
}

func TestConfiguredVideoPreflightRequiresWorkerRegistry(t *testing.T) {
	planJSON, planSHA := validProducerOwnedFMP4Plan(t)
	plan, err := contract.DecodeCompiledRenderPlanV2Payload(map[string]interface{}{
		contract.PayloadKeyCompiledRenderPlanJSON: planJSON,
		contract.PayloadKeyCompiledRenderPlanSHA:  planSHA,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := (&Handlers{cfg: &config.Config{}}).WithAssetAdmissionChecker(readyAssetAdmission{})
	status, body, stop := h.assetAdmissionEnvelope(context.Background(), SubmitJobRequest{}, plan, intakeIdentity{DryRun: true})
	if !stop || status != http.StatusServiceUnavailable || body["error_code"] != "VIDEO_SOURCE_CERTIFICATION_UNAVAILABLE" {
		t.Fatalf("assetAdmissionEnvelope = (%d, %v, %v), want 503 VIDEO_SOURCE_CERTIFICATION_UNAVAILABLE", status, body, stop)
	}
}

type durationAssetAdmission struct{ durationUS map[string]int64 }

func (a durationAssetAdmission) AdmissionPreflight(_ context.Context, requirements []voiceoverassets.AssetAdmissionRequirement) (*voiceoverassets.AssetAdmissionReport, error) {
	items := make([]voiceoverassets.AssetAdmissionItem, 0, len(requirements))
	for _, req := range requirements {
		items = append(items, voiceoverassets.AssetAdmissionItem{AssetID: req.AssetID, State: "READY_LOCAL", MediaDurationUS: a.durationUS[req.AssetID]})
	}
	return &voiceoverassets.AssetAdmissionReport{Items: items}, nil
}

func TestAssetAdmissionUsesVerifiedDurationForPlanRanges(t *testing.T) {
	planJSON, planSHA := validProducerOwnedFMP4Plan(t)
	plan, err := contract.DecodeCompiledRenderPlanV2Payload(map[string]interface{}{
		contract.PayloadKeyCompiledRenderPlanJSON: planJSON,
		contract.PayloadKeyCompiledRenderPlanSHA:  planSHA,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range plan.Assets {
		switch plan.Assets[i].AssetID {
		case "video-source":
			plan.Assets[i].DurationUS = 38_000_000
		case "audio-final":
			plan.Assets[i].DurationUS = 1_000_000
		}
	}
	plan.FinalAudio.DurationUS = 1_000_000
	plan.VideoTracks[0].Segments[0].SourceDurationUS = 12_000_000
	if err := contract.ValidateCompiledRenderPlanV2(plan); err != nil {
		t.Fatalf("declared plan fixture is invalid: %v", err)
	}
	h := (&Handlers{}).WithAssetAdmissionChecker(durationAssetAdmission{durationUS: map[string]int64{
		"video-source": 12_000_000,
		"audio-final":  1_000_000,
	}})
	status, _, stop := h.assetAdmissionEnvelope(context.Background(), SubmitJobRequest{}, plan, intakeIdentity{})
	if stop {
		t.Fatalf("exact verified duration boundary rejected with status %d", status)
	}

	plan.VideoTracks[0].Segments[0].SourceDurationUS++
	status, body, stop := h.assetAdmissionEnvelope(context.Background(), SubmitJobRequest{}, plan, intakeIdentity{})
	if !stop || status != http.StatusUnprocessableEntity || body["error"] != "invalid_plan_range" {
		t.Fatalf("range extending beyond verified duration accepted: status=%d body=%s stop=%t", status, fmt.Sprint(body), stop)
	}
}

func TestCertifiedSourceWindowReportsPastEndAsFrameRange(t *testing.T) {
	plan := &contract.CompiledRenderPlanV2{
		Assets: []contract.AssetRefV2{{AssetID: "source", Kind: "video", SourceCertificate: &contract.VideoSourceCertificateV1{
			Evidence: contract.VideoWindowOutputEvidenceV1{FrameCount: 15000, FPSNum: 25, FPSDen: 1},
		}}},
		VideoTracks: []contract.VideoTrackV2{{Segments: []contract.VideoSegmentV2{{
			SegmentID: "bad-cut", AssetID: "source", SourceInUS: 600_000_000, SourceDurationUS: 24_000_000,
		}}}},
	}
	got := certifiedSourceWindowPastEnd(plan)
	if got == nil || got.AssetID != "source" || got.SegmentID != "bad-cut" || got.StartFrame != 15000 || got.EndFrame != 15600 || got.AvailableFrames != 15000 {
		t.Fatalf("certified frame window diagnostic = %+v", got)
	}
}

func TestDryRunRejectsDeferredVideoUntilCertificationReadback(t *testing.T) {
	plan := &contract.CompiledRenderPlanV2{Assets: []contract.AssetRefV2{{AssetID: "deferred-source", Kind: "video"}}}
	h := &Handlers{}
	status, body, stop := h.assetAdmissionEnvelope(context.Background(), SubmitJobRequest{RuntimeAssetsPending: true}, plan, intakeIdentity{DryRun: true})
	if !stop || status != http.StatusUnprocessableEntity || body["error_code"] != "VIDEO_CERTIFICATION_DEFERRED" {
		t.Fatalf("dry-run deferred-video result = status:%d body:%v stop:%t", status, body, stop)
	}
	if status, _, stop := h.assetAdmissionEnvelope(context.Background(), SubmitJobRequest{RuntimeAssetsPending: true}, plan, intakeIdentity{}); stop || status != 0 {
		t.Fatal("normal PREPARE must preserve deferred-asset reservation semantics")
	}
}

func TestSubmitJobBatchAndSinglePreserveSameCompiledPlan(t *testing.T) {
	h, db := newSubmitJobE2EStack(t)
	// This test covers transport equivalence with a deliberately isolated
	// handler. Production-configured video intake must also provide the live
	// certification registry, covered by TestConfiguredVideoPreflightRequiresWorkerRegistry.
	h.cfg = nil
	h.WithAssetAdmissionChecker(readyAssetAdmission{})
	gin.SetMode(gin.TestMode)
	r := gin.New()
	h.RegisterRoutes(r, adminAuthFake, m2mJobsAuthFake)
	planJSON, planSHA := validProducerOwnedFMP4Plan(t)
	makeBody := func(key string) SubmitJobRequest {
		return SubmitJobRequest{IdempotencyKey: key, VideoName: "Compiled plan equivalence", ScriptText: "V2 plan",
			CompiledRenderPlanJSON: planJSON, CompiledRenderPlanSHA256: planSHA,
			DeliveryPlan: []SubmitDeliveryPlanEntry{{DestinationID: "drive"}}}
	}

	single := postSubmitJob(t, r, makeBody("compiled-plan-single"))
	if single.Code != http.StatusAccepted {
		t.Fatalf("single POST: want 202, got %d body=%s", single.Code, single.Body.String())
	}
	singleJobID := jobIDFromResponse(t, single.Body.Bytes())

	raw, err := json.Marshal(SubmitJobBatchRequest{BatchID: "compiled-plan-batch", Items: []SubmitJobRequest{makeBody("compiled-plan-batch-item")}})
	if err != nil {
		t.Fatalf("marshal batch: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/jobs/batch", bytes.NewReader(raw))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer m2mJobsAuthFake-token")
	recorder := httptest.NewRecorder()
	r.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("batch POST: want 200, got %d body=%s", recorder.Code, recorder.Body.String())
	}
	var batchResponse SubmitJobBatchResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &batchResponse); err != nil {
		t.Fatalf("decode batch: %v", err)
	}
	if len(batchResponse.Items) != 1 || batchResponse.Items[0].Status != "accepted" {
		t.Fatalf("batch item not accepted: %+v", batchResponse.Items)
	}

	for _, jobID := range []string{singleJobID, batchResponse.Items[0].JobID} {
		var specJSON string
		if err := db.DB().QueryRow(`SELECT s.payload_json FROM tasks t JOIN task_specs s ON s.task_id=t.task_id WHERE t.job_id=?`, jobID).Scan(&specJSON); err != nil {
			t.Fatalf("read TaskSpec for %s: %v", jobID, err)
		}
		var payload map[string]interface{}
		if err := json.Unmarshal([]byte(specJSON), &payload); err != nil {
			t.Fatalf("decode TaskSpec: %v", err)
		}
		if payload[contract.PayloadKeyCompiledRenderPlanJSON] != planJSON || payload[contract.PayloadKeyCompiledRenderPlanSHA] != planSHA {
			t.Fatalf("job %s did not preserve the same producer-compiled plan", jobID)
		}
	}
}

func jobIDFromResponse(t *testing.T, body []byte) string {
	t.Helper()
	var payload struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.JobID == "" {
		t.Fatal("accepted response has no job_id")
	}
	return payload.JobID
}
