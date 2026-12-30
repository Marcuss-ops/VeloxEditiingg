package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	voiceoverassets "velox-server/internal/assets"
	"velox-shared/contract"
)

type sourceCertificateReaderStub struct {
	certificate *contract.VideoSourceCertificateV1
	found       bool
}

func (s sourceCertificateReaderStub) GetVideoSourceCertificate(context.Context, string) (*contract.VideoSourceCertificateV1, bool, error) {
	return s.certificate, s.found, nil
}

func TestValidatePlanSourceCertificatesBindsAcceptedPlanToRegistry(t *testing.T) {
	sha := strings.Repeat("a", 64)
	certificate := &contract.VideoSourceCertificateV1{SHA256: sha, SizeBytes: 123, DurationUS: 4_000_000, ProfileID: "canonical", Evidence: contract.VideoWindowOutputEvidenceV1{Width: 1280, Height: 720, FrameCount: 96, FirstFrameKeyframe: true, ExtradataSHA256: "proof"}}
	plan := &contract.CompiledRenderPlanV2{Assets: []contract.AssetRefV2{{AssetID: "source", Kind: "video", SHA256: sha, SizeBytes: 123}}}
	if err := validatePlanSourceCertificates(context.Background(), sourceCertificateReaderStub{certificate: certificate, found: true}, plan); err != nil {
		t.Fatalf("bind registry certificate to accepted plan: %v", err)
	}
	if plan.Assets[0].SourceCertificate != certificate {
		t.Fatal("accepted plan copy did not receive the registry certificate")
	}
	applySourceCertificateMediaMetadata(&plan.Assets[0])
	if got := plan.Assets[0]; got.DurationUS != certificate.DurationUS || got.Width != certificate.Evidence.Width ||
		got.Height != certificate.Evidence.Height || got.ProfileID != certificate.ProfileID || got.FrameCount != certificate.Evidence.FrameCount ||
		!got.FirstFrameKeyframe || !got.ClosedGOP || got.ExtradataSHA256 != certificate.Evidence.ExtradataSHA256 {
		t.Fatalf("verified plan media projection was not derived from its certificate: %+v", got)
	}

	wrongSize := &contract.CompiledRenderPlanV2{Assets: []contract.AssetRefV2{{AssetID: "source", Kind: "video", SHA256: sha, SizeBytes: 124}}}
	if err := validatePlanSourceCertificates(context.Background(), sourceCertificateReaderStub{certificate: certificate, found: true}, wrongSize); err == nil {
		t.Fatal("registry certificate with a different size must be rejected")
	}
}

func TestPreparedAssemblyVideoDoesNotRequireSourceCertificate(t *testing.T) {
	plan := &contract.CompiledRenderPlanV2{
		Output: contract.OutputContractV2{ProfileID: "VELOX_ASSEMBLY_READY_V1"},
		Assets: []contract.AssetRefV2{{AssetID: "final-fragment-test", Kind: "video", ProfileID: "VELOX_ASSEMBLY_READY_V1", FrameCount: 48, Width: 1920, Height: 1080, FirstFrameKeyframe: true, ClosedGOP: true, ExtradataSHA256: contract.CanonicalVideoExtradataSHA256}},
	}
	if err := validatePlanSourceCertificates(context.Background(), nil, plan); err != nil {
		t.Fatalf("prepared worker video should use media admission instead of source certification: %v", err)
	}
	sha := strings.Repeat("b", 64)
	plan.Assets[0].SHA256, plan.Assets[0].SizeBytes = sha, 456
	certificate := &contract.VideoSourceCertificateV1{SHA256: sha, SizeBytes: 456}
	if err := validatePlanSourceCertificates(context.Background(), sourceCertificateReaderStub{certificate: certificate, found: true}, plan); err != nil {
		t.Fatalf("prepared video with a registered source certificate should use that proof: %v", err)
	}
	if plan.Assets[0].SourceCertificate != certificate {
		t.Fatal("registered source certificate was not attached to the plan copy")
	}
}

func TestFinalAudioRuntimeBindingRequiresExactContentIdentityAndLocator(t *testing.T) {
	sha := strings.Repeat("d", 64)
	audio := contract.FinalAudioV2{AssetID: sha, SHA256: sha, SizeBytes: 45310103}
	binding := map[string]interface{}{
		"asset_id": sha, "sha256": sha, "size_bytes": int64(45310103),
		"role": "final_audio", "source_uri": "https://objects.example/audio.m4a?sig=opaque",
	}
	if !hasExactRuntimeFinalAudioBinding(audio, []map[string]interface{}{binding}) {
		t.Fatal("exact external final_audio runtime binding should satisfy the plan identity")
	}

	cases := []struct {
		name   string
		mutate func(map[string]interface{})
	}{
		{name: "different hash", mutate: func(value map[string]interface{}) { value["sha256"] = strings.Repeat("e", 64) }},
		{name: "different size", mutate: func(value map[string]interface{}) { value["size_bytes"] = int64(45310104) }},
		{name: "wrong role", mutate: func(value map[string]interface{}) { value["role"] = "stock" }},
		{name: "no remote locator", mutate: func(value map[string]interface{}) { delete(value, "source_uri") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := make(map[string]interface{}, len(binding))
			for key, value := range binding {
				candidate[key] = value
			}
			tc.mutate(candidate)
			if hasExactRuntimeFinalAudioBinding(audio, []map[string]interface{}{candidate}) {
				t.Fatal("non-matching runtime asset binding must not bypass catalog admission")
			}
		})
	}
}

func TestRuntimeFinalAudioSourceReferenceRequiresExactJobOutputIdentity(t *testing.T) {
	sha := strings.Repeat("d", 64)
	audio := contract.FinalAudioV2{AssetID: sha, SHA256: sha, SizeBytes: 45310103}
	binding := map[string]interface{}{
		"asset_id": sha, "sha256": sha, "size_bytes": int64(audio.SizeBytes),
		"role": "final_audio", "source_uri": "https://objects.example/audio.m4a?sig=opaque",
	}
	if got, ok := runtimeFinalAudioSourceReference(audio, []map[string]interface{}{binding}); !ok || got != binding["source_uri"] {
		t.Fatalf("runtimeFinalAudioSourceReference() = %q, %t; want exact bound source", got, ok)
	}
	for name, mutate := range map[string]func(map[string]interface{}){
		"different hash": func(value map[string]interface{}) { value["sha256"] = strings.Repeat("e", 64) },
		"different size": func(value map[string]interface{}) { value["size_bytes"] = int64(audio.SizeBytes + 1) },
		"wrong role":     func(value map[string]interface{}) { value["role"] = "video" },
		"no locator":     func(value map[string]interface{}) { delete(value, "source_uri") },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := make(map[string]interface{}, len(binding))
			for key, value := range binding {
				candidate[key] = value
			}
			mutate(candidate)
			if got, ok := runtimeFinalAudioSourceReference(audio, []map[string]interface{}{candidate}); ok || got != "" {
				t.Fatalf("unmatched runtime output produced source %q (%t)", got, ok)
			}
		})
	}
}

type unregisteredAudioAdmission struct{}

func (unregisteredAudioAdmission) AdmissionPreflight(_ context.Context, requirements []voiceoverassets.AssetAdmissionRequirement) (*voiceoverassets.AssetAdmissionReport, error) {
	items := make([]voiceoverassets.AssetAdmissionItem, 0, len(requirements))
	for _, requirement := range requirements {
		items = append(items, voiceoverassets.AssetAdmissionItem{AssetID: requirement.AssetID, State: "REJECTED", Issue: "asset_not_registered"})
	}
	return &voiceoverassets.AssetAdmissionReport{Items: items}, nil
}

func TestFinalAudioRuntimeBindingWaitsForWorkerEvidence(t *testing.T) {
	sha := strings.Repeat("d", 64)
	plan := contract.CompiledRenderPlanV2{
		FinalAudio: contract.FinalAudioV2{AssetID: sha, SHA256: sha, SizeBytes: 45310103},
		Assets:     []contract.AssetRefV2{{AssetID: sha, Kind: "final_audio", SHA256: sha, SizeBytes: 45310103}},
	}
	rawPlan, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	binding := map[string]interface{}{
		"asset_id": sha, "sha256": sha, "size_bytes": int64(45310103),
		"role": "final_audio", "source_uri": "https://objects.example/audio.m4a?sig=opaque",
	}
	err = validateFinalizedPlanAdmission(context.Background(), unregisteredAudioAdmission{}, nil, string(rawPlan), []map[string]interface{}{binding})
	var pending *pendingAssetAdmissionError
	if !errors.As(err, &pending) || pending.Reason != "worker_final_audio_evidence_missing" || len(pending.Missing) != 1 || pending.Missing[0].AssetID != sha {
		t.Fatalf("exact but unverified runtime audio should wait for worker evidence, got %v", err)
	}
	if err := validateFinalizedPlanAdmission(context.Background(), unregisteredAudioAdmission{}, nil, string(rawPlan)); err == nil {
		t.Fatal("unbound final audio must not be accepted or deferred")
	}
}
