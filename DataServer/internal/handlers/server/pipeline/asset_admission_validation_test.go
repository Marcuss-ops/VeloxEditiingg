package pipeline

import (
	"context"
	"strings"
	"testing"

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
