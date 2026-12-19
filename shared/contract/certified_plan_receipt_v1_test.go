package contract

import (
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"
	"time"
)

func certifiedReceiptPlan(t *testing.T) *CompiledRenderPlanV2 {
	t.Helper()
	plan := validPlanForValidation()
	profile := CanonicalVideoProfileV1Default
	revision, err := VideoWindowPreparationRevision(profile, CanonicalPreparationQualityPolicyDefault)
	if err != nil {
		t.Fatal(err)
	}
	asset := &plan.Assets[0]
	certificate := VideoSourceCertificateV1{
		Version: 1, SHA256: asset.SHA256, SizeBytes: asset.SizeBytes, ProfileID: profile.ProfileID,
		PreparationRevision: revision, SourceTimestampOriginVerified: true,
		AverageFPSNum: profile.FPSNum, AverageFPSDen: profile.FPSDen,
		DurationUS: 40_000_000, KeyframesUS: []int64{0, 2_000_000, 20_000_000},
		Evidence: VideoWindowOutputEvidenceV1{
			Codec: profile.Codec, Profile: strings.ToLower(profile.CodecProfile), Level: 40,
			Width: profile.Width, Height: profile.Height, PixelFormat: profile.PixelFormat,
			FPSNum: profile.FPSNum, FPSDen: profile.FPSDen, TimeBaseNum: 1, TimeBaseDen: 90000,
			FrameCount: 960, FirstFrameKeyframe: true, ExtradataSHA256: CanonicalVideoExtradataSHA256,
		},
	}
	asset.ProfileID, asset.Width, asset.Height = profile.ProfileID, profile.Width, profile.Height
	asset.FrameCount, asset.FirstFrameKeyframe, asset.ClosedGOP = certificate.Evidence.FrameCount, true, true
	asset.ExtradataSHA256, asset.SourceCertificate = certificate.Evidence.ExtradataSHA256, &certificate
	asset.DurationUS = certificate.DurationUS
	if err := ValidateCompiledRenderPlanV2(plan); err != nil {
		t.Fatalf("certified receipt plan invalid: %v", err)
	}
	return plan
}

func TestCertifiedPlanReceiptV1SignsAndBindsPlanAndCertificate(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	plan := certifiedReceiptPlan(t)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	receipt, err := NewCertifiedPlanReceiptV1(plan, "1.0.0", "master-2026-12", now.Add(time.Minute), privateKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := receipt.Verify(plan, publicKey, now); err != nil {
		t.Fatalf("valid receipt rejected: %v", err)
	}

	tampered := *plan
	tampered.DurationUS++
	if err := receipt.Verify(&tampered, publicKey, now); err == nil {
		t.Fatal("receipt accepted a modified plan")
	}
	if err := receipt.Verify(plan, publicKey, now.Add(time.Minute)); err == nil {
		t.Fatal("receipt accepted at its expiry time")
	}
	receipt.Assets[0].AssetSHA256 = strings.Repeat("f", 64)
	if err := receipt.Verify(plan, publicKey, now); err == nil {
		t.Fatal("receipt accepted a modified certified asset identity")
	}
}

func TestCertifiedPlanReceiptV1RequiresEveryVideoCertificate(t *testing.T) {
	_, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	plan := validPlanForValidation()
	if _, err := NewCertifiedPlanReceiptV1(plan, "1.0.0", "master-key", time.Now().Add(time.Minute), privateKey); err == nil {
		t.Fatal("receipt issued for an uncertified video source")
	}
}

func TestCertifiedPlanReceiptV1AllowsWorkerProbedFinalFragment(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	plan := certifiedReceiptPlan(t)
	plan.Output.ProfileID = CanonicalVideoProfileIDV1
	asset := &plan.Assets[0]
	asset.AssetID = "final-fragment-worker-probed"
	asset.Kind = "video"
	asset.SourceCertificate = nil
	asset.ExtradataSHA256 = ""
	asset.TimelineRevision, asset.TimelineSHA256, asset.TimelineStartFrame = plan.TimelineRevision, plan.TimelineSHA256, 0
	segment := &plan.VideoTracks[0].Segments[0]
	segment.AssetID, segment.TimelineStartFrame = asset.AssetID, 0
	segment.SourceInUS, segment.SourceDurationUS, segment.FrameCount = 0, asset.DurationUS, asset.FrameCount
	if !workerProbedFinalFragment(plan, *asset) {
		t.Fatalf("test fixture is not recognized as a worker-probed fragment: %+v", *asset)
	}
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	receipt, err := NewCertifiedPlanReceiptV1(plan, "1.0.0", "master-key", now.Add(time.Minute), privateKey)
	if err != nil {
		t.Fatalf("receipt for worker-probed final fragment: %v", err)
	}
	if len(receipt.Assets) != 0 {
		t.Fatalf("worker-probed final fragment unexpectedly claimed a source certificate: %+v", receipt.Assets)
	}
	if err := receipt.Verify(plan, publicKey, now); err != nil {
		t.Fatalf("receipt for exact worker-probed plan rejected: %v", err)
	}
	plan.Assets[0].AssetID = "unverified-video"
	plan.VideoTracks[0].Segments[0].AssetID = "unverified-video"
	if _, err := NewCertifiedPlanReceiptV1(plan, "1.0.0", "master-key", now.Add(time.Minute), privateKey); err == nil {
		t.Fatal("receipt issued for an unclassified video without a source certificate")
	}
}
