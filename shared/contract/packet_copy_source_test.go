package contract

import "testing"

func TestPacketCopySourceWindowCertified(t *testing.T) {
	profile := CanonicalVideoProfileV1Default
	plan := &CompiledRenderPlanV2{Output: OutputContractV2{ProfileID: profile.ProfileID}}
	asset := AssetRefV2{
		AssetID: "source", SHA256: "source-sha", SizeBytes: 1000, Kind: "video",
		DurationUS: 10_000_000, Width: profile.Width, Height: profile.Height,
		ProfileID: profile.StreamProfile(), FrameCount: 240, FirstFrameKeyframe: true,
		ClosedGOP: true, ExtradataSHA256: CanonicalVideoExtradataSHA256,
	}
	segment := VideoSegmentV2{AssetID: "source", SHA256: asset.SHA256, SourceInUS: 2_000_000, SourceDurationUS: 3_000_000, FrameCount: 72}
	if !PacketCopySourceWindowCertified(plan, segment, asset) {
		t.Fatal("complete canonical source evidence should admit direct packet-copy assembly")
	}

	cases := []struct {
		name   string
		mutate func(*AssetRefV2, *VideoSegmentV2)
	}{
		{"bad extradata", func(a *AssetRefV2, _ *VideoSegmentV2) { a.ExtradataSHA256 = "other" }},
		{"missing closed GOP", func(a *AssetRefV2, _ *VideoSegmentV2) { a.ClosedGOP = false }},
		{"window past source end", func(a *AssetRefV2, s *VideoSegmentV2) { s.SourceInUS = 8_000_001 }},
		{"wrong asset identity", func(_ *AssetRefV2, s *VideoSegmentV2) { s.SHA256 = "other" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidateAsset, candidateSegment := asset, segment
			tc.mutate(&candidateAsset, &candidateSegment)
			if PacketCopySourceWindowCertified(plan, candidateSegment, candidateAsset) {
				t.Fatal("incomplete or inconsistent source evidence was accepted")
			}
		})
	}
}

func TestPacketCopySourceWindowCertifiedAllowsCertifiedFrameRounding(t *testing.T) {
	profile := CanonicalVideoProfileV1Default
	certificate := sourceCertificateFixture(t)
	certificate.Evidence.FrameCount = 379
	certificate.DurationUS = 15_791_666
	certificate.Evidence.FPSNum = 24
	certificate.Evidence.FPSDen = 1
	certificate.AverageFPSNum = 24
	certificate.AverageFPSDen = 1
	certificate.KeyframesUS = []int64{0}
	certificate.Evidence.Width = profile.Width
	certificate.Evidence.Height = profile.Height
	certificate.Evidence.ExtradataSHA256 = CanonicalVideoExtradataSHA256
	if err := certificate.Validate(); err != nil {
		t.Fatalf("test certificate invalid: %v", err)
	}
	asset := AssetRefV2{
		AssetID: "source", SHA256: certificate.SHA256, SizeBytes: certificate.SizeBytes, Kind: "video",
		DurationUS: certificate.DurationUS, Width: profile.Width, Height: profile.Height,
		ProfileID: profile.StreamProfile(), FrameCount: 379, FirstFrameKeyframe: true,
		ClosedGOP: true, ExtradataSHA256: CanonicalVideoExtradataSHA256, SourceCertificate: &certificate,
	}
	plan := &CompiledRenderPlanV2{Output: OutputContractV2{ProfileID: profile.ProfileID}}
	segment := VideoSegmentV2{
		AssetID: "source", SHA256: asset.SHA256, SourceInUS: 0,
		SourceDurationUS: 15_791_667, FrameCount: 379,
	}
	if !PacketCopySourceWindowCertified(plan, segment, asset) {
		t.Fatal("certified frame duration rounded up by one microsecond should be accepted")
	}
	segment.SourceDurationUS++
	if PacketCopySourceWindowCertified(plan, segment, asset) {
		t.Fatal("duration beyond the certified frame boundary should be rejected")
	}
}

func TestPacketCopySourceWindowCertifiedRequiresExactHalfOpenFrameButAllowsGOPEndTrim(t *testing.T) {
	profile := CanonicalVideoProfileV1Default
	certificate := sourceCertificateFixture(t)
	asset := AssetRefV2{
		AssetID: "source", SHA256: certificate.SHA256, SizeBytes: certificate.SizeBytes, Kind: "video",
		DurationUS: certificate.DurationUS, Width: profile.Width, Height: profile.Height,
		ProfileID: profile.StreamProfile(), FrameCount: certificate.Evidence.FrameCount, FirstFrameKeyframe: true,
		ClosedGOP: true, ExtradataSHA256: CanonicalVideoExtradataSHA256, SourceCertificate: &certificate,
	}
	plan := &CompiledRenderPlanV2{Output: OutputContractV2{ProfileID: profile.ProfileID}}
	segment := VideoSegmentV2{AssetID: asset.AssetID, SHA256: asset.SHA256, SourceInUS: 0, SourceDurationUS: 1_000_000, FrameCount: 24}
	if !PacketCopySourceWindowCertified(plan, segment, asset) {
		t.Fatal("an exact 24-frame window ending at a certified keyframe should be accepted")
	}
	segment.SourceDurationUS = 1_250_000
	segment.FrameCount = 30
	if !PacketCopySourceWindowCertified(plan, segment, asset) {
		t.Fatal("an exact CFR window may end inside a GOP because packet copy trims at the requested frame boundary")
	}
	segment.SourceDurationUS = 1_000_000
	segment.FrameCount = 23
	if PacketCopySourceWindowCertified(plan, segment, asset) {
		t.Fatal("frame count that disagrees with the half-open source window should be rejected")
	}
}

func TestPacketCopySourceWindowCertifiedAllowsTrimmedPreparedClipInsideGOP(t *testing.T) {
	profile := CanonicalVideoProfileV1Default
	certificate := sourceCertificateFixture(t)
	certificate.DurationUS = 5_000_000
	certificate.Evidence.FrameCount = 120
	certificate.KeyframesUS = []int64{0, 2_000_000, 4_000_000}
	certificate.Evidence.ExtradataSHA256 = CanonicalVideoExtradataSHA256
	if err := certificate.Validate(); err != nil {
		t.Fatalf("test certificate invalid: %v", err)
	}
	asset := AssetRefV2{
		AssetID: "prepared-source", SHA256: certificate.SHA256, SizeBytes: certificate.SizeBytes, Kind: "video",
		DurationUS: certificate.DurationUS, Width: profile.Width, Height: profile.Height,
		ProfileID: profile.StreamProfile(), FrameCount: 120, FirstFrameKeyframe: true,
		ClosedGOP: true, ExtradataSHA256: CanonicalVideoExtradataSHA256, SourceCertificate: &certificate,
	}
	plan := &CompiledRenderPlanV2{Output: OutputContractV2{ProfileID: profile.ProfileID}}
	segment := VideoSegmentV2{
		AssetID: asset.AssetID, SHA256: asset.SHA256, SourceInUS: 0,
		SourceDurationUS: 4_791_666, FrameCount: 115,
	}
	if !PacketCopySourceWindowCertified(plan, segment, asset) {
		t.Fatal("an exact 115-frame window beginning at the verified keyframe should be packet-copy certified even though it ends inside a GOP")
	}
	segment.FrameCount++
	if PacketCopySourceWindowCertified(plan, segment, asset) {
		t.Fatal("frame count that disagrees with the exact source duration must remain rejected")
	}
}
