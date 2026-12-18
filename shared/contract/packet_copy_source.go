package contract

import "math/big"

// PacketCopySourceWindowCertified reports whether a source video asset carries
// enough immutable evidence for the native packet mux to consume a timeline
// window directly. The mux still checks that SourceInUS is an exact keyframe;
// this predicate only avoids materializing a separate MP4 fragment first.
func PacketCopySourceWindowCertified(
	plan *CompiledRenderPlanV2,
	segment VideoSegmentV2,
	asset AssetRefV2,
) bool {
	if plan == nil || asset.Kind != "video" || asset.AssetID != segment.AssetID ||
		asset.SHA256 == "" || asset.SHA256 != segment.SHA256 || asset.SizeBytes <= 0 ||
		asset.FrameCount <= 0 || asset.DurationUS <= 0 || asset.Width <= 0 || asset.Height <= 0 ||
		asset.ProfileID == "" || !asset.FirstFrameKeyframe || !asset.ClosedGOP ||
		asset.ExtradataSHA256 != CanonicalVideoExtradataSHA256 ||
		segment.SourceInUS < 0 || segment.SourceDurationUS <= 0 || segment.FrameCount <= 0 {
		return false
	}
	profile, err := KnownCanonicalVideoProfileV1(plan.Output.ProfileID)
	if err != nil || asset.ProfileID != profile.StreamProfile() || asset.Width != profile.Width || asset.Height != profile.Height {
		return false
	}
	if source := asset.SourceCertificate; source != nil {
		if source.Validate() != nil || source.SHA256 != asset.SHA256 || source.SizeBytes != asset.SizeBytes || source.ProfileID != plan.Output.ProfileID || source.Evidence.FrameCount != asset.FrameCount || source.DurationUS != asset.DurationUS || !source.HasKeyframe(segment.SourceInUS) {
			return false
		}
		startFrame, startOK := certifiedCFRFrameAtUS(segment.SourceInUS, source.Evidence.FPSNum, source.Evidence.FPSDen)
		endUS := segment.SourceInUS + segment.SourceDurationUS
		if endUS < segment.SourceInUS {
			return false
		}
		endFrame, endOK := certifiedCFRFrameAtUS(endUS, source.Evidence.FPSNum, source.Evidence.FPSDen)
		if !startOK || !endOK || endFrame-startFrame != segment.FrameCount || endFrame > source.Evidence.FrameCount {
			return false
		}
		if (segment.SourceStartFrame == nil) != (segment.SourceFrameCount == nil) {
			return false
		}
		if segment.SourceStartFrame != nil && segment.SourceFrameCount != nil {
			declaredEnd, ok := nonNegativeSum(*segment.SourceStartFrame, *segment.SourceFrameCount)
			if !ok || *segment.SourceStartFrame != startFrame || *segment.SourceFrameCount != endFrame-startFrame || declaredEnd != endFrame {
				return false
			}
		}
		// Packet copy can only stop exactly at the source's final frame or at
		// a certified random-access boundary. Otherwise the mux may include
		// extra packets from the next GOP and silently exceed the requested
		// half-open source window.
		if endFrame < source.Evidence.FrameCount && !source.HasKeyframe(endUS) {
			return false
		}
	}
	sourceDurationBound := assetSourceDurationUpperBoundUS(asset)
	if segment.SourceDurationUS > sourceDurationBound || segment.SourceInUS > sourceDurationBound-segment.SourceDurationUS {
		return false
	}
	return true
}

// certifiedCFRFrameAtUS maps a timestamp to a CFR frame only when it is on
// that frame boundary within the one-microsecond representation tolerance
// used by the wire contract. The returned coordinate is a zero-based frame
// index, so windows use the half-open interval [startFrame, endFrame).
func certifiedCFRFrameAtUS(atUS int64, fpsNum, fpsDen int) (int64, bool) {
	if atUS < 0 || fpsNum <= 0 || fpsDen <= 0 {
		return 0, false
	}
	numerator := new(big.Int).Mul(big.NewInt(atUS), big.NewInt(int64(fpsNum)))
	denominator := new(big.Int).Mul(big.NewInt(1_000_000), big.NewInt(int64(fpsDen)))
	frame, remainder := new(big.Int), new(big.Int)
	frame.QuoRem(numerator, denominator, remainder)
	if new(big.Int).Mul(remainder, big.NewInt(2)).Cmp(denominator) >= 0 {
		frame.Add(frame, big.NewInt(1))
	}
	if !frame.IsInt64() {
		return 0, false
	}
	boundary := new(big.Int).Mul(new(big.Int).Set(frame), denominator)
	delta := new(big.Int).Sub(numerator, boundary)
	delta.Abs(delta)
	// numerator / fpsNum is microseconds; delta <= fpsNum means <= 1 us.
	return frame.Int64(), delta.Cmp(big.NewInt(int64(fpsNum))) <= 0
}
