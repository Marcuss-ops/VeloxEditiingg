package worker

import (
	"testing"

	"velox-worker-agent/internal/prefetch"
)

func TestPreparedAssetMediaVerificationUsesInputStreamRequirements(t *testing.T) {
	cases := []struct {
		name     string
		asset    prefetch.PreparedAssetMetadata
		wantKind string
		want     bool
	}{
		{"audio-only final audio", prefetch.PreparedAssetMetadata{MIMEType: "audio/mp4", Format: "mov,mp4,m4a", AudioCodec: "aac", DurationSec: 40, AudioSampleRateHz: 48000, AudioChannels: 2, HasAudio: true, FfprobeOK: true}, "audio", true},
		{"audio-only final audio in video mp4 container", prefetch.PreparedAssetMetadata{MIMEType: "video/mp4", Format: "mov,mp4,m4a", AudioCodec: "aac", DurationSec: 40, AudioSampleRateHz: 48000, AudioChannels: 2, HasAudio: true, FfprobeOK: true}, "audio", true},
		{"audio without stream", prefetch.PreparedAssetMetadata{MIMEType: "audio/mp4", Format: "mov,mp4,m4a", AudioCodec: "aac", DurationSec: 40, AudioSampleRateHz: 48000, AudioChannels: 2, FfprobeOK: true}, "audio", false},
		{"audio without sample rate", prefetch.PreparedAssetMetadata{MIMEType: "audio/mp4", Format: "mov,mp4,m4a", AudioCodec: "aac", DurationSec: 40, AudioChannels: 2, HasAudio: true, FfprobeOK: true}, "audio", false},
		{"audio without channel count", prefetch.PreparedAssetMetadata{MIMEType: "audio/mp4", Format: "mov,mp4,m4a", AudioCodec: "aac", DurationSec: 40, AudioSampleRateHz: 48000, HasAudio: true, FfprobeOK: true}, "audio", false},
		{"video source", prefetch.PreparedAssetMetadata{MIMEType: "video/mp4", Format: "mov,mp4", Codec: "h264", DurationSec: 40, Width: 1920, Height: 1080, HasVideo: true, FfprobeOK: true}, "video", true},
		{"image source", prefetch.PreparedAssetMetadata{MIMEType: "image/png", Format: "png_pipe", Width: 1200, Height: 800, HasVideo: true, FfprobeOK: true}, "image", true},
		{"probe unavailable", prefetch.PreparedAssetMetadata{MIMEType: "audio/mp4", Format: "mp4", AudioCodec: "aac", DurationSec: 40, HasAudio: true}, "audio", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := preparedAssetKind(tc.asset); got != tc.wantKind {
				t.Fatalf("kind=%q, want %q", got, tc.wantKind)
			}
			if got := preparedAssetMediaVerified(tc.asset); got != tc.want {
				t.Fatalf("verified=%v, want %v", got, tc.want)
			}
		})
	}
}
