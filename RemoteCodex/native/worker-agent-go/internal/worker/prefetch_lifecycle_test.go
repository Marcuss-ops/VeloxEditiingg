package worker

import (
	"testing"

	"velox-worker-agent/internal/prefetch"
)

func TestPreparedAssetMediaVerificationUsesInputStreamRequirements(t *testing.T) {
	cases := []struct {
		name  string
		asset prefetch.PreparedAssetMetadata
		want  bool
	}{
		{"audio-only final audio", prefetch.PreparedAssetMetadata{MIMEType: "audio/mp4", Format: "mov,mp4,m4a", AudioCodec: "aac", DurationSec: 40, HasAudio: true, FfprobeOK: true}, true},
		{"audio without stream", prefetch.PreparedAssetMetadata{MIMEType: "audio/mp4", Format: "mov,mp4,m4a", AudioCodec: "aac", DurationSec: 40, FfprobeOK: true}, false},
		{"video source", prefetch.PreparedAssetMetadata{MIMEType: "video/mp4", Format: "mov,mp4", Codec: "h264", DurationSec: 40, Width: 1920, Height: 1080, HasVideo: true, FfprobeOK: true}, true},
		{"image source", prefetch.PreparedAssetMetadata{MIMEType: "image/png", Format: "png_pipe", Width: 1200, Height: 800, HasVideo: true, FfprobeOK: true}, true},
		{"probe unavailable", prefetch.PreparedAssetMetadata{MIMEType: "audio/mp4", Format: "mp4", AudioCodec: "aac", DurationSec: 40, HasAudio: true}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := preparedAssetMediaVerified(tc.asset); got != tc.want {
				t.Fatalf("verified=%v, want %v", got, tc.want)
			}
		})
	}
}
