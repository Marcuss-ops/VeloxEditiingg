// Package clips implements the clips.v1 pipeline compiler.
// It produces a RenderPlan from a list of video clip URLs + audio.
package clips

import (
	"context"
	"fmt"
	"math"
	"strings"

	"velox-shared/assetref"
	"velox-shared/contract"
	"velox-worker-agent/pkg/video/plan"
	"velox-worker-agent/pkg/video/services/audio"
)

// Request is the validated input for the clips.v1 pipeline.
type Request struct {
	Clips    []ClipInput
	AudioURL string
	Fit      string // "contain", "cover", "stretch"
	CopyOnly bool
}

// ClipInput is a single clip with URL and duration.
type ClipInput struct {
	URL      string
	Duration float64
}

// Validate checks raw input parameters for the clips.v1 pipeline.
func Validate(input map[string]interface{}) error {
	if encoded := toString(input["scenes_json"]); encoded != "" {
		scenes, err := decodeSceneTimeline(encoded)
		if err != nil {
			return fmt.Errorf("clips.v1: invalid scenes_json: %w", err)
		}
		if sceneTimelineRequired(scenes) {
			return validateSceneTimeline(scenes)
		}
	}
	if !toBoolDefault(input["copy_only"], false) {
		return fmt.Errorf("clips.v1: copy-only policy is required; set copy_only=true")
	}
	clips := input["clips"]
	if clips == nil {
		return fmt.Errorf("clips.v1: clips array is required")
	}
	clipList, ok := clips.([]interface{})
	if !ok || len(clipList) == 0 {
		return fmt.Errorf("clips.v1: at least one clip is required")
	}
	for i, c := range clipList {
		cm, ok := c.(map[string]interface{})
		if !ok {
			return fmt.Errorf("clips.v1: clips[%d] must be an object", i)
		}
		url, _ := cm["url"].(string)
		if strings.TrimSpace(url) == "" {
			return fmt.Errorf("clips.v1: clips[%d].url is required", i)
		}
		duration := toFloat64Default(cm["duration"], 0)
		if duration <= 0 || math.IsNaN(duration) || math.IsInf(duration, 0) {
			return fmt.Errorf("clips.v1: clips[%d].duration must be a finite number greater than zero", i)
		}
	}
	// A clips-only submission may intentionally omit an external final mix.
	// In that mode the renderer preserves each source clip's original audio;
	// an explicit audio_url still takes precedence when supplied.
	return nil
}

// Compile produces a RenderPlan from the clips.v1 request.
func Compile(ctx context.Context, jobID string, input map[string]interface{}, outputPath string, probe audio.Probe) (*plan.RenderPlan, error) {
	if err := Validate(input); err != nil {
		return nil, err
	}
	if encoded := toString(input["scenes_json"]); encoded != "" {
		if scenes, err := decodeSceneTimeline(encoded); err == nil && sceneTimelineRequired(scenes) {
			compiled, err := compileSceneTimeline(ctx, jobID, scenes, outputPath, input, probe)
			if err != nil {
				return nil, err
			}
			compiled, err = applyOverlayIntent(compiled, input, probe)
			if err != nil {
				return nil, err
			}
			return appendRuntimeAudioTracks(compiled, input)
		}
	}

	req := parseRequest(input)

	// Build timeline
	timeline_items := make([]plan.TimelineItem, len(req.Clips))
	for i, clip := range req.Clips {
		timeline_items[i] = plan.TimelineItem{
			Source:          plan.MediaSource{Type: "video", URL: clip.URL},
			DurationSeconds: clip.Duration,
			IncludeAudio:    req.AudioURL == "",
		}
	}

	// Audio track
	var audioTracks []plan.AudioTrack
	if req.AudioURL != "" {
		audioTracks = append(audioTracks, plan.AudioTrack{
			SourceURL: req.AudioURL,
			Volume:    1.0,
		})
	}

	compiled := &plan.RenderPlan{
		Version:     1,
		JobID:       jobID,
		Canvas:      plan.DefaultCanvas(),
		CopyOnly:    true,
		Timeline:    timeline_items,
		AudioTracks: audioTracks,
		OutputPath:  outputPath,
	}
	compiled, err := applyOverlayIntent(compiled, input, probe)
	if err != nil {
		return nil, err
	}
	return appendRuntimeAudioTracks(compiled, input)
}

// applyOverlayIntent is the worker-side bridge for legacy clips.v1 jobs. A
// replace overlay is a finished video source: resolve it into the contiguous
// timeline and let the packet mux validate every source window. An invalid
// duration, keyframe boundary, or stream profile fails closed; this path must
// never silently transcode the job. Composite intent must be prepared by
// Chronon and arrive as certified V2 prepared_video_fragment assets.
func applyOverlayIntent(renderPlan *plan.RenderPlan, input map[string]interface{}, probe audio.Probe) (*plan.RenderPlan, error) {
	if renderPlan == nil {
		return nil, fmt.Errorf("clips.v1: nil render plan")
	}
	overlays, err := contract.ParseOverlays(input["overlays"])
	if err != nil {
		return nil, err
	}
	if len(overlays) == 0 {
		return renderPlan, nil
	}
	// Overlay timing is bound to the canonical Velox stream profile: 24 fps.
	// Do not interpret start_frame using the legacy clips.v1 30 fps default.
	const overlayFPS = 24
	if err := rejectOverlayClipCollisions(renderPlan, input, overlays, overlayFPS); err != nil {
		return nil, err
	}
	renderPlan.Canvas.Fps = overlayFPS
	base := make([]contract.VideoSegmentV2, 0, len(renderPlan.Timeline))
	baseURLs := make(map[string]string, len(renderPlan.Timeline))
	var cursorFrame int64
	var cumulativeSeconds float64
	for index, item := range renderPlan.Timeline {
		if item.Source.Type != "video" || strings.TrimSpace(item.Source.URL) == "" {
			return nil, fmt.Errorf("clips.v1: overlays require a video-only base timeline")
		}
		// Quantize cumulative timeline boundaries, not each segment length
		// independently. Per-segment rounding can accumulate a frame of drift
		// for every scene on long timelines.
		cumulativeSeconds += item.DurationSeconds
		endFrame := int64(math.Round(cumulativeSeconds * float64(overlayFPS)))
		frames := endFrame - cursorFrame
		if frames <= 0 {
			return nil, fmt.Errorf("clips.v1: timeline segment %d has zero frames", index)
		}
		assetID := fmt.Sprintf("base-segment-%06d", index)
		baseURLs[assetID] = item.Source.URL
		base = append(base, contract.VideoSegmentV2{AssetID: assetID, TimelineStartFrame: cursorFrame, FrameCount: frames, SourceInUS: item.SourceInUS, SourceDurationUS: item.SourceDurationUS})
		cursorFrame = endFrame
	}
	resolved, windows, err := contract.ResolveOverlayTimeline(base, overlays, overlayFPS, 1)
	if err != nil {
		return nil, fmt.Errorf("clips.v1: overlay timeline: %w", err)
	}
	if len(windows) > 0 {
		return nil, fmt.Errorf("clips.v1: composite overlays require Chronon prepared fragments (%d windows); native Velox layers are unsupported", len(windows))
	}
	hasReplaceOverlay := false
	var overlayAudioTracks []plan.AudioTrack
	overlayAudioAssets := make(map[string]bool)
	hasOtherAudio := len(renderPlan.AudioTracks) > 0 || hasRuntimeAudioTracks(input)
	for _, overlay := range overlays {
		if overlay.Mode != string(contract.OverlayModeReplace) {
			continue
		}
		hasReplaceOverlay = true
		url := strings.TrimSpace(overlay.URL)
		if url == "" {
			if ref, refErr := assetref.NewDeferredDrive(overlay.AssetID); refErr == nil {
				url = ref.Wire()
			}
		}
		if url == "" {
			return nil, fmt.Errorf("clips.v1: overlay %q has no resolvable URL", overlay.ID)
		}
		baseURLs[overlay.AssetID] = url
		if streamProbe, ok := probe.(audio.AudioStreamProbe); ok {
			hasAudio, probeErr := streamProbe.HasAudioStream(url)
			if probeErr != nil {
				return nil, fmt.Errorf("clips.v1: inspect overlay %q audio: %w", overlay.ID, probeErr)
			}
			if hasAudio {
				overlayAudioAssets[overlay.AssetID] = true
				frameCount := overlay.FrameCount
				if frameCount == 0 {
					frameCount = overlay.EndFrame - overlay.StartFrame
				}
				if hasOtherAudio {
					overlayAudioTracks = append(overlayAudioTracks, plan.AudioTrack{
						SourceURL:       url,
						Volume:          1,
						StartTimeOffset: float64(overlay.StartFrame) / float64(overlayFPS),
						SourceInSeconds: 0,
						DurationSeconds: float64(frameCount) / float64(overlayFPS),
						Role:            "overlay_audio",
					})
				}
			}
		}
	}
	renderPlan.AudioTracks = append(renderPlan.AudioTracks, overlayAudioTracks...)
	timeline := make([]plan.TimelineItem, 0, len(resolved))
	noSlowZoom := false
	for _, segment := range resolved {
		url := baseURLs[segment.AssetID]
		if url == "" {
			return nil, fmt.Errorf("clips.v1: overlay asset %q was not resolved", segment.AssetID)
		}
		timeline = append(timeline, plan.TimelineItem{
			Source:          plan.MediaSource{Type: "video", URL: url},
			DurationSeconds: float64(segment.FrameCount) / float64(overlayFPS),
			// With no other audio source, packet-copy the overlay's own audio
			// packets unchanged. When the job has a separate mix, keep video
			// segments silent and add the overlay as a unity-gain audio track.
			IncludeAudio: !hasOtherAudio && overlayAudioAssets[segment.AssetID],
			// Overlay replacement clips are already rendered sources. Preserve
			// their frames when the editorial fallback re-encodes arbitrary cuts.
			Transform:  &plan.TransformSpec{ScaleMode: "cover", SlowZoom: &noSlowZoom},
			SourceInUS: segment.SourceInUS, SourceDurationUS: segment.SourceDurationUS,
		})
	}
	renderPlan.Timeline = timeline
	if hasReplaceOverlay {
		// Replace sources are finished MP4 timeline items. Force the packet
		// muxer even when the scene compiler selected a legacy render mode;
		// incompatible sources fail instead of falling back to re-encoding.
		// Selected clip audio requires multiple timed audio tracks. Replace
		// overlays can split source clips at non-keyframe boundaries, so use the
		// explicit editorial renderer for this combined case.
		hasClipAudio := false
		for _, track := range renderPlan.AudioTracks {
			if strings.EqualFold(track.Role, "scene_clip_audio") {
				hasClipAudio = true
				break
			}
		}
		if hasClipAudio || len(renderPlan.AudioTracks) > 1 ||
			(len(overlayAudioAssets) > 0 && hasOtherAudio) {
			renderPlan.CopyOnly = false
			renderPlan.Mixed = false
			renderPlan.RequiresEditorialRender = true
		} else {
			renderPlan.CopyOnly = true
			renderPlan.Mixed = false
			renderPlan.RequiresEditorialRender = false
		}
	}
	return renderPlan, nil
}

func rejectOverlayClipCollisions(renderPlan *plan.RenderPlan, input map[string]interface{}, overlays []contract.Overlay, fps int) error {
	encoded := toString(input["scenes_json"])
	if renderPlan == nil || encoded == "" || fps <= 0 {
		return nil
	}
	scenes, err := decodeSceneTimeline(encoded)
	if err != nil {
		return fmt.Errorf("clips.v1: cannot validate overlay/clip timing: %w", err)
	}
	clipIDs := make(map[string]bool)
	clipURLs := make(map[string]bool)
	for _, scene := range scenes {
		if scene.Clip == nil {
			continue
		}
		if id := strings.TrimSpace(scene.SceneID); id != "" {
			clipIDs[id] = true
		}
		if url := strings.TrimSpace(scene.Clip.URL); url != "" {
			clipURLs[url] = true
		}
	}
	if len(clipIDs) == 0 && len(clipURLs) == 0 {
		return nil
	}
	type frameWindow struct{ start, end int64 }
	clipWindows := make([]frameWindow, 0)
	var elapsed float64
	var priorFrame int64
	for _, item := range renderPlan.Timeline {
		startFrame := priorFrame
		elapsed += item.DurationSeconds
		endFrame := int64(math.Round(elapsed * float64(fps)))
		if clipIDs[item.SceneID] || clipURLs[strings.TrimSpace(item.Source.URL)] {
			clipWindows = append(clipWindows, frameWindow{start: startFrame, end: endFrame})
		}
		priorFrame = endFrame
	}
	for _, overlay := range overlays {
		if overlay.Mode != string(contract.OverlayModeReplace) {
			continue
		}
		endFrame := overlay.EndFrame
		if endFrame == 0 && overlay.FrameCount > 0 {
			endFrame = overlay.StartFrame + overlay.FrameCount
		}
		for _, clip := range clipWindows {
			if overlay.StartFrame < clip.end && endFrame > clip.start {
				return fmt.Errorf("clips.v1: replace overlay %q frames [%d,%d) covers a clip scene at frames [%d,%d); move or remove the overlay so the clip remains visible", overlay.ID, overlay.StartFrame, endFrame, clip.start, clip.end)
			}
		}
	}
	return nil
}

func parseRequest(input map[string]interface{}) *Request {
	req := &Request{
		AudioURL: firstNonEmptyString(input, "audio_url", "audio_path", "voiceover_path", "voiceover"),
		Fit:      toStringDefault(input["fit"], "contain"),
		CopyOnly: toBoolDefault(input["copy_only"], false),
	}

	if clips, ok := input["clips"].([]interface{}); ok {
		for _, c := range clips {
			cm, ok := c.(map[string]interface{})
			if !ok {
				continue
			}
			clip := ClipInput{
				URL:      toString(cm["url"]),
				Duration: toFloat64Default(cm["duration"], 0),
			}
			req.Clips = append(req.Clips, clip)
		}
	}

	return req
}

func firstNonEmptyString(input map[string]interface{}, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(toString(input[key])); value != "" {
			return value
		}
	}
	return ""
}

func toBoolDefault(v interface{}, fallback bool) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return fallback
}

func toString(v interface{}) string {
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func toStringDefault(v interface{}, fallback string) string {
	s := toString(v)
	if s == "" {
		return fallback
	}
	return s
}

func toFloat64Default(v interface{}, fallback float64) float64 {
	switch val := v.(type) {
	case float64:
		return val
	case int:
		return float64(val)
	case int64:
		return float64(val)
	}
	return fallback
}
