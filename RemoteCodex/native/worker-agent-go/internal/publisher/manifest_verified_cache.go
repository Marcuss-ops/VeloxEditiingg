package publisher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type verifiedManifestCacheEntry struct {
	SchemaVersion int    `json:"schema_version"`
	ProbeLevel    string `json:"probe_level"`
	SHA256Hex     string `json:"sha256"`
	SizeBytes     int64  `json:"size_bytes"`
	ModTimeNS     int64  `json:"mod_time_ns"`

	MIMEType             string  `json:"mime_type"`
	Format               string  `json:"format,omitempty"`
	Codec                string  `json:"codec,omitempty"`
	AudioCodec           string  `json:"audio_codec,omitempty"`
	DurationSec          float64 `json:"duration_sec,omitempty"`
	Width                int     `json:"width,omitempty"`
	Height               int     `json:"height,omitempty"`
	AudioSampleRateHz    int     `json:"audio_sample_rate_hz,omitempty"`
	AudioChannels        int     `json:"audio_channels,omitempty"`
	HasVideoStream       bool    `json:"has_video_stream"`
	HasAudioStream       bool    `json:"has_audio_stream"`
	AudioTrackCount      int     `json:"audio_track_count,omitempty"`
	VideoFrameCount      int64   `json:"video_frame_count,omitempty"`
	VideoFrameCountExact bool    `json:"video_frame_count_exact,omitempty"`
	FfprobeOK            bool    `json:"ffprobe_ok"`
	FfprobeValid         bool    `json:"ffprobe_valid"`
}

const verifiedManifestCacheSchema = 4

type manifestProbeFlight struct {
	done chan struct{}
	m    *OutputManifest
	err  error
}

var verifiedManifestFlights = struct {
	sync.Mutex
	items map[string]*manifestProbeFlight
}{items: make(map[string]*manifestProbeFlight)}

// ComputeVerifiedLocalManifest builds media metadata for a file whose content
// identity has already been verified at the canonical asset-cache promotion
// boundary. Unlike ComputeLocalManifest it never re-reads the whole file to
// recompute SHA-256 when expectedSHA256 is present. The SHA remains part of
// the returned manifest because the caller supplied the already-verified
// content identity.
//
// Successful probes are cached in a small sidecar next to the content-addressed
// cache. A cache entry is accepted only when SHA, size and file mtime still
// match the verified blob. On any ambiguity the
// metadata is probed again; when no verified SHA is available the function
// falls back to ComputeLocalManifest and therefore preserves the strict
// integrity contract.
func ComputeVerifiedLocalManifest(ctx context.Context, path, expectedSHA256 string, expectedSize int64) (*OutputManifest, error) {
	return ComputeVerifiedLocalManifestWithMode(ctx, path, expectedSHA256, expectedSize, ProbeMetadata)
}

// ComputeVerifiedLocalManifestWithMode reads a verified content blob and
// reuses a sidecar only when its probe level satisfies the request. Exact
// results can satisfy metadata requests; metadata results never satisfy exact.
func ComputeVerifiedLocalManifestWithMode(ctx context.Context, path, expectedSHA256 string, expectedSize int64, mode ProbeMode) (*OutputManifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mode != ProbeMetadata && mode != ProbeExact {
		return nil, fmt.Errorf("publisher.ComputeVerifiedLocalManifestWithMode: invalid probe mode %d", mode)
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, fmt.Errorf("%w: path is empty", ErrFileMissing)
	}
	st, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrFileMissing, path)
		}
		return nil, fmt.Errorf("publisher.ComputeVerifiedLocalManifest: stat: %w", err)
	}
	if !st.Mode().IsRegular() {
		return nil, fmt.Errorf("publisher.ComputeVerifiedLocalManifest: %s is not a regular file", path)
	}
	if expectedSize > 0 && st.Size() != expectedSize {
		return nil, fmt.Errorf("publisher.ComputeVerifiedLocalManifest: size mismatch got=%d want=%d", st.Size(), expectedSize)
	}

	expectedSHA256 = normalizeVerifiedSHA(expectedSHA256)
	if expectedSHA256 == "" {
		// No previously verified content identity: do not invent trust. The
		// canonical full manifest path recomputes SHA and remains authoritative.
		return ComputeLocalManifest(ctx, path)
	}

	if entry, ok := loadVerifiedManifestSidecar(path, expectedSHA256, st, mode); ok {
		return entry.output(path), nil
	}
	flightKey := fmt.Sprintf("%s\x00%s\x00%d\x00%d", filepath.Clean(path), expectedSHA256, st.Size(), mode)
	verifiedManifestFlights.Lock()
	if flight := verifiedManifestFlights.items[flightKey]; flight != nil {
		verifiedManifestFlights.Unlock()
		select {
		case <-flight.done:
			return flight.m, flight.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	flight := &manifestProbeFlight{done: make(chan struct{})}
	verifiedManifestFlights.items[flightKey] = flight
	verifiedManifestFlights.Unlock()
	defer func() {
		verifiedManifestFlights.Lock()
		delete(verifiedManifestFlights.items, flightKey)
		close(flight.done)
		verifiedManifestFlights.Unlock()
	}()

	// The shared probe outlives an individual caller's cancellation. The
	// ffprobe helper still applies its own bounded five-minute timeout.
	probeCtx := context.WithoutCancel(ctx)
	compute := func() (*OutputManifest, error) {
		return computeVerifiedManifestProbe(probeCtx, path, expectedSHA256, st, mode)
	}
	flight.m, flight.err = compute()
	return flight.m, flight.err
}

func computeVerifiedManifestProbe(ctx context.Context, path, expectedSHA256 string, st os.FileInfo, mode ProbeMode) (*OutputManifest, error) {

	started := time.Now()
	m := &OutputManifest{
		LocalPath: path,
		SizeBytes: st.Size(),
		SHA256Hex: expectedSHA256,
	}

	metadataStarted := time.Now()
	head, err := readHead(path, 512)
	if err != nil {
		return nil, fmt.Errorf("publisher.ComputeVerifiedLocalManifest: readHead: %w", err)
	}
	m.MIMEType = http.DetectContentType(head)
	if m.MIMEType == "" || m.MIMEType == "application/octet-stream" {
		m.MIMEType = "application/octet-stream"
	}
	if looksLikeMP4(head) {
		m.Format = "mp4"
	}
	m.Timings.MetadataMS = time.Since(metadataStarted).Milliseconds()

	probeStarted := time.Now()
	probe, probeErr := ProbeMediaDetailsWithMode(ctx, path, mode)
	m.Timings.FfprobeMS = time.Since(probeStarted).Milliseconds()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if probeErr != nil {
		m.FfprobeErr = probeErr.Error()
	} else {
		m.Codec = probe.VideoCodec
		m.AudioCodec = probe.AudioCodec
		m.DurationSec = probe.DurationSec
		m.Width = probe.Width
		m.Height = probe.Height
		m.AudioSampleRateHz = probe.AudioSampleRateHz
		m.AudioChannels = probe.AudioChannels
		m.HasVideoStream = probe.HasVideo
		m.HasAudioStream = probe.HasAudio
		m.AudioTrackCount = probe.AudioTrackCount
		m.VideoFrameCount = probe.VideoFrameCount
		m.VideoFrameCountExact = probe.VideoFrameCountExact
		m.FfprobeOK = true
		m.FfprobeValid = probe.DurationSec > 0 && ((probe.HasVideo && probe.VideoCodec != "" && probe.Width > 0 && probe.Height > 0) || (probe.HasAudio && probe.AudioCodec != "" && probe.AudioSampleRateHz > 0 && probe.AudioChannels > 0))
	}
	m.Timings.TotalMS = time.Since(started).Milliseconds()
	if probeErr != nil {
		return m, nil
	}

	entry := entryFromOutputManifest(m, st.ModTime().UnixNano(), mode)
	// Metadata acceleration is opportunistic. A read-only cache mount must not
	// turn a valid prepared asset into a failed job merely because the sidecar
	// cannot be persisted.
	_ = persistVerifiedManifestSidecar(path, entry)
	return m, nil
}

func normalizeVerifiedSHA(value string) string {
	value = strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(value), "sha256:")))
	if len(value) != 64 {
		return ""
	}
	if _, err := hex.DecodeString(value); err != nil {
		return ""
	}
	return value
}

func verifiedManifestSidecarPath(path, sha string) string {
	// Keep sidecars out of the asset namespace so directory scans and cache
	// eviction continue to see only real blobs. Hash the full path as well as
	// the content SHA so two independent cache roots cannot alias accidentally.
	pathHash := sha256.Sum256([]byte(path))
	name := sha + "-" + hex.EncodeToString(pathHash[:8]) + ".json"
	return filepath.Join(filepath.Dir(path), ".velox-meta", name)
}

func loadVerifiedManifestSidecar(path, sha string, st os.FileInfo, requested ProbeMode) (verifiedManifestCacheEntry, bool) {
	data, err := os.ReadFile(verifiedManifestSidecarPath(path, sha))
	if err != nil {
		return verifiedManifestCacheEntry{}, false
	}
	var entry verifiedManifestCacheEntry
	if err := json.Unmarshal(data, &entry); err != nil {
		return verifiedManifestCacheEntry{}, false
	}
	requestedLevel := probeLevelName(requested)
	levelSatisfies := entry.ProbeLevel == requestedLevel || (entry.ProbeLevel == "exact" && requested == ProbeMetadata)
	if !entry.FfprobeOK || entry.SchemaVersion != verifiedManifestCacheSchema || !levelSatisfies ||
		entry.SHA256Hex != sha || entry.SizeBytes != st.Size() || entry.ModTimeNS != st.ModTime().UnixNano() {
		return verifiedManifestCacheEntry{}, false
	}
	return entry, true
}

func persistVerifiedManifestSidecar(path string, entry verifiedManifestCacheEntry) error {
	dst := verifiedManifestSidecarPath(path, entry.SHA256Hex)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".manifest-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, dst)
}

func entryFromOutputManifest(m *OutputManifest, modTimeNS int64, mode ProbeMode) verifiedManifestCacheEntry {
	return verifiedManifestCacheEntry{
		SchemaVersion:        verifiedManifestCacheSchema,
		ProbeLevel:           probeLevelName(mode),
		SHA256Hex:            m.SHA256Hex,
		SizeBytes:            m.SizeBytes,
		ModTimeNS:            modTimeNS,
		MIMEType:             m.MIMEType,
		Format:               m.Format,
		Codec:                m.Codec,
		AudioCodec:           m.AudioCodec,
		DurationSec:          m.DurationSec,
		Width:                m.Width,
		Height:               m.Height,
		AudioSampleRateHz:    m.AudioSampleRateHz,
		AudioChannels:        m.AudioChannels,
		HasVideoStream:       m.HasVideoStream,
		HasAudioStream:       m.HasAudioStream,
		AudioTrackCount:      m.AudioTrackCount,
		VideoFrameCount:      m.VideoFrameCount,
		VideoFrameCountExact: m.VideoFrameCountExact,
		FfprobeOK:            m.FfprobeOK,
		FfprobeValid:         m.FfprobeValid,
	}
}

func (e verifiedManifestCacheEntry) output(path string) *OutputManifest {
	return &OutputManifest{
		LocalPath:            path,
		SizeBytes:            e.SizeBytes,
		SHA256Hex:            e.SHA256Hex,
		MIMEType:             e.MIMEType,
		Format:               e.Format,
		Codec:                e.Codec,
		AudioCodec:           e.AudioCodec,
		DurationSec:          e.DurationSec,
		Width:                e.Width,
		Height:               e.Height,
		AudioSampleRateHz:    e.AudioSampleRateHz,
		AudioChannels:        e.AudioChannels,
		HasVideoStream:       e.HasVideoStream,
		HasAudioStream:       e.HasAudioStream,
		AudioTrackCount:      e.AudioTrackCount,
		VideoFrameCount:      e.VideoFrameCount,
		VideoFrameCountExact: e.VideoFrameCountExact,
		FfprobeOK:            e.FfprobeOK,
		FfprobeValid:         e.FfprobeValid,
	}
}

func probeLevelName(mode ProbeMode) string {
	if mode == ProbeExact {
		return "exact"
	}
	return "metadata"
}

// ManifestMediaVerified applies admission rules for one known media role.
// Timed media (audio and video) additionally requires a positive duration,
// while a still image has no duration and is validated by its dimensions.
func ManifestMediaVerified(kind string, m *OutputManifest) bool {
	if m == nil || !m.FfprobeOK || strings.TrimSpace(m.Format) == "" {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "audio":
		return m.DurationSec > 0 && m.HasAudioStream && strings.TrimSpace(m.AudioCodec) != "" && m.AudioSampleRateHz > 0 && m.AudioChannels > 0
	case "video", "video_with_audio":
		return m.DurationSec > 0 && m.HasVideoStream && strings.TrimSpace(m.Codec) != "" && m.Width > 0 && m.Height > 0
	case "video_mute":
		return m.DurationSec > 0 && m.HasVideoStream && !m.HasAudioStream && strings.TrimSpace(m.Codec) != "" && m.Width > 0 && m.Height > 0
	case "image":
		return m.HasVideoStream && m.Width > 0 && m.Height > 0
	default:
		return false
	}
}
