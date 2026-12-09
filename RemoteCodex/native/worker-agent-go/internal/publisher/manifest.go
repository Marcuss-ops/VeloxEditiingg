// Package publisher is the worker-side output of the Artifact Commit
// Protocol (Phase 3.2 of docs/completion-protocol.md).
//
// The Manifest object emitted here is the "local" representation of
// what the encoder just produced: byte count + SHA-256 over the
// on-disk file, MIME guess from the file head, MP4 magic detection,
// and optional ffprobe enrichment (duration, dimensions, codec).
// The supervisor hands this object to the spool (RENDERING →
// OUTPUT_READY) and the publisher wraps a "manifest → DeclareOutputs
// payload" adapter so the master sees the canonical DataServer/
// internal/completion/types.go::OutputManifest wire shape.
//
// All operations are streaming-friendly so very large outputs do not
// allocate in memory. SHA-256 is computed via io.MultiWriter into a
// sha256.Digest + a counting writer; size is therefore the same int64
// that gets baked into the spool row, eliminating off-by-one drift
// between disk size and declared size.
//
// The ffprobe enrichment + the tiny JSON scanners live in the sibling
// file manifest_ffprobe.go.
package publisher

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"velox-shared/iopool"
)

// OutputManifest is the worker-side representation of an encoder
// output. Field set matches the spec: SHA-256, byte size, MIME, raw
// format name, plus optional ffprobe enrichment.
//
// The master wire shape (DataServer/internal/completion/types.go::
// OutputManifest) overlaps but is not identical: the wire form
// demands OutputKind, LogicalName, WorkerSpoolKey, and drops
// dimensions. Mapping is the publisher's job — see AdaptToWireManifest
// in a follow-up Phase 3.3 PR.
type OutputManifest struct {
	// LocalPath is the source file path the manifest was computed for.
	LocalPath string
	// SizeBytes is the on-disk byte count, AND the count of bytes that
	// flowed through the SHA-256 streamer (drift-free guarantee).
	SizeBytes int64
	// SHA256Hex is the lowercase hex SHA-256 of the file content.
	SHA256Hex string
	// MIMEType is the best-effort sniff from http.DetectContentType on
	// the first 512 bytes. Empty if the head did not match a known
	// signature.
	MIMEType string
	// Format is the raw container string the sniff narrows in on:
	// "mp4" iff the ftyp box is present, else "" (we do not guess).
	Format string
	// Ffprobe populated iff ffprobe was on PATH and returned parseable
	// JSON. FfprobeValid is the final media-quality predicate: a real
	// video stream and a real audio stream with usable metadata. These
	// fields are deliberately derived from the final artifact, never from
	// the render plan.
	Codec           string
	AudioCodec      string
	DurationSec     float64
	Width           int
	Height          int
	HasVideoStream  bool
	HasAudioStream  bool
	AudioTrackCount int
	FfprobeOK       bool
	FfprobeValid    bool
	FfprobeErr      string
	// FfprobeKind is the stable PROBE_* classification of a failed probe;
	// FfprobeInfrastructure is true when the failure describes the host
	// (timeout, cancel, SIGKILL) rather than the bytes. A manifest with
	// FfprobeInfrastructure=true must never be read as proof the artifact is
	// invalid.
	FfprobeKind           string
	FfprobeInfrastructure bool
	// Timings describes the work performed while constructing this
	// manifest. It is transport-local observability data; callers must not
	// interpret TotalMS as only SHA time because it also includes metadata
	// sniffing and optional ffprobe enrichment.
	Timings ManifestTimings `json:"-"`
}

// ManifestTimings is the exclusive timing breakdown for one
// ComputeLocalManifest call. The fields are wall-clock milliseconds and may
// be zero on a path that failed before that phase started.
type ManifestTimings struct {
	TotalMS    int64
	SHA256MS   int64
	MetadataMS int64
	FfprobeMS  int64
}

// Sentinel errors.
var (
	ErrFileMissing = errors.New("publisher: file missing")
	ErrMIMEUnknown = errors.New("publisher: MIME unknown for head bytes")
)

// ────────────────────────────────────────────────────────────────────────
// Top-level computation.
// ────────────────────────────────────────────────────────────────────────

// manifestOptions controls the optional passes of the local manifest
// computation. The zero value runs every pass (SHA + sniff + ffprobe).
type manifestOptions struct {
	// skipFFprobe skips the external ffprobe enrichment pass. It is the
	// correct choice for non-media receipts (e.g. the engine progress
	// sidecar, a JSON document): running ffprobe on such a file is wasted
	// work (the probe always fails with "no media streams") and a wasted
	// process spawn on the hot path.
	skipFFprobe bool
}

// ComputeLocalManifest reads path once, streams through the SHA
// hasher + byte counter, then enriches with sniff + optional
// ffprobe. Returns a fully-populated manifest.
//
// The function never buffers the whole file in memory; large outputs
// stay streaming even on 4 GB files. The SHA-256 and the ffprobe
// enrichment are independent heavy passes over the same file; they run
// concurrently so the manifest wall time is the max of the two, not
// their sum.
func ComputeLocalManifest(ctx context.Context, path string) (*OutputManifest, error) {
	return computeLocalManifest(ctx, path, manifestOptions{})
}

// ComputeLocalManifestLight computes a manifest without the external
// ffprobe enrichment pass. Use it for non-media artifacts (progress
// receipts, JSON sidecars) where a media probe is definitionally
// meaningless and would only add a process spawn to the hot path.
func ComputeLocalManifestLight(ctx context.Context, path string) (*OutputManifest, error) {
	return computeLocalManifest(ctx, path, manifestOptions{skipFFprobe: true})
}

func computeLocalManifest(ctx context.Context, path string, opts manifestOptions) (*OutputManifest, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: path is empty", ErrFileMissing)
	}
	st, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrFileMissing, path)
		}
		return nil, fmt.Errorf("publisher.ComputeLocalManifest: stat: %w", err)
	}
	m := &OutputManifest{LocalPath: path, SizeBytes: st.Size()}
	manifestStarted := time.Now()
	defer func() { m.Timings.TotalMS = time.Since(manifestStarted).Milliseconds() }()

	// SHA-256 and ffprobe enrichment are independent reads of the same
	// artifact. Streaming them concurrently (the output was just written
	// and is page-cache resident) makes the manifest wall time the max of
	// the two passes rather than their sum. streamSHAAndSize owns
	// m.SHA256Hex / m.SizeBytes; the probe result is kept in a local and
	// applied after the join, so no field is written concurrently.
	shaStarted := time.Now()
	var shaErr error
	shaDone := make(chan struct{})
	go func() {
		defer close(shaDone)
		shaErr = streamSHAAndSize(path, m)
	}()

	var probe MediaProbe
	var perr error
	probeStarted := time.Now()
	if !opts.skipFFprobe {
		probe, perr = ProbeMediaDetails(ctx, path)
	}
	m.Timings.FfprobeMS = time.Since(probeStarted).Milliseconds()

	// Join the hasher before touching m.SizeBytes / m.SHA256Hex (owned by
	// the goroutine) or returning.
	<-shaDone
	m.Timings.SHA256MS = time.Since(shaStarted).Milliseconds()
	if shaErr != nil {
		return nil, shaErr
	}

	// mimeSniffLen is the head-buffer size http.DetectContentType needs
	// for a confident guess. Go's stdlib does not expose this constant;
	// 512 is the de-facto public value.
	const mimeSniffLen = 512

	// Sniff uses the first 512B we already hashed (truncated to that
	// window). We reread a small head segment to keep this function
	// the single entry point; the heavy byte-budget above stays
	// single-pass.
	metadataStarted := time.Now()
	head, err := readHead(path, mimeSniffLen)
	if err != nil {
		return nil, fmt.Errorf("publisher.ComputeLocalManifest: readHead: %w", err)
	}
	m.MIMEType = http.DetectContentType(head)
	if m.MIMEType == "" || m.MIMEType == "application/octet-stream" {
		// Treat "unknown" as a real signal so callers can decide:
		// ambiguous heads are not an error here (the file is still
		// hashable), but we don't want a default of "" silently
		// passed downstream. We mark Format empty and stop here for
		// MIME logic, then run ffprobe enrichment which may give us
		// a better name anyway.
		m.MIMEType = "application/octet-stream"
	}
	if looksLikeMP4(head) {
		m.Format = "mp4"
	}
	m.Timings.MetadataMS = time.Since(metadataStarted).Milliseconds()

	// ffprobe enrichment is best-effort; missing binary must not
	// fail the manifest computation.
	if opts.skipFFprobe {
		return m, nil
	}
	if perr != nil {
		m.FfprobeErr = perr.Error()
		var probeErr *ProbeError
		if errors.As(perr, &probeErr) {
			m.FfprobeKind = string(probeErr.Kind)
			m.FfprobeInfrastructure = probeErr.Environment()
		}
	} else {
		m.Codec = probe.VideoCodec
		m.AudioCodec = probe.AudioCodec
		m.DurationSec = probe.DurationSec
		m.Width = probe.Width
		m.Height = probe.Height
		m.HasVideoStream = probe.HasVideo
		m.HasAudioStream = probe.HasAudio
		m.AudioTrackCount = probe.AudioTrackCount
		m.FfprobeOK = true
		m.FfprobeValid = probe.HasVideo && probe.HasAudio && probe.VideoCodec != "" && probe.Width > 0 && probe.Height > 0
	}
	return m, nil
}

// ────────────────────────────────────────────────────────────────────────
// Streaming SHA-256 + size.
// ────────────────────────────────────────────────────────────────────────

// streamSHAAndSize copies path through a hash.Hash + a counting writer
// so SizeBytes is guaranteed equal to the bytes that contributed to
// the hash (no drift between stat.Size() and the declared size).
func streamSHAAndSize(path string, m *OutputManifest) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("publisher.streamSHAAndSize: open: %w", err)
	}
	defer f.Close()

	sha := sha256.New()
	cw := &countingWriter{}

	// 1 MiB pooled copy buffer (velox-shared/iopool); the hashing path
	// runs per-artifact, so a fresh allocation here used to add GC churn on
	// every finalize.
	pooled := iopool.Get()
	defer iopool.Put(pooled)
	if _, err := io.CopyBuffer(io.MultiWriter(sha, cw), f, pooled[:]); err != nil {
		return fmt.Errorf("publisher.streamSHAAndSize: copy: %w", err)
	}

	digest := sha.Sum(nil)
	m.SHA256Hex = hex.EncodeToString(digest)
	// Reconcile size against the streaming counter (Stat can lie on
	// sparse files; the streamer is the ground truth).
	m.SizeBytes = cw.n
	return nil
}

type countingWriter struct{ n int64 }

func (c *countingWriter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}

// ComputeAndStreamSHA256 is the exported helper other packages can
// reuse (e.g. the bootstrap selftest baseline fixture hashes) —
// signature stays io.Reader → (hex, n, error) so callers don't need
// to know about the spool or the on-disk path.
func ComputeAndStreamSHA256(r io.Reader) (string, int64, error) {
	if r == nil {
		return "", 0, fmt.Errorf("publisher.ComputeAndStreamSHA256: nil reader")
	}
	sha := sha256.New()
	cw := &countingWriter{}
	if _, err := io.Copy(io.MultiWriter(sha, cw), r); err != nil {
		return "", 0, fmt.Errorf("publisher.ComputeAndStreamSHA256: copy: %w", err)
	}
	return hex.EncodeToString(sha.Sum(nil)), cw.n, nil
}

// Sha256OfBytes is the small-input helper (manifests, key files) that
// doesn't need streaming.
func Sha256OfBytes(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// ────────────────────────────────────────────────────────────────────────
// MIME + MP4 detection.
// ────────────────────────────────────────────────────────────────────────

// looksLikeMP4 returns true when head contains the ISO BMFF ftyp box
// signature at offset 4 (i.e. "....ftyp...."). The brand strings
// after "ftyp" vary ("isom", "mp42", "qt  ", "dash", "avc1", …);
// the spec mandates only the ftyp presence check.
func looksLikeMP4(head []byte) bool {
	if len(head) < 12 {
		return false
	}
	// bytes 4..7 spell "ftyp"
	return bytes.Equal(head[4:8], []byte{'f', 't', 'y', 'p'})
}

// DetectMIMEFromHead is the public re-entry point for callers that
// already have a buffered head.
func DetectMIMEFromHead(head []byte) string {
	return http.DetectContentType(head)
}

// ────────────────────────────────────────────────────────────────────────
// Misc helpers.
// ────────────────────────────────────────────────────────────────────────

// readHead reads up to n bytes of the file. The caller is expected to
// use a sane cap (mimeSniffLen = 512).
func readHead(path string, n int) ([]byte, error) {
	if n <= 0 {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, n)
	got, err := io.ReadFull(f, buf)
	if err != nil {
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			return buf[:got], nil
		}
		return nil, err
	}
	return buf, nil
}

// CanonicalExtension returns the lower-cased extension without the
// leading dot, or "" if none present. Convenience helper for callers
// that want a wire-field-format hint without trusting MIME.
func CanonicalExtension(path string) string {
	ext := filepath.Ext(path)
	if ext == "" {
		return ""
	}
	return strings.ToLower(ext[1:])
}
