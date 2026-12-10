package mediarange

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"velox-shared/contract"
)

var (
	// ErrRangeUnsupported means the server ignored a byte range; callers must
	// download the whole source instead.
	ErrRangeUnsupported = errors.New("mediarange: source server does not support byte ranges")
	// ErrUnsupportedContainer means the container/box layout cannot be served
	// safely with sample ranges; callers must download the whole source.
	ErrUnsupportedContainer = errors.New("mediarange: source cannot be read with sample ranges")
)

const (
	defaultMaxBytes  = 512 << 20
	maxTopLevelBoxes = 64
	rangeMergeGap    = 128 << 10
	rangeChunkBytes  = 8 << 20
	// sparseFetchConcurrency bounds the parallel range requests for one
	// source. It is deliberately small: four 8 MiB windows saturate the
	// link without turning a sparse fetch into a burst the origin throttles.
	sparseFetchConcurrency = 4
)

// Options declares the source window to materialize.
type Window struct {
	StartUS    int64
	DurationUS int64
}

type Options struct {
	Windows    []Window
	Integrity  *contract.VideoSourceChunksV1
	Size       int64
	StartFrame int64
	FrameCount int64
	StartUS    int64
	DurationUS int64
	FPSNum     int
	FPSDen     int
	Dest       string
	MaxBytes   int64
}

// Stats reports what was actually transferred.
type Stats struct {
	SourceSize      int64
	DownloadedBytes int64
	RangeCount      int
	FirstSample     int64
	LastSample      int64
	PreRollSamples  int64
}

type byteRange struct {
	start int64
	end   int64
}

type rangeReader struct {
	integrity *contract.VideoSourceChunksV1
	chunkFile *os.File
	// verifyMu serializes the verified bitset and the block writes. The
	// blocks themselves are independent, so the network reads stay outside
	// the lock; only the bit check/set and the file position write overlap.
	verifyMu   sync.Mutex
	ctx        context.Context
	client     *http.Client
	url        string
	size       int64
	downloaded atomic.Int64
	limit      int64
	verified   [contract.VideoSourceMaxChunks / 64]uint64
}

func (r *rangeReader) readRemoteAt(offset int64, buf []byte) (int, error) {
	if len(buf) == 0 {
		return 0, nil
	}
	if offset < 0 || offset >= r.size {
		return 0, io.EOF
	}
	want := int64(len(buf))
	if offset+want > r.size {
		want = r.size - offset
	}
	req, err := http.NewRequestWithContext(r.ctx, http.MethodGet, r.url, nil)
	if err != nil {
		return 0, err
	}
	var rangeHeader [48]byte
	header := append(rangeHeader[:0], "bytes="...)
	header = strconv.AppendInt(header, offset, 10)
	header = append(header, '-')
	header = strconv.AppendInt(header, offset+want-1, 10)
	req.Header.Set("Range", string(header))
	resp, err := r.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return 0, ErrRangeUnsupported
	}
	if resp.StatusCode != http.StatusPartialContent {
		return 0, fmt.Errorf("mediarange: range request failed with HTTP %d", resp.StatusCode)
	}
	if err := validateContentRange(resp.Header.Get("Content-Range"), offset, want, r.size); err != nil {
		return 0, err
	}
	n, err := io.ReadFull(resp.Body, buf[:want])
	if int64(n) != want {
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return 0, err
		}
		return 0, fmt.Errorf("mediarange: short range response: got %d want %d", n, want)
	}
	var extra [1]byte
	n, err = io.ReadFull(resp.Body, extra[:])
	if n != 0 {
		return 0, fmt.Errorf("mediarange: long range response: got at least %d want %d", want+int64(n), want)
	} else if err != io.EOF {
		return 0, err
	}
	total := r.downloaded.Add(want)
	if r.limit > 0 && total > r.limit {
		return 0, fmt.Errorf("mediarange: sparse fetch exceeded %d bytes", r.limit)
	}
	return int(want), nil
}

func validateContentRange(header string, offset, want, total int64) error {
	trimmed := strings.TrimSpace(header)
	if !strings.HasPrefix(trimmed, "bytes ") {
		return fmt.Errorf("mediarange: missing Content-Range")
	}
	spec := strings.TrimPrefix(trimmed, "bytes ")
	parts := strings.SplitN(spec, "/", 2)
	bounds := strings.SplitN(parts[0], "-", 2)
	if len(parts) != 2 || len(bounds) != 2 {
		return fmt.Errorf("mediarange: invalid Content-Range %q", header)
	}
	start, err1 := strconv.ParseInt(strings.TrimSpace(bounds[0]), 10, 64)
	end, err2 := strconv.ParseInt(strings.TrimSpace(bounds[1]), 10, 64)
	if err1 != nil || err2 != nil {
		return fmt.Errorf("mediarange: invalid Content-Range %q", header)
	}
	if start != offset || end != offset+want-1 {
		return fmt.Errorf("mediarange: Content-Range %q does not cover %d-%d", header, offset, offset+want-1)
	}
	if parts[1] != "*" {
		size, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
		if err != nil || size != total {
			return fmt.Errorf("mediarange: source size changed (Content-Range %q, want %d)", header, total)
		}
	}
	return nil
}

func (r *rangeReader) boxHeader(offset int64) (box, error) {
	var header [16]byte
	n, err := r.readAt(offset, header[:])
	if err != nil {
		return box{}, err
	}
	if n < 8 {
		return box{}, fmt.Errorf("%w: truncated top-level box", ErrUnsupportedContainer)
	}
	size := int64(binary.BigEndian.Uint32(header[0:4]))
	typ := string(header[4:8])
	headerLen := int64(8)
	if size == 1 {
		if n < 16 {
			return box{}, fmt.Errorf("%w: truncated 64-bit box header", ErrUnsupportedContainer)
		}
		size = int64(binary.BigEndian.Uint64(header[8:16]))
		headerLen = 16
	} else if size == 0 {
		size = r.size - offset
	}
	if size < headerLen || offset+size > r.size {
		return box{}, fmt.Errorf("%w: invalid %q box size", ErrUnsupportedContainer, typ)
	}
	return box{typ: typ, start: offset, payload: offset + headerLen, end: offset + size}, nil
}

func scanTopLevel(r *rangeReader) ([]box, error) {
	var boxes []box
	for offset := int64(0); offset < r.size; {
		if len(boxes) >= maxTopLevelBoxes {
			return nil, fmt.Errorf("%w: too many top-level boxes", ErrUnsupportedContainer)
		}
		current, err := r.boxHeader(offset)
		if err != nil {
			return nil, err
		}
		boxes = append(boxes, current)
		offset = current.end
		if current.typ == "mdat" && len(boxes) > 1 {
			// mdat is normally last; keep scanning only for a trailing moov
			// while a bounded box count protects against adversarial files.
		}
	}
	return boxes, nil
}

func findTopLevel(boxes []box, typ string) (box, bool) {
	for _, candidate := range boxes {
		if candidate.typ == typ {
			return candidate, true
		}
	}
	return box{}, false
}

// FetchWindow writes a sparse local copy of the source containing the
// container metadata and the byte ranges needed to decode opts' window.
// Everything outside those ranges is a hole (zero bytes). The returned error
// is wrapped with ErrRangeUnsupported or ErrUnsupportedContainer when the
// caller must fall back to a full download.
func FetchWindow(ctx context.Context, client *http.Client, sourceURL string, opts Options) (Stats, error) {
	if strings.TrimSpace(sourceURL) == "" {
		return Stats{}, fmt.Errorf("mediarange: source URL is required")
	}
	if opts.Size <= 0 {
		return Stats{}, fmt.Errorf("mediarange: source size is required")
	}
	if strings.TrimSpace(opts.Dest) == "" {
		return Stats{}, fmt.Errorf("mediarange: destination is required")
	}
	if client == nil {
		client = &http.Client{}
	}
	limit := opts.MaxBytes
	if limit <= 0 {
		limit = defaultMaxBytes
	}
	reader := &rangeReader{ctx: ctx, client: client, url: sourceURL, size: opts.Size, limit: limit}
	cleanup, err := reader.enableIntegrity(opts.Integrity, filepath.Dir(opts.Dest))
	if err != nil {
		return Stats{}, err
	}
	defer cleanup()
	boxes, err := scanTopLevel(reader)
	if err != nil {
		return Stats{}, err
	}
	moov, ok := findTopLevel(boxes, "moov")
	if !ok {
		return Stats{}, fmt.Errorf("%w: no moov box", ErrUnsupportedContainer)
	}
	moovSize := moov.end - moov.payload
	if moovSize <= 0 || moovSize > maxMoovBytes {
		return Stats{}, fmt.Errorf("%w: unusable moov size %d", ErrUnsupportedContainer, moovSize)
	}
	moovData := make([]byte, moovSize)
	if _, err := reader.readAt(moov.payload, moovData); err != nil {
		return Stats{}, err
	}
	index, err := parseSampleIndex(moovData)
	if err != nil {
		return Stats{}, err
	}
	windows := opts.Windows
	if len(windows) > 4096 {
		return Stats{}, fmt.Errorf("mediarange: too many source windows")
	}
	if len(windows) == 0 {
		windows = []Window{{StartUS: opts.StartUS, DurationUS: opts.DurationUS}}
	}
	var ranges []byteRange
	var first, last, preRoll int64
	for i, window := range windows {
		request := opts
		if len(opts.Windows) > 0 {
			request.StartFrame = 0
			request.FrameCount = 0
			request.StartUS = window.StartUS
			request.DurationUS = window.DurationUS
		}
		f, l, err := index.resolveWindow(request)
		if err != nil {
			return Stats{}, err
		}
		pre := index.preRoll(f)
		end := index.decodeEnd(l)
		ranges = append(ranges, buildRanges(boxes, index, pre, end)...)
		if i == 0 || f < first {
			first = f
			preRoll = pre
		}
		if i == 0 || l > last {
			last = l
		}
	}
	ranges = mergeRanges(ranges)
	stats, err := writeSparseFile(reader, ranges, opts.Dest)
	if err != nil {
		return Stats{}, err
	}
	stats.SourceSize = opts.Size
	stats.FirstSample, stats.LastSample = first, last
	stats.PreRollSamples = first - preRoll
	return stats, nil
}

func buildRanges(boxes []box, index *sampleIndex, first, last int64) []byteRange {
	ranges := make([]byteRange, 0, len(boxes)+int(last-first)+1)
	for _, current := range boxes {
		if current.typ == "mdat" {
			// Only the mdat header is metadata; its payload arrives through
			// the per-sample ranges below.
			ranges = append(ranges, byteRange{start: current.start, end: current.payload})
			continue
		}
		ranges = append(ranges, byteRange{start: current.start, end: current.end})
	}
	for i := first; i <= last; i++ {
		ranges = append(ranges, byteRange{start: index.offsets[i], end: index.offsets[i] + index.sizes[i]})
	}
	return mergeRanges(ranges)
}

func mergeRanges(ranges []byteRange) []byteRange {
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].start < ranges[j].start })
	merged := ranges[:0]
	for _, current := range ranges {
		if current.end <= current.start {
			continue
		}
		if len(merged) == 0 || current.start > merged[len(merged)-1].end+rangeMergeGap {
			merged = append(merged, current)
			continue
		}
		if current.end > merged[len(merged)-1].end {
			merged[len(merged)-1].end = current.end
		}
	}
	return merged
}

func writeSparseFile(reader *rangeReader, ranges []byteRange, dest string) (Stats, error) {
	if directory := filepath.Dir(dest); directory != "" && directory != "." {
		if err := os.MkdirAll(directory, 0o750); err != nil {
			return Stats{}, err
		}
	}
	if reader.integrity != nil {
		// readAt already wrote each authenticated 1 MiB block directly into
		// this sparse staging file. Walk the output ranges in parallel to
		// fetch every required block; readAt writes the verified full block
		// at its source offset, so a second range-copy file is unnecessary.
		file := reader.chunkFile
		if file == nil {
			return Stats{}, fmt.Errorf("mediarange: authenticated sparse staging file is missing")
		}
		if err := forEachSparseChunk(reader.ctx, ranges, func(offset, length int64) error {
			return reader.ensureVerifiedRange(offset, length)
		}); err != nil {
			return Stats{}, err
		}
		tmpPath := file.Name()
		if err := file.Sync(); err != nil {
			return Stats{}, err
		}
		if err := file.Close(); err != nil {
			return Stats{}, err
		}
		if err := os.Rename(tmpPath, dest); err != nil {
			return Stats{}, err
		}
		return Stats{DownloadedBytes: reader.downloaded.Load(), RangeCount: len(ranges)}, nil
	}
	// Write to a unique sibling and rename at the end: concurrent workers can
	// materialize the same window without ever exposing a half-written file.
	file, err := os.CreateTemp(filepath.Dir(dest), ".velox-sparse-*.tmp")
	if err != nil {
		return Stats{}, err
	}
	tmpPath := file.Name()
	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(tmpPath)
	}
	if err := file.Truncate(reader.size); err != nil {
		cleanup()
		return Stats{}, err
	}
	if err := forEachSparseChunk(reader.ctx, ranges, func(offset, length int64) error {
		buffer := make([]byte, length)
		n, err := reader.readAt(offset, buffer)
		if err != nil {
			return err
		}
		if _, err := file.WriteAt(buffer[:n], offset); err != nil {
			return err
		}
		return nil
	}); err != nil {
		cleanup()
		return Stats{}, err
	}
	if err := file.Sync(); err != nil {
		cleanup()
		return Stats{}, err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return Stats{}, err
	}
	if err := os.Rename(tmpPath, dest); err != nil {
		_ = os.Remove(tmpPath)
		return Stats{}, err
	}
	return Stats{DownloadedBytes: reader.downloaded.Load(), RangeCount: len(ranges)}, nil
}

// forEachSparseChunk walks the merged ranges in 8 MiB windows with a bounded
// worker pool. The windows are disjoint by construction (mergeRanges), so
// concurrent WriteAt calls cannot overlap and no ordering is required.
func forEachSparseChunk(ctx context.Context, ranges []byteRange, fn func(offset, length int64) error) error {
	type chunk struct {
		offset int64
		length int64
	}
	workers := sparseFetchConcurrency
	if workers < 1 {
		workers = 1
	}
	jobs := make(chan chunk)
	errCh := make(chan error, 1)
	stop := make(chan struct{})
	var stopOnce sync.Once
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				if err := fn(job.offset, job.length); err != nil {
					select {
					case errCh <- err:
					default:
					}
					stopOnce.Do(func() { close(stop) })
					return
				}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, current := range ranges {
			for offset := current.start; offset < current.end; {
				length := int64(rangeChunkBytes)
				if offset+length > current.end {
					length = current.end - offset
				}
				select {
				case jobs <- chunk{offset: offset, length: length}:
				case <-ctx.Done():
					return
				case <-stop:
					return
				}
				offset += length
			}
		}
	}()
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}
