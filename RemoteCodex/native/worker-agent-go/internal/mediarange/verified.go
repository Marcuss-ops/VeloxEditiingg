package mediarange

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"

	"velox-shared/contract"
)

// Every parsed metadata byte and every returned sample byte is read through
// this verifier. Disk caching bounds RAM and avoids re-fetching metadata blocks.
func (r *rangeReader) readAt(offset int64, buf []byte) (int, error) {
	if r.integrity == nil {
		return r.readRemoteAt(offset, buf)
	}
	if len(buf) == 0 {
		return 0, nil
	}
	if offset < 0 || offset >= r.size {
		return 0, io.EOF
	}
	want := int64(len(buf))
	if want > r.size-offset {
		want = r.size - offset
	}
	if err := r.ensureVerifiedRange(offset, want); err != nil {
		return 0, err
	}
	n, err := r.chunkFile.ReadAt(buf[:want], offset)
	if int64(n) == want && err == io.EOF {
		err = nil
	}
	return n, err
}

// ensureVerifiedRange fetches and authenticates any missing source blocks,
// without reading bytes back from the staging file when the caller only needs
// to make sure the sparse output is complete.
func (r *rangeReader) ensureVerifiedRange(offset, length int64) error {
	if r.integrity == nil || length <= 0 {
		return nil
	}
	first, last := offset/contract.VideoSourceChunkSize,
		(offset+length-1)/contract.VideoSourceChunkSize
	for chunk := first; chunk <= last; chunk++ {
		word, bit := uint64(chunk)/64, uint64(chunk)%64
		r.verifyMu.Lock()
		verified := r.verified[word]&(uint64(1)<<bit) != 0
		r.verifyMu.Unlock()
		if verified {
			continue
		}
		start := chunk * contract.VideoSourceChunkSize
		size := contract.VideoSourceChunkSize
		if size > r.size-start {
			size = r.size - start
		}
		// Per-call buffer: the parallel sparse worker pool calls this
		// method concurrently, so a shared block buffer would let two
		// chunks overwrite each other before their digests are checked.
		data := make([]byte, size)
		n, err := r.readRemoteAt(start, data)
		if err != nil {
			return err
		}
		if int64(n) != size {
			return io.ErrUnexpectedEOF
		}
		digest := sha256.Sum256(data)
		var encoded [sha256.Size * 2]byte
		hex.Encode(encoded[:], digest[:])
		expected := r.integrity.SHA256[chunk]
		matches := true
		for i, b := range encoded {
			if b != expected[i] {
				matches = false
				break
			}
		}
		if !matches {
			return fmt.Errorf("mediarange: block %d SHA-256 does not match source certificate", chunk)
		}
		r.verifyMu.Lock()
		// A peer worker may have verified and installed the same block
		// while this one was fetching it; install once, never twice.
		if r.verified[word]&(uint64(1)<<bit) == 0 {
			if _, err := r.chunkFile.WriteAt(data, start); err != nil {
				r.verifyMu.Unlock()
				return err
			}
			r.verified[word] |= uint64(1) << bit
		}
		r.verifyMu.Unlock()
	}
	return nil
}

func (r *rangeReader) enableIntegrity(proof *contract.VideoSourceChunksV1, directory string) (func(), error) {
	if proof == nil {
		return func() {}, nil
	}
	if err := proof.Validate(r.size); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(directory, 0750); err != nil {
		return nil, err
	}
	// Authenticated blocks are written directly to the final sparse staging
	// file. The file remains private until every requested range has passed
	// block verification and the atomic rename succeeds.
	cache, err := os.CreateTemp(directory, ".velox-sparse-verified-*")
	if err != nil {
		return nil, err
	}
	if err := cache.Truncate(r.size); err != nil {
		_ = cache.Close()
		_ = os.Remove(cache.Name())
		return nil, err
	}
	r.integrity = proof
	r.chunkFile = cache
	return func() { cache.Close(); os.Remove(cache.Name()) }, nil
}
