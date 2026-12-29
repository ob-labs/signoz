package ingest

import (
	"crypto/sha256"
	"errors"
	"unicode/utf8"
)

const (
	shadowChunkBytes   = 64 << 10
	shadowRangeDefault = 128 << 10
	shadowRangeMax     = 256 << 10
)

type shadowChunk struct {
	ordinal int64
	data    []byte
	digest  [sha256.Size]byte
}

// readShadowRange reads an exact original text range. The caller binds total
// and fetch to the same authorized component and revision. Ordinals passed to
// fetch are inclusive. A successful next is strictly greater than offset.
func readShadowRange(total, offset int64, limit int, fetch func(first, last int64) ([]shadowChunk, error)) ([]byte, int64, error) {
	if total <= 0 || offset < 0 || offset >= total || limit < 0 || limit > shadowRangeMax {
		return nil, 0, errors.New("invalid shadow content range")
	}
	if limit == 0 {
		limit = shadowRangeDefault
	}
	// Bound by the remaining bytes before adding to an untrusted offset.
	// Three bytes of lookahead suffice to finish any UTF-8 code point.
	want := min(total-offset, int64(limit))
	window := min(total-offset, want+utf8.UTFMax-1)
	first, last := offset/shadowChunkBytes, (offset+want-1)/shadowChunkBytes
	page := make([]byte, 0, window)
	appendChunks := func(from, to int64) error {
		chunks, err := fetch(from, to)
		if err != nil {
			return err
		}
		if int64(len(chunks)) != to-from+1 {
			return errors.New("unexpected shadow content chunk count")
		}
		for i, chunk := range chunks {
			ordinal := from + int64(i)
			start := ordinal * shadowChunkBytes
			size := min(total-start, int64(shadowChunkBytes))
			if chunk.ordinal != ordinal || int64(len(chunk.data)) != size || sha256.Sum256(chunk.data) != chunk.digest {
				return errors.New("invalid shadow content chunk")
			}
			lo := max(offset-start, 0)
			hi := min(offset+window-start, size)
			page = append(page, chunk.data[lo:hi]...)
		}
		return nil
	}
	if err := appendChunks(first, last); err != nil {
		return nil, 0, err
	}
	// An aligned ASCII page needs exactly two chunks. Fetch another
	// chunk only when the final code point actually straddles the boundary.
	start := want - 1
	for start > 0 && want-start < utf8.UTFMax && !utf8.RuneStart(page[start]) {
		start--
	}
	if int64(len(page)) < window && !utf8.FullRune(page[start:]) {
		if err := appendChunks(last+1, last+1); err != nil {
			return nil, 0, err
		}
	}
	_, width := utf8.DecodeRune(page[start:])
	end := max(want, start+int64(width))
	page = page[:end:end]
	if !utf8.Valid(page) {
		return nil, 0, errors.New("invalid UTF-8 shadow content range")
	}
	return page, offset + end, nil
}
