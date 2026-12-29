package ingest

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"math"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func shadowRangeFixture(raw []byte) []shadowChunk {
	var chunks []shadowChunk
	for len(raw) > 0 {
		n := min(len(raw), shadowChunkBytes)
		part := raw[:n:n]
		chunks = append(chunks, shadowChunk{ordinal: int64(len(chunks)), data: part, digest: sha256.Sum256(part)})
		raw = raw[n:]
	}
	return chunks
}

func TestReadShadowRangeReassemblesExactOriginal(t *testing.T) {
	// The emoji straddles both a storage boundary and the first page end.
	raw := bytes.Repeat([]byte{'a'}, shadowRangeDefault-1)
	raw = append(raw, []byte("😀中文\x00e\u0301")...)
	raw = append(raw, bytes.Repeat([]byte("€"), shadowRangeMax)...)
	chunks := shadowRangeFixture(raw)
	total := int64(len(raw))
	var assembled []byte
	for offset := int64(0); offset < total; {
		limit := shadowRangeMax
		if offset == 0 {
			limit = 0
		}
		page, next, err := readShadowRange(total, offset, limit, func(first, last int64) ([]shadowChunk, error) {
			require.GreaterOrEqual(t, first, offset/shadowChunkBytes)
			require.LessOrEqual(t, last-first+1, int64(6))
			return chunks[first : last+1], nil
		})
		require.NoError(t, err)
		if offset == 0 {
			require.EqualValues(t, shadowRangeDefault+3, next)
		}
		require.Greater(t, next, offset)
		require.LessOrEqual(t, next, total)
		require.LessOrEqual(t, len(page), shadowRangeMax+3)
		require.True(t, utf8.Valid(page))
		require.Equal(t, raw[offset:next], page)
		assembled = append(assembled, page...)
		offset = next
	}
	require.Equal(t, raw, assembled)
}

func TestReadShadowRangeUTF8(t *testing.T) {
	for _, tc := range []struct {
		raw    string
		offset int64
		limit  int
		want   string
	}{
		{"a😀b", 1, 1, "😀"},
		{"a😀b", 1, 4, "😀"},
		{"a😀b", 5, 2, "b"},
		{"abc中", 0, 3, "abc"},
		{"中", 0, 0, "中"},
		{"a😀b", 2, 1, ""},
		{"\xff", 0, 1, ""},
		{"\xc0\x80", 0, 1, ""},
		{"\xf0\x9f\x98", 0, 1, ""},
		{"a\x80b", 0, 2, ""},
	} {
		data, next, err := readShadowRange(int64(len(tc.raw)), tc.offset, tc.limit, func(_, _ int64) ([]shadowChunk, error) { return shadowRangeFixture([]byte(tc.raw)), nil })
		if tc.want == "" {
			require.Error(t, err)
			require.Nil(t, data)
			require.Zero(t, next)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.want, string(data))
		require.Equal(t, tc.offset+int64(len(tc.want)), next)
	}
}

func TestReadShadowRangeInvalidRequests(t *testing.T) {
	for _, tc := range []struct {
		total, offset int64
		limit         int
	}{
		{0, 0, 1}, {-1, 0, 1}, {1, -1, 1}, {1, 1, 1}, {1, 2, 1}, {1, 0, -1}, {2, 1, shadowRangeMax + 1}, {math.MaxInt64, math.MaxInt64 - 1, math.MaxInt},
	} {
		_, _, err := readShadowRange(tc.total, tc.offset, tc.limit, func(_, _ int64) ([]shadowChunk, error) { t.Fatal("invalid request reached storage"); return nil, nil })
		require.Error(t, err)
	}
	// The last chunk is short by one byte. No intermediate sum may wrap.
	const total int64 = math.MaxInt64
	data, next, err := readShadowRange(total, total-1, shadowRangeMax, func(first, last int64) ([]shadowChunk, error) {
		require.Equal(t, (total-1)/shadowChunkBytes, first)
		require.Equal(t, first, last)
		chunk := bytes.Repeat([]byte{'b'}, shadowChunkBytes-1)
		return []shadowChunk{{ordinal: first, data: chunk, digest: sha256.Sum256(chunk)}}, nil
	})
	require.NoError(t, err)
	require.Equal(t, []byte{'b'}, data)
	require.Equal(t, total, next)
}

func TestReadShadowRangeDetectsCorruption(t *testing.T) {
	raw := bytes.Repeat([]byte{'z'}, shadowChunkBytes+17)
	chunks := shadowRangeFixture(raw)
	shortened := shadowRangeFixture(raw[:len(raw)-1])
	overlong := shadowRangeFixture(append(bytes.Clone(raw), 'z'))
	broken := chunks[1]
	broken.digest[0] ^= 1
	for name, bad := range map[string][]shadowChunk{
		"empty":       nil,
		"missing":     chunks[:1],
		"extra":       {chunks[0], chunks[1], chunks[1]},
		"reordered":   {chunks[1], chunks[0]},
		"duplicate":   {chunks[0], chunks[0]},
		"short final": shortened,
		"long final":  overlong,
		"bad hash":    {chunks[0], broken},
	} {
		t.Run(name, func(t *testing.T) {
			data, next, err := readShadowRange(int64(len(raw)), 0, 0, func(_, _ int64) ([]shadowChunk, error) { return bad, nil })
			require.Error(t, err)
			require.Nil(t, data)
			require.Zero(t, next)
		})
	}
	failure := errors.New("storage unavailable")
	data, _, err := readShadowRange(1, 0, 1, func(_, _ int64) ([]shadowChunk, error) { return nil, failure })
	require.ErrorIs(t, err, failure)
	require.Nil(t, data)
}

func TestReadShadowRangeOnlyFetchesNecessaryChunks(t *testing.T) {
	for _, tail := range []string{"abcd", "😀"} {
		raw := append(bytes.Repeat([]byte{'x'}, shadowRangeDefault-1), tail...)
		chunks := shadowRangeFixture(raw)
		var ranges [][2]int64
		data, _, err := readShadowRange(int64(len(raw)), 0, 0, func(first, last int64) ([]shadowChunk, error) {
			ranges = append(ranges, [2]int64{first, last})
			return chunks[first : last+1], nil
		})
		require.NoError(t, err)
		if tail == "abcd" {
			require.Equal(t, [][2]int64{{0, 1}}, ranges)
			require.Equal(t, raw[:shadowRangeDefault], data)
		} else {
			require.Equal(t, [][2]int64{{0, 1}, {2, 2}}, ranges)
			require.Equal(t, raw, data)
		}
	}
}
