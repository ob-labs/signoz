package ingest

import (
	"bytes"
	"crypto/sha256"
	"math"
	"testing"
)

func TestAttrWindowMapper(t *testing.T) {
	traces := newTestTraces()
	span := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	span.Attributes().PutStr("message", "中文😀\n\x00\"\\<>&"+attrNext)
	rows, err := buildSpanRows(traces, "org")
	if err != nil {
		t.Fatal(err)
	}
	attr, payload := []byte(rows[0][22].(string)), []byte(rows[0][25].(string))
	start := len(attrPrefix)
	end := start + len(attr)
	if end+len(attrNext) > len(payload) {
		t.Fatal("mapped payload missing attributes or next field")
	}
	offset, shared := attrWindow(payload[:start], payload[end:end+len(attrNext)], int64(len(attr)), int64(len(payload)), sha256.Sum256(attr), sha256.Sum256(payload[start:end]))
	if !shared || offset != int64(start) || !bytes.Equal(payload[offset:end], attr) {
		t.Fatalf("mapped attributes did not round trip at offset %d, shared %t", offset, shared)
	}
}

func TestAttrWindowRejectsUnprovenOverlap(t *testing.T) {
	attr := `{"k":"A"}`
	digest := sha256.Sum256([]byte(attr))
	size := int64(len(attr))
	total := int64(len(attrPrefix + attr + attrNext + "0}"))
	for _, tc := range []struct {
		name                    string
		prefix, next            string
		attrBytes, payloadBytes int64
		original, candidate     [32]byte
	}{
		{"first key changed", `{"end_time_unix_nano":`, attrNext, size, total, digest, digest},
		{"next key changed", attrPrefix, `,"events":`, size, total, digest, digest},
		{"extra whitespace", attrPrefix + " ", attrNext, size, total + 1, digest, digest},
		{"extra suffix", attrPrefix, attrNext + "0", size, total, digest, digest},
		{"missing prefix", "", attrNext, size, total, digest, digest},
		{"truncated suffix", attrPrefix, attrNext[:len(attrNext)-1], size, total, digest, digest},
		{"same length different bytes", attrPrefix, attrNext, size, total, digest, sha256.Sum256([]byte(`{"k":"a"}`))},
		{"absent digests", attrPrefix, attrNext, size, total, [32]byte{}, [32]byte{}},
		{"empty", attrPrefix, attrNext, 0, total, digest, digest},
		{"negative", attrPrefix, attrNext, -1, total, digest, digest},
		{"truncated payload", attrPrefix, attrNext, size, total - 1, digest, digest},
		{"overflow", attrPrefix, attrNext, math.MaxInt64, math.MaxInt64, digest, digest},
		{"underflow", attrPrefix, attrNext, size, math.MinInt64, digest, digest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offset, shared := attrWindow([]byte(tc.prefix), []byte(tc.next), tc.attrBytes, tc.payloadBytes, tc.original, tc.candidate)
			if shared || offset != 0 {
				t.Fatalf("unexpected shared offset %d, shared %t", offset, shared)
			}
		})
	}
}
