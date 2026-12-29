package ingest

const (
	attrPrefix = `{"attributes":`
	attrNext   = `,"end_time_unix_nano":`
)

// attrWindow returns the zero-based offset of the exact stored attributes
// bytes in mapSpanRow's payload. The caller hashes the original column and
// the equally sized candidate after attrPrefix in the same row snapshot.
// Any unproven overlap leaves the two fields independent.
func attrWindow(payloadPrefix, afterAttr []byte, attrBytes, payloadBytes int64, attrDigest, candidateDigest [32]byte) (offset int64, shared bool) {
	// Reserve the shortest possible timestamp and closing brace ("0}").
	// Subtract only after checking the bound to avoid signed overflow.
	const overhead = int64(len(attrPrefix) + len(attrNext) + 2)
	if attrBytes <= 0 || payloadBytes < overhead || attrBytes > payloadBytes-overhead {
		return 0, false
	}
	if string(payloadPrefix) != attrPrefix || string(afterAttr) != attrNext ||
		attrDigest == ([32]byte{}) || attrDigest != candidateDigest {
		return 0, false
	}
	return int64(len(attrPrefix)), true
}
