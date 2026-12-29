package aivision

import (
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/bytedance/sonic"
)

// Decoding directly from a string avoids the streaming decoder's growing
// input buffer for large TEXT fields. Keep the same number representation
// and copy decoded strings. Leave unusually large or structurally dense
// input on the existing path to bound the extra decoder scratch space.
var largeTraceJSON = sonic.Config{UseNumber: true, CopyString: true, ValidateString: true}.Froze()

func decodeLargeNativeJSON(text string) (any, bool) {
	// Let the original decoder handle replacement characters, surrogate
	// pairs, invalid syntax and trailing input with exactly its usual rules.
	if len(text) >= 1<<20 && len(text) <= 16<<20 &&
		strings.Count(text, ",") <= 4096 && utf8.ValidString(text) &&
		!strings.Contains(text, `\u`) && json.Valid([]byte(text)) {
		var v any
		if largeTraceJSON.UnmarshalFromString(text, &v) == nil {
			return v, true
		}
	}
	return decodeNativeJSON(text)
}
