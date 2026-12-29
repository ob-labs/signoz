package aivision

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLargeNativeDetailMatchesDecoder(t *testing.T) {
	pad := strings.Repeat("x", 1<<20)
	prefix := `{"text":"` + pad + `",`
	for i, s := range []string{
		prefix + `"nested":[9223372036854775807,-1.2300e+12,null,{},[],true,"中文\\\n"]}`,
		prefix + `"key":"1","key":2}`,
		prefix + `"dense":[` + strings.Repeat("9223372036854775807,", 5000) + `0]}`,
		prefix + `"escaped":"\ud800"}`, prefix + `"bad":"` + "\xff" + `"}`,
		prefix + `"tail":false} {}`, prefix, `["` + pad + `"]`, "null",
	} {
		want, valid := decodeNativeJSON(s)
		got, ok := decodeLargeNativeJSON(s)
		require.Equal(t, valid, ok, i)
		require.Equal(t, want, got, i)
	}
}
