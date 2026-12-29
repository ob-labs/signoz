package aivision

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBodyDatedDecodeMatchesNative(t *testing.T) {
	const prefix = `{"attributes":`
	attrs := `{"big":"` + strings.Repeat("中", bodyTrialThreshold/3+1) + `","n":9223372036854775807,"flag":true,"nothing":null}`
	const tail = `,"end_time_unix_nano":1797078057036000000`
	nested := attrs[:len(attrs)-1] + `,"list":[{"entry":"a"}]}`
	deep := attrs[:len(attrs)-1] + `,"a":` + strings.Repeat("[", 9999) + "0" + strings.Repeat("]", 9999) + `,"a":0}`
	for _, tc := range []struct{ name, attrs, body string }{
		{"deep duplicate", deep, prefix + deep + tail + "}"},
		{"shared", attrs, prefix + attrs + tail + "}"},
		{"nested", nested, prefix + nested + tail + "}"},
		{"mismatch", attrs, prefix + strings.Replace(attrs, "true", "null", 1) + tail + "}"},
		{"duplicate", attrs, prefix + attrs + tail + `,"\u0061ttributes":null}`},
		{"malformed", attrs, prefix + attrs + tail + ",}"},
		{"trailing", attrs, prefix + attrs + tail + "} true"},
		{"comma", attrs, prefix + attrs + ",}"},
		{"small", `{"a":1}`, prefix + `{"a":2}` + tail + "}"},
		{"bad attrs", attrs + "x", prefix + attrs + "x" + tail + "}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := func() map[string]any {
				return map[string]any{"attributes": tc.attrs, "payload": tc.body, "events": "[]", "links": "[]", "resource_attributes": `{"v":1}`}
			}
			got, want := row(), row()
			decodeNativeColumns(want)
			decodeDatedSpan(got)
			require.Equal(t, want, got)
			if tc.name == "shared" || tc.name == "nested" {
				outer := got["attributes"].(map[string]any)
				inner := got["payload"].(map[string]any)["attributes"].(map[string]any)
				delete(outer, "n")
				require.Equal(t, json.Number("9223372036854775807"), inner["n"])
				if tc.name == "nested" {
					outer["list"].([]any)[0].(map[string]any)["entry"] = "changed"
					require.Equal(t, "a", inner["list"].([]any)[0].(map[string]any)["entry"])
				}
			}
		})
	}
}
