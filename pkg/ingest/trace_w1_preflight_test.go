package ingest

import (
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func w1TestMessage(field protowire.Number, payload []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, field, protowire.BytesType), payload)
}

func w1TestSpan(payload []byte) []byte {
	return w1TestMessage(1, w1TestMessage(2, w1TestMessage(2, payload)))
}

func w1TestJSONArray(count int, item string) string {
	return "[" + strings.TrimSuffix(strings.Repeat(item+",", count), ",") + "]"
}

func TestW1EnvelopeRepeatedFieldLimits(t *testing.T) {
	type wrap struct {
		field protowire.Number
		name  string
	}
	for _, tc := range []struct {
		name  string
		path  []wrap
		limit int
	}{
		{"resources", []wrap{{1, "resource_spans"}}, 128},
		{"scopes", []wrap{{1, "resourceSpans"}, {2, "scope_spans"}}, 256},
		{"spans", []wrap{{1, "resourceSpans"}, {2, "scopeSpans"}, {2, "spans"}}, 2048},
		{"attributes", []wrap{{1, "resourceSpans"}, {2, "scopeSpans"}, {2, "spans"}, {9, "attributes"}}, 32768},
		{"events", []wrap{{1, "resourceSpans"}, {2, "scopeSpans"}, {2, "spans"}, {11, "events"}}, 8192},
		{"links", []wrap{{1, "resourceSpans"}, {2, "scopeSpans"}, {2, "spans"}, {13, "links"}}, 8192},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, extra := range []int{0, 1} {
				last := tc.path[len(tc.path)-1]
				wire := []byte(strings.Repeat(string(w1TestMessage(last.field, nil)), tc.limit+extra))
				body := `{"` + last.name + `":` + w1TestJSONArray(tc.limit+extra, "{}") + "}"
				for i := len(tc.path) - 2; i >= 0; i-- {
					wire = w1TestMessage(tc.path[i].field, wire)
					body = `{"` + tc.path[i].name + `":[` + body + "]}"
				}
				for _, jsonEncoding := range []bool{false, true} {
					input := wire
					if jsonEncoding {
						input = []byte(body)
					}
					err := preflightW1TraceEnvelope(input, jsonEncoding)
					if extra == 0 && err != nil || extra == 1 && !errors.Is(err, errW1EnvelopeCapacity) {
						t.Fatalf("json=%t, count=%d: %v", jsonEncoding, tc.limit+extra, err)
					}
				}
			}
		})
	}
}

func TestW1EnvelopeAnyValueLimits(t *testing.T) {
	jsonSpan := func(attr string) []byte {
		return []byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"attributes":[{"key":"k","value":` + attr + `}]}]}]}]}`)
	}
	for _, extra := range []int{0, 1} {
		wire := []byte(nil)
		value := "{}"
		for i := 1; i < 32+extra; i++ {
			wire = w1TestMessage(5, w1TestMessage(1, wire))
			value = `{"array_value":{"values":[` + value + `]}}`
		}
		// One outer AnyValue and its array container also count as nodes.
		children := 65536 - 2 + extra
		wideWire := w1TestMessage(5, []byte(strings.Repeat(string(w1TestMessage(1, nil)), children)))
		wideJSON := `{"arrayValue":{"values":` + w1TestJSONArray(children, "{}") + `}}`
		for _, tc := range []struct {
			body []byte
			json bool
		}{
			{w1TestSpan(w1TestMessage(9, w1TestMessage(2, wire))), false},
			{jsonSpan(value), true},
			{w1TestSpan(w1TestMessage(9, w1TestMessage(2, wideWire))), false},
			{jsonSpan(wideJSON), true},
		} {
			err := preflightW1TraceEnvelope(tc.body, tc.json)
			if extra == 0 && err != nil || extra == 1 && !errors.Is(err, errW1EnvelopeCapacity) {
				t.Fatalf("json=%t, extra=%d: %v", tc.json, extra, err)
			}
		}
	}
}

func TestW1EnvelopeWorkAndMalformedInput(t *testing.T) {
	for _, extra := range []int{0, 1} {
		// Unknown protobuf fields and unknown JSON members still consume work.
		unknown := protowire.AppendVarint(protowire.AppendTag(nil, 16, protowire.VarintType), 0)
		wire := []byte(strings.Repeat(string(unknown), 262144+extra))
		body := []byte(`{"ignored":` + w1TestJSONArray(262144-5+extra, "0") + "}")
		for _, jsonEncoding := range []bool{false, true} {
			input := wire
			if jsonEncoding {
				input = body
			}
			err := preflightW1TraceEnvelope(input, jsonEncoding)
			if extra == 0 && err != nil || extra == 1 && !errors.Is(err, errW1EnvelopeCapacity) {
				t.Fatalf("json=%t, extra=%d: %v", jsonEncoding, extra, err)
			}
		}
	}
	for _, body := range [][]byte{[]byte(`{} {}`), []byte(`{"resourceSpans":[`), []byte(`{"scopeSpans":[}`)} {
		if err := preflightW1TraceEnvelope(body, true); err == nil || errors.Is(err, errW1EnvelopeCapacity) {
			t.Fatalf("malformed JSON: %v", err)
		}
	}
	for _, body := range [][]byte{{0x0a, 0x02, 0x01}, {0x0b, 0x0c}, {0x08, 0x01}} {
		if err := preflightW1TraceEnvelope(body, false); err == nil || errors.Is(err, errW1EnvelopeCapacity) {
			t.Fatalf("malformed protobuf: %v", err)
		}
	}
}
