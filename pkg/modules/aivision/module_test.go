package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	cmock "github.com/SigNoz/clickhouse-go-mock"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/stretchr/testify/require"
)

type nativeJSONTestStore struct {
	telemetrystore.TelemetryStore
	rows       telemetrystore.Rows
	checkQuery func(string, []any)
	selectRows func(string, []any) telemetrystore.Rows
}

func (s nativeJSONTestStore) QueryContext(_ context.Context, query string, args ...any) (telemetrystore.Rows, error) {
	if s.checkQuery != nil {
		s.checkQuery(query, args)
	}
	if s.selectRows != nil {
		return s.selectRows(query, args), nil
	}
	return s.rows, nil
}

func TestTraceOutlineReadsBoundedMetadataAndKeepsTheParentAndScope(t *testing.T) {
	columns := []cmock.ColumnType{
		{Name: "trace_id", Type: "String"}, {Name: "span_id", Type: "String"},
		{Name: "parent_span_id", Type: "String"}, {Name: "resource_attributes", Type: "String"},
		{Name: "attributes", Type: "String"}, {Name: "preview_source_bytes", Type: "Int64"},
		{Name: "outline_trace_update_keys", Type: "String"},
	}
	rows := telemetrystore.AdaptClickHouseRows(telemetrystore.WrapRows(cmock.NewRows(columns, [][]any{
		{"trace-a", "span-a", "parent-a", `{"aivision.space.id":"space-a","aivision.agent.id":"agent-a"}`,
			`{"langfuse.internal.is_app_root":"true","langfuse.observation.level":"ERROR","langfuse.observation.status_message":"Tool failed","langfuse.observation.usage_details":"{\"input\":1}","langfuse.observation.cost_details":"{\"total\":0.1}","aivision.billing.mode":"subscription","gen_ai.request.model":null,"gen_ai.user.id":null,"langfuse.user.id":null,"langfuse.trace.tags":["probe-tag"]}`,
			int64(maxTracePreviewSourceBytes), "gen_ai.user.id langfuse.trace.tags"},
	})), nil)
	store := oceanBaseStore{
		cfg: config{TablePrefix: "test", MaxLimit: 10000},
		telemetryStore: nativeJSONTestStore{rows: rows, checkQuery: func(query string, args []any) {
			projection, _, found := strings.Cut(query, "\n\tFROM")
			require.True(t, found)
			require.Contains(t, projection, "parent_span_id")
			require.Contains(t, projection, "langfuse.internal.is_app_root")
			for _, key := range []string{"gen_ai.user.id", "langfuse.user.id", "user.id", "langfuse.trace.tags"} {
				require.Contains(t, projection, "'"+key+"'")
			}
			require.Contains(t, projection, "langfuse.observation.level")
			require.Contains(t, projection, "langfuse.observation.status_message")
			require.Contains(t, projection, "langfuse.observation.usage_details")
			require.Contains(t, projection, "langfuse.observation.cost_details")
			require.Contains(t, projection, "aivision.normalization.sources")
			require.Contains(t, projection, "aivision.billing.mode")
			require.Contains(t, projection, "agentic.usage.input_tokens.missing")
			require.Contains(t, projection, "llm.token_count.prompt_details.cache_read")
			require.Contains(t, projection, "gen_ai.usage.input_cached_tokens")
			require.Contains(t, projection, "IN ('OBJECT','STRING')")
			require.Contains(t, projection, "<= 4096")
			require.NotContains(t, projection, "JSON_EXTRACT")
			require.Contains(t, projection, nativeSpanSourceBytesSQL()+" AS preview_source_bytes")
			require.NotContains(t, projection, " AS payload")
			require.NotContains(t, projection, "observation.input")
			require.Equal(t, 4, strings.Count(query, "JSON_TABLE("))
			require.Contains(t, query, "JSON_MERGE_PATCH")
			require.Contains(t, query, "LIMIT 10001")
			require.Contains(t, args, "space-a")
			require.Contains(t, args, "agent-a")
			require.Contains(t, args, "trace-a")
		}},
	}
	result, err := store.getTraceDetail(context.Background(), "org-a", "trace-a", nativeListParams{
		From: 1790812800000, To: 1790816400000, SpaceID: "space-a", TraceOutline: true,
		Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: "agent-a"}},
	})
	require.NoError(t, err)
	require.Equal(t, "outline", result.View)
	require.True(t, result.FullPreviewAvailable)
	require.NotContains(t, result.Spans[0], "preview_source_bytes")
	require.NotContains(t, result.Spans[0], "outline_trace_update_keys")
	require.Equal(t, "trace-a", result.TraceID)
	require.Len(t, result.Spans, 1)
	require.Equal(t, "parent-a", result.Spans[0]["parent_span_id"])
	require.Equal(t, map[string]any{"aivision.space.id": "space-a", "aivision.agent.id": "agent-a"}, result.Spans[0]["resource"])
	attrs := result.Spans[0]["attributes"].(map[string]any)
	require.Contains(t, attrs, "gen_ai.user.id")
	require.Nil(t, attrs["gen_ai.user.id"])
	require.NotContains(t, attrs, "langfuse.user.id")
	require.Equal(t, []any{"probe-tag"}, attrs["langfuse.trace.tags"])
	require.Equal(t, "ERROR", attrs["langfuse.observation.level"])
	require.Equal(t, "Tool failed", attrs["langfuse.observation.status_message"])
	require.Equal(t, `{"input":1}`, attrs["langfuse.observation.usage_details"])
	require.Equal(t, `{"total":0.1}`, attrs["langfuse.observation.cost_details"])
	require.Equal(t, "subscription", attrs["aivision.billing.mode"])
	require.NotContains(t, attrs, "gen_ai.request.model")
}

func TestTraceOutlineRequiresBothPreviewLimits(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sizes     []int64
		available bool
	}{
		{"exact aggregate byte limit", []int64{maxTracePreviewSourceBytes - 1, 1}, true},
		{"aggregate one byte over", []int64{maxTracePreviewSourceBytes, 1}, false},
		{"too many rows", make([]int64, maxTracePreviewSpans+1), false},
		{"one oversized span", []int64{sourcePageSpanByteLimit, sourcePageSpanByteLimit + 1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := make([][]any, len(tc.sizes))
			for i, size := range tc.sizes {
				values[i] = []any{size}
			}
			rows := telemetrystore.AdaptClickHouseRows(telemetrystore.WrapRows(cmock.NewRows(
				[]cmock.ColumnType{{Name: "preview_source_bytes", Type: "Int64"}}, values,
			)), nil)
			store := oceanBaseStore{cfg: config{TablePrefix: "test", MaxLimit: 10000}, telemetryStore: nativeJSONTestStore{rows: rows}}
			result, err := store.getTraceDetail(context.Background(), "org", "trace", nativeListParams{From: 1, To: 2, SpaceID: "space", TraceOutline: true})
			require.NoError(t, err)
			require.Equal(t, tc.available, result.FullPreviewAvailable)
			for i, span := range result.Spans {
				require.NotContains(t, span, "preview_source_bytes")
				if tc.sizes[i] > sourcePageSpanByteLimit {
					require.Equal(t, "span_payload_limit", span["contentUnavailableReason"])
				} else {
					require.NotContains(t, span, "contentUnavailableReason")
				}
			}
		})
	}
}

type outlineReadCounter struct {
	telemetrystore.Rows
	read int
}

func (r *outlineReadCounter) Scan(values ...any) error {
	r.read++
	return r.Rows.Scan(values...)
}

func TestTraceOutlineBoundsCompactTracesByRowsAndEncodedBytes(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		spans, configured, width int
		wantSuccess              bool
	}{
		{"compact 4097", 4097, 10000, 0, true},
		{"exact default ceiling", 10000, 10000, 0, true},
		{"ceiling with larger storage setting", 10001, 20000, 0, false},
		{"lower storage setting", 257, 256, 0, false},
		{"wide projected metadata", 5000, 10000, 8192, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := make([][]any, tc.spans)
			name := strings.Repeat("x", tc.width)
			for i := range values {
				values[i] = []any{fmt.Sprintf("%016x", i+1), name, int64(0)}
			}
			rows := &outlineReadCounter{Rows: telemetrystore.AdaptClickHouseRows(telemetrystore.WrapRows(cmock.NewRows(
				[]cmock.ColumnType{{Name: "span_id", Type: "String"}, {Name: "name", Type: "String"}, {Name: "preview_source_bytes", Type: "Int64"}},
				values,
			)), nil)}
			store := oceanBaseStore{cfg: config{TablePrefix: "test", MaxLimit: tc.configured}, telemetryStore: nativeJSONTestStore{
				rows: rows, checkQuery: func(query string, _ []any) {
					require.Contains(t, query, fmt.Sprintf("LIMIT %d", min(tc.configured, maxTraceOutlineSpans)+1))
				},
			}}
			result, err := store.getTraceDetail(context.Background(), "org", "trace", nativeListParams{
				From: 1, To: 2, SpaceID: "space", TraceOutline: true,
			})
			if tc.wantSuccess {
				require.NoError(t, err)
				require.Len(t, result.Spans, tc.spans)
				require.Equal(t, fmt.Sprintf("%016x", tc.spans), result.Spans[tc.spans-1]["span_id"])
				require.False(t, result.FullPreviewAvailable)
				return
			}
			require.ErrorIs(t, err, errTraceWindowPayloadBudget)
			require.Empty(t, result.Spans)
			if tc.width > 0 {
				require.Less(t, rows.read, tc.spans, "stop scanning as soon as the wire budget is exhausted")
			}
		})
	}
}

func TestTracePreviewOverBudgetReturnsOnlyScopedGate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int64
		want  error
	}{
		{"one giant span", 1, errTraceWindowPayloadBudget},
		{"over span limit", maxTracePreviewSpans + 1, errTraceWindowPayloadBudget},
		{"empty", 0, errNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			store := oceanBaseStore{cfg: config{TablePrefix: "test", MaxLimit: 10000},
				telemetryStore: nativeJSONTestStore{selectRows: func(query string, args []any) telemetrystore.Rows {
					reads++
					scope := []any{"org", int64(1000000), int64(2000000), "user", "space", "product", "trace", "agent"}
					if reads == 1 {
						require.Contains(t, query, "COUNT(*) AS preview_count")
						require.Contains(t, query, "SUM("+nativeSpanSourceBytesSQL()+") AS preview_bytes")
						require.Contains(t, query, "preview_count <= 128 AND preview_bytes <= 262144")
						require.Equal(t, append(scope, scope...), args)
						return telemetrystore.AdaptClickHouseRows(telemetrystore.WrapRows(cmock.NewRows(
							[]cmock.ColumnType{{Name: "preview_count", Type: "Int64"}}, nil,
						)), nil)
					}
					require.Equal(t, 2, reads)
					require.Contains(t, query, "COUNT(*) AS span_count")
					require.NotContains(t, query, "payload")
					require.Equal(t, scope, args)
					return telemetrystore.AdaptClickHouseRows(telemetrystore.WrapRows(cmock.NewRows(
						[]cmock.ColumnType{{Name: "span_count", Type: "Int64"}}, [][]any{{tc.count}},
					)), nil)
				}},
			}
			_, err := store.getTraceDetail(context.Background(), "org", "trace", nativeListParams{
				From: 1, To: 2, User: "user", SpaceID: "space", AgentProduct: "product", TracePreview: true,
				Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: "agent"}},
			})
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, 2, reads)
		})
	}
}

// This read-only test exercises JSON_OBJECT/JSON_TABLE on actual SeekDB or
// OceanBase, including both Langfuse wire encodings and the exact size limit.
func TestOceanBaseOutlineSignalsClippedPricingEvidence(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set SIGNOZ_TEST_OCEANBASE_DSN for a real OceanBase integration test")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	query := "SELECT " + nativeOutlineAttribute.projection +
		" FROM (SELECT ? AS attributes, ? AS payload) AS trace_span" + nativeOutlineAttribute.join
	const usageKey = "langfuse.observation.usage_details"
	large := map[string]any{"total": 120, "padding": strings.Repeat("x", 4096)}
	encoded, err := json.Marshal(large)
	require.NoError(t, err)
	atLimit := strings.Repeat(" ", 4083) + `{"total":120}`
	for _, example := range []struct {
		name     string
		key      string
		attrs    map[string]any
		legacy   map[string]any
		expected any
		marker   string
	}{
		{"absent", usageKey, nil, nil, nil, "complete"},
		{"at_limit", usageKey, map[string]any{usageKey: atLimit}, nil, atLimit, "complete"},
		{"object", usageKey, map[string]any{usageKey: large}, nil, nil, "clipped"},
		{"string", usageKey, map[string]any{usageKey: string(encoded)}, nil, nil, "clipped"},
		{"model", "agentic.decision.model", map[string]any{"agentic.decision.model": strings.Repeat("m", 513)}, nil, nil, "clipped"},
		{"unrelated", usageKey, map[string]any{"langfuse.observation.input": strings.Repeat("x", 20000)}, nil, nil, "complete"},
		{"payload_usage", usageKey, nil, map[string]any{usageKey: map[string]any{"total": 120}}, nil, "complete"},
		{"payload_kind", "langfuse.observation.type", nil, map[string]any{"langfuse.observation.type": "GENERATION"}, "GENERATION", "complete"},
		{"formatted_null", "gen_ai.usage.total_tokens", nil, map[string]any{"gen_ai.usage.total_tokens": 120}, float64(120), "complete"},
		{"payload_root", "langfuse.internal.as_root", nil, map[string]any{"langfuse.internal.as_root": true}, true, "complete"},
		{"numeric_model", "agentic.decision.model", nil, map[string]any{"agentic.decision.model": 7}, float64(7), "complete"},
		{"unsupported_kind", "langfuse.observation.type", map[string]any{"langfuse.observation.type": []string{"bad"}}, nil, nil, "clipped"},
		{"payload_oversized", usageKey, nil, map[string]any{usageKey: large}, nil, "clipped"},
		{"shadowed_payload", usageKey, map[string]any{usageKey: "current"}, map[string]any{usageKey: large}, "current", "complete"},
		{"whole_object_replacement", usageKey, map[string]any{usageKey: map[string]any{"keep": nil}},
			map[string]any{usageKey: map[string]any{"total": 120}, "legacy_only": true}, nil, "complete"},
		{"explicit_null_masks_payload", usageKey, map[string]any{usageKey: nil}, map[string]any{usageKey: large}, nil, "complete"},
		{"payload_prefixed_tokens", usageKey, nil, map[string]any{"attributes.gen_ai.usage.total_tokens": 120}, nil, "clipped"},
		{"payload_embedded_tokens", usageKey, nil, map[string]any{"attributes": map[string]any{"gen_ai.usage.total_tokens": 120}}, nil, "clipped"},
		{"normalized_prefixed_tokens", usageKey, map[string]any{"attributes.gen_ai.usage.total_tokens": 120}, nil, nil, "clipped"},
		{"normalized_embedded_tokens", usageKey, map[string]any{"attributes": map[string]any{"gen_ai.usage.total_tokens": 120}}, nil, nil, "clipped"},
		{"prefixed_null_can_shadow", usageKey, map[string]any{"attributes.gen_ai.usage.total_tokens": nil, "gen_ai.usage.total_tokens": 120}, nil, nil, "clipped"},
		{"unrelated_alternate_attributes", usageKey, map[string]any{"attributes": map[string]any{"duration": 8}},
			map[string]any{"attributes.debug": true}, nil, "complete"},
	} {
		t.Run(example.name, func(t *testing.T) {
			attrs, err := json.Marshal(example.attrs)
			require.NoError(t, err)
			if example.name == "formatted_null" {
				attrs = []byte(" \nnull\t")
			}
			payload, err := json.Marshal(map[string]any{"attributes": example.legacy})
			require.NoError(t, err)
			var body, marker string
			require.NoError(t, db.QueryRow(query, string(attrs), string(payload)).Scan(&body, &marker))
			require.Equal(t, example.marker, marker)
			var projected map[string]any
			require.NoError(t, json.Unmarshal([]byte(body), &projected))
			switch example.name {
			case "payload_usage":
				require.JSONEq(t, `{"total":120}`, projected[usageKey].(string))
			case "whole_object_replacement":
				require.JSONEq(t, `{"keep":null}`, projected[usageKey].(string))
			default:
				require.Equal(t, example.expected, projected[example.key])
			}
		})
	}
}

// Exercise the same two projections and the shared per-row environment marker
// as the trace drawer, including types, byte bounds and legacy precedence.
func TestOceanBaseOutlineEnvironmentEvidence(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set SIGNOZ_TEST_OCEANBASE_DSN for a real OceanBase integration test")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	query := "SELECT " + nativeOutlineResource.projection + ", " + nativeOutlineAttribute.projection + ", " +
		nativeOutlineEnvironmentProjection +
		" FROM (SELECT ? AS resource_attributes, ? AS attributes, ? AS payload) AS trace_span" +
		nativeOutlineResource.join + nativeOutlineAttribute.join
	for _, tc := range []struct {
		name, resource, attrs, payload string
		wantResource, wantAttr         any
		marker                         string
	}{
		{"empty", "{}", "{}", "{}", nil, nil, "complete"},
		{"resource", `{"ant.agent.env":"local"}`, "{}", "{}", "local", nil, "complete"},
		{"nested_resource", `{"aivision.space.id":"space","attributes":{"ant.agent.env":"Production"}}`, "{}", "{}", "Production", nil, "complete"},
		{"overridden_nested_resource", `{"attributes":{"ant.agent.env":"Production"},"ant.agent.env":"Staging"}`, "{}", "{}", "Staging", nil, "complete"},
		{"null_overrides_nested_resource", `{"attributes":{"ant.agent.env":"Production"},"ant.agent.env":null}`, "{}", "{}", nil, nil, "complete"},
		{"numeric", `{"ant.agent.env":123}`, `{"langfuse.environment":123}`, "{}", nil, nil, "complete"},
		{"payload", "{}", "{}", `{"attributes":{"langfuse.environment":" Prod "}}`, nil, " Prod ", "complete"},
		{"current", "{}", `{"langfuse.environment":"current"}`, `{"attributes":{"langfuse.environment":"old"}}`, nil, "current", "complete"},
		{"null", "{}", `{"langfuse.environment":null}`, `{"attributes":{"langfuse.environment":"old"}}`, nil, nil, "complete"},
		{"oversized", `{"ant.agent.env":"local"}`, `{"langfuse.environment":"` + strings.Repeat("界", 171) + `"}`, "{}", "local", nil, "clipped"},
		{"flat_resource", "{}", "{}", `{"resource.attributes.deployment.environment.name":"old"}`, nil, nil, "clipped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var resource, attrs, pricingMarker, marker string
			require.NoError(t, db.QueryRow(query, tc.resource, tc.attrs, tc.payload).Scan(&resource, &attrs, &pricingMarker, &marker))
			require.Equal(t, tc.marker, marker)
			require.Equal(t, "complete", pricingMarker)
			var resourceValues, attrValues map[string]any
			require.NoError(t, json.Unmarshal([]byte(resource), &resourceValues))
			require.NoError(t, json.Unmarshal([]byte(attrs), &attrValues))
			require.Equal(t, tc.wantResource, resourceValues["ant.agent.env"])
			require.Equal(t, tc.wantAttr, attrValues["langfuse.environment"])
		})
	}
	t.Run("encoded_routing_parent", func(t *testing.T) {
		payload, err := json.Marshal(`{"attributes":{"gen_ai.usage.total_tokens":120,"langfuse.environment":"Production","langfuse.internal.as_root":true}}`)
		require.NoError(t, err)
		parent := `{"agentic.decision.type":"model_routing","agentic.decision.model":"router"}`
		var resource, attrs, pricing, environment string
		require.NoError(t, db.QueryRow(query, "{}", parent, string(payload)).Scan(&resource, &attrs, &pricing, &environment))
		require.Equal(t, "complete", pricing)
		require.Equal(t, "complete", environment)
		var attributes map[string]any
		require.NoError(t, json.Unmarshal([]byte(attrs), &attributes))
		require.Equal(t, true, attributes["langfuse.internal.as_root"])
		require.Equal(t, "Production", attributes["langfuse.environment"])
		require.Equal(t, float64(120), attributes["gen_ai.usage.total_tokens"])
	})
}

func TestTraceCountReturnsOnlyScopedCardinality(t *testing.T) {
	const org = "00000000-0000-4000-8000-000000000001"
	for _, example := range []struct {
		name  string
		count int64
	}{
		{name: "matching spans", count: 152},
		{name: "no scoped match", count: 0},
	} {
		t.Run(example.name, func(t *testing.T) {
			rows := telemetrystore.AdaptClickHouseRows(telemetrystore.WrapRows(cmock.NewRows(
				[]cmock.ColumnType{{Name: "span_count", Type: "Int64"}}, [][]any{{example.count}},
			)), nil)
			cfg := config{Enabled: true, TablePrefix: "test", MaxLimit: 10000, MaxQueryRange: 31 * 24 * time.Hour, QueryTimeout: time.Second}
			reads := 0
			store := &oceanBaseStore{
				cfg: cfg,
				telemetryStore: nativeJSONTestStore{rows: rows, checkQuery: func(query string, args []any) {
					reads++
					require.Contains(t, query, "SELECT COUNT(*) AS span_count FROM")
					require.NotContains(t, query, "payload")
					require.NotContains(t, query, "observation.input")
					require.Equal(t, []any{org, int64(1790812800000000000), int64(1790816400000000000),
						"subject-a", "space-a", "Codex", "trace-a", "agent-a"}, args)
				}},
			}
			params := url.Values{
				"view": {"count"}, "space_id": {"space-a"}, "user": {"subject-a"},
				"from": {"1790812800000"}, "to": {"1790816400000"},
				"agent_product": {"Codex"},
				"filters":       {`[{"field":"resource.attributes.aivision.agent.id","op":"=","value":"agent-a"}]`},
			}
			request := httptest.NewRequest(http.MethodGet, "/api/v1/ai-vision/traces/trace-a?"+params.Encode(), nil)
			request = request.WithContext(authtypes.NewContextWithClaims(request.Context(), authtypes.Claims{OrgID: org}))
			response := httptest.NewRecorder()
			(&handler{backend: store, cfg: cfg}).TraceDetail(response, request)
			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			require.Equal(t, 1, reads)
			var body struct {
				Data map[string]any `json:"data"`
			}
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
			require.Equal(t, map[string]any{"view": "count", "traceId": "trace-a", "spanCount": float64(example.count)}, body.Data)
		})
	}
}

func queryNativeJSON(t *testing.T, columns []string, values []any) map[string]any {
	t.Helper()
	types := make([]cmock.ColumnType, len(columns))
	for i, column := range columns {
		types[i] = cmock.ColumnType{Name: column, Type: "String"}
	}
	rows := telemetrystore.AdaptClickHouseRows(telemetrystore.WrapRows(cmock.NewRows(types, [][]any{values})), nil)
	store := oceanBaseStore{telemetryStore: nativeJSONTestStore{rows: rows}, cfg: config{MaxLimit: 10}}
	result, err := store.queryRows(context.Background(), "SELECT synthetic_json")
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 1 {
		t.Fatalf("got %d rows, want 1", len(result))
	}
	return result[0]
}

func nativeJSONWire(t *testing.T, row map[string]any) map[string]json.RawMessage {
	t.Helper()
	w := httptest.NewRecorder()
	writeJSON(w, http.StatusOK, row)
	if w.Code != http.StatusOK {
		t.Fatalf("wire status = %d", w.Code)
	}
	var envelope struct {
		Data map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope.Data
}

func TestQueryRowsPreservesOTLPJSONNumbersOnNativeWire(t *testing.T) {
	row := queryNativeJSON(t, []string{"payload", "attributes", "resource_attributes", "events", "links", "body_json"}, []any{
		`{"start_time_unix_nano":1791076323540501433,"end_time_unix_nano":1791076323541455154,"attributes":{"count":9223372036854775807,"fraction":0.125,"ok":true,"missing":null}}`,
		`{"large":9223372036854775807,"usage":13}`,
		`{"large":18446744073709551615}`,
		`[{"timestamp_unix_nano":1791076323540501433}]`,
		`[{"attributes":{"large":9223372036854775807}}]`,
		`{"value":9223372036854775807,"fraction":0.125}`,
	})
	wire := nativeJSONWire(t, row)
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(wire["payload"], &payload); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "payload start ns", string(payload["start_time_unix_nano"]), "1791076323540501433")
	assertEqual(t, "payload end ns", string(payload["end_time_unix_nano"]), "1791076323541455154")
	var attrs map[string]json.RawMessage
	if err := json.Unmarshal(payload["attributes"], &attrs); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "nested signed integer", string(attrs["count"]), "9223372036854775807")
	assertEqual(t, "fraction", string(attrs["fraction"]), "0.125")
	assertEqual(t, "boolean", string(attrs["ok"]), "true")
	assertEqual(t, "null", string(attrs["missing"]), "null")
	for column, want := range map[string]string{
		"attributes":          `{"large":9223372036854775807,"usage":13}`,
		"resource_attributes": `{"large":18446744073709551615}`,
		"events":              `[{"timestamp_unix_nano":1791076323540501433}]`,
		"links":               `[{"attributes":{"large":9223372036854775807}}]`,
		"body_json":           `{"fraction":0.125,"value":9223372036854775807}`,
	} {
		assertEqual(t, column+" wire", string(wire[column]), want)
	}
}

func TestQueryRowsStillRejectsMalformedOrMultipleJSONDocuments(t *testing.T) {
	row := queryNativeJSON(t, []string{"payload", "attributes", "body_json", "unrelated"}, []any{
		`{"t":1} {"t":2}`, `{broken`, `{"t":1} trailing`, `{"large":9223372036854775807}`,
	})
	assertEqual(t, "multiple documents stay text", row["payload"], `{"t":1} {"t":2}`)
	assertEqual(t, "malformed stays text", row["attributes"], `{broken`)
	assertEqual(t, "trailing garbage stays text", row["body_json"], `{"t":1} trailing`)
	assertEqual(t, "unrelated text stays text", row["unrelated"], `{"large":9223372036854775807}`)
}

func TestQueryRowsPreservesJSONNumberForms(t *testing.T) {
	for _, document := range []string{
		`{"value":1.234567890123456789e+40}`,
		`{"value":1e-400}`,
		`{"value":-9223372036854775808}`,
		`{"value":0.12345678901234567890123456789}`,
	} {
		t.Run(document, func(t *testing.T) {
			row := queryNativeJSON(t, []string{"body_json"}, []any{document + " \n\t"})
			wire := nativeJSONWire(t, row)
			assertEqual(t, "JSON number representation", string(wire["body_json"]), document)
		})
	}
}

func TestQueryRowsPreservesNumericEventTimestampProjection(t *testing.T) {
	for _, test := range []struct{ number, want string }{
		{"1791076323540501433", "2026-10-04T01:12:03.540501433Z"},
		{"1791076323540501433e0", "2026-10-04T01:12:03.540501433Z"},
		{"1791076323540501433.9", "2026-10-04T01:12:03.540501433Z"},
		{"1e3", "1970-01-01T00:00:00.000001Z"},
		{"1.9", "1970-01-01T00:00:00.000000001Z"},
	} {
		t.Run(test.number, func(t *testing.T) {
			row := queryNativeJSON(t, []string{"events"}, []any{`[{"name":"checkpoint","timestamp_unix_nano":` + test.number + `}]`})
			normalizeNativeSpan(row)
			event := row["events"].([]any)[0].(map[string]any)
			assertEqual(t, "numeric event timestamp", event["time_unix_nano"], test.want)
			if _, exists := event["timestamp_unix_nano"]; exists {
				t.Fatal("event timestamp must be folded into its exact native ISO projection")
			}
		})
	}
}
