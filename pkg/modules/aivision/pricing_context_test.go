package aivision

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/stretchr/testify/require"
)

func contextPreflightRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "max_bytes"})
}

func contextSpanRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"trace_id",
		"span_id",
		"parent_span_id",
		"start_time_unix_nano",
		"end_time_unix_nano",
		"resource_attributes",
		"attributes",
		"payload",
	})
}

func runReadModelWindowHTTP(t *testing.T, path string, headers map[string]string, setup func(sqlmock.Sqlmock)) *httptest.ResponseRecorder {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	setup(mock)
	cfg := config{Enabled: true, QueryTimeout: 30 * time.Second, MaxQueryRange: time.Hour, TablePrefix: "test"}
	h := &handler{backend: &oceanBaseStore{db: db, cfg: cfg}, cfg: cfg, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	req := httptest.NewRequest(http.MethodGet, path, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req = req.WithContext(authtypes.NewContextWithClaims(req.Context(), authtypes.Claims{OrgID: supplementTestOrg}))
	rec := httptest.NewRecorder()
	h.ReadModel(rec, req)
	require.NoError(t, mock.ExpectationsWereMet())
	return rec
}

func decodeSuccessData(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body struct {
		Status string         `json:"status"`
		Data   map[string]any `json:"data"`
	}
	decoder := json.NewDecoder(strings.NewReader(rec.Body.String()))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&body))
	require.Equal(t, "success", body.Status)
	return body.Data
}

func TestPricingContextOptInHeaderAcrossScopesAndEndpoints(t *testing.T) {
	ctxHash := strings.Repeat("a", 64)
	cases := []struct {
		name         string
		endpoint     string
		query        string
		headers      map[string]string
		scopeArgs    []any
		expectCtx    bool
		expectHeader bool
	}{
		{
			name:      "space_scope_window",
			endpoint:  "window",
			query:     fmt.Sprintf("from=100&to=200&space_id=space&projection_context=%s&raw=true", ctxHash),
			headers:   map[string]string{"X-AIVision-Pricing-Context": "1"},
			scopeArgs: []any{supplementTestOrg, supplementTestOrg, "space", "space"},
			expectCtx: true,
		},
		{
			name:      "space_scope_metrics_window",
			endpoint:  "metrics-window",
			query:     fmt.Sprintf("from=100&to=200&space_id=space&projection_context=%s&raw=true", ctxHash),
			headers:   map[string]string{"X-AIVision-Pricing-Context": "1"},
			scopeArgs: []any{supplementTestOrg, supplementTestOrg, "space", "space"},
			expectCtx: true,
		},
		{
			name:      "product_scope_metrics_window",
			endpoint:  "metrics-window",
			query:     fmt.Sprintf("from=100&to=200&space_id=space&agent_product=langfuse&projection_context=%s&raw=true", ctxHash),
			headers:   map[string]string{"X-AIVision-Pricing-Context": "1"},
			scopeArgs: []any{supplementTestOrg, supplementTestOrg, "space", "space", "langfuse", "langfuse"},
			expectCtx: true,
		},
		{
			name:      "agent_scope_window",
			endpoint:  "window",
			query:     fmt.Sprintf("from=100&to=200&space_id=space&user=owner&agent_product=Codex&agent_uuid=agent-1&projection_context=%s&raw=true", ctxHash),
			headers:   map[string]string{"X-AIVision-Pricing-Context": "1"},
			scopeArgs: []any{supplementTestOrg, supplementTestOrg, "space", "space", "owner", "owner", "Codex", "Codex"},
			expectCtx: true,
		},
		{
			name:      "agent_scope_observations_fallback",
			endpoint:  "metrics-window",
			query:     fmt.Sprintf("from=100&to=200&space_id=space&user=owner&agent_product=Codex&agent_uuid=agent-1&projection_context=%s&raw=true", ctxHash),
			headers:   map[string]string{"X-AIVision-Pricing-Inventory": "observations", "X-AIVision-Pricing-Context": "1"},
			scopeArgs: []any{supplementTestOrg, supplementTestOrg, "space", "space", "owner", "owner", "Codex", "Codex"},
			expectCtx: true,
		},
		{
			name:      "unrecognized_context_header_ignored",
			endpoint:  "metrics-window",
			query:     fmt.Sprintf("from=100&to=200&space_id=space&projection_context=%s&raw=true", ctxHash),
			headers:   map[string]string{"X-AIVision-Pricing-Context": "2"},
			scopeArgs: []any{supplementTestOrg, supplementTestOrg, "space", "space"},
			expectCtx: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := runReadModelWindowHTTP(t, "/api/v1/ai-vision/traces/read-model/"+tc.endpoint+"?"+tc.query, tc.headers, func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").WillReturnRows(
					sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(1, 1, 3000, 3000),
				)
				mock.ExpectQuery("SELECT trace_id,").WillReturnRows(
					windowSpanRows().AddRow("traceA", "child", `{"aivision.space.id":"space","aivision.agent.id":"agent-1"}`, `{"langfuse.observation.type":"GENERATION"}`, `[]`, `[]`, `{}`, "100000000", "100000001", 0),
				)
				if tc.expectCtx {
					expectedArgs := append(append([]any{}, tc.scopeArgs...), "traceA", "traceA", int64(100000000), int64(200000000))
					mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count,.*AND \(timestamp<\? OR timestamp>=\?\) GROUP BY BINARY trace_id,trace_id`).
						WithArgs(toDriverValues(expectedArgs)...).
						WillReturnRows(contextPreflightRows().AddRow("traceA", 1, 4096, 4096))
					mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,.*AND \(timestamp<\? OR timestamp>=\?\) ORDER BY BINARY trace_id,timestamp,BINARY span_id`).
						WithArgs(toDriverValues(expectedArgs)...).
						WillReturnRows(contextSpanRows().AddRow(
							"traceA", "parent", "", "99000000", "99500000",
							`{"aivision.space.id":"space","aivision.agent.id":"agent-1","host.name":"strip-me"}`,
							`{"langfuse.observation.type":"GENERATION","gen_ai.input.messages":"large-body"}`,
							`{}`,
						))
				}
				mock.ExpectCommit()
			})
			data := decodeSuccessData(t, rec)
			meta := data["meta"].(map[string]any)
			raw := data["raw"].([]any)
			require.Len(t, raw, 1)
			trace := raw[0].(map[string]any)
			require.Equal(t, json.Number("1"), meta["spanCount"])
			require.Equal(t, json.Number("1"), meta["rawSpanCount"])
			if tc.expectCtx {
				require.Equal(t, "v1", meta["pricingContext"])
				require.Equal(t, json.Number("1"), meta["contextSpanCount"])
				ctxSpans := trace["contextSpans"].([]any)
				require.Len(t, ctxSpans, 1)
				ctxSpan := ctxSpans[0].(map[string]any)
				require.Equal(t, "parent", ctxSpan["span_id"])
				require.Equal(t, map[string]any{"langfuse.observation.type": "GENERATION"}, ctxSpan["attributes"])
				require.Equal(t, map[string]any{"aivision.space.id": "space", "aivision.agent.id": "agent-1"}, ctxSpan["resource_attributes"])
			} else {
				require.NotContains(t, meta, "pricingContext")
				require.NotContains(t, meta, "contextSpanCount")
				require.NotContains(t, trace, "contextSpans")
			}
		})
	}
}

func toDriverValues(items []any) []driver.Value {
	out := make([]driver.Value, len(items))
	for i, item := range items {
		out[i] = item
	}
	return out
}

func TestPricingContextOrdinaryCallerByteIdentical(t *testing.T) {
	ctxHash := strings.Repeat("a", 64)
	for _, endpoint := range []string{"window", "metrics-window"} {
		t.Run(endpoint, func(t *testing.T) {
			path := "/api/v1/ai-vision/traces/read-model/" + endpoint + "?from=100&to=200&space_id=space&user=owner&agent_product=product&agent_uuid=agent&projection_context=" + ctxHash + "&raw=true"
			setup := func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").WillReturnRows(
					sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(1, 1, 3000, 3000),
				)
				mock.ExpectQuery("SELECT trace_id,").WillReturnRows(addWindowSpan(windowSpanRows(), "abc"))
				mock.ExpectCommit()
			}
			first := runReadModelWindowHTTP(t, path, nil, setup)
			second := runReadModelWindowHTTP(t, path, map[string]string{"X-AIVision-Pricing-Context": ""}, setup)
			require.Equal(t, http.StatusOK, first.Code)
			require.Equal(t, first.Body.String(), second.Body.String())
			require.NotContains(t, first.Body.String(), "pricingContext")
			require.NotContains(t, first.Body.String(), "contextSpanCount")
			require.NotContains(t, first.Body.String(), "contextSpans")
		})
	}
}

// Covers symmetric < from and >= to context loading in the same RR tx,
// cross-trace span ID reuse, and exclusive upper bound U across the four
// acceptance windows.
func TestPricingContextSymmetricWindowsCrossTraceSpanReuseAndExclusiveUpperBound(t *testing.T) {
	const (
		tBaseMs = int64(10_000)
		uMs     = int64(20_000)
	)
	type spanFixture struct {
		traceID, spanID, parentID string
		tsNS                      int64
		attrs                     string
	}
	allSpans := []spanFixture{
		{traceID: "traceA", spanID: "spanP", parentID: "", tsNS: (tBaseMs - 1) * 1e6, attrs: `{"langfuse.observation.type":"GENERATION","gen_ai.input.messages":"huge-parent-input"}`},
		{traceID: "traceA", spanID: "spanC", parentID: "spanP", tsNS: tBaseMs * 1e6, attrs: `{"langfuse.observation.type":"GENERATION","gen_ai.output.messages":"huge-child-output"}`},
		{traceID: "traceB", spanID: "spanC", parentID: "", tsNS: (tBaseMs + 1) * 1e6, attrs: `{"langfuse.observation.type":"GENERATION"}`},
		{traceID: "traceC", spanID: "spanU", parentID: "", tsNS: uMs * 1e6, attrs: `{"langfuse.observation.type":"GENERATION"}`},
	}

	windows := []struct {
		name           string
		fromMs, toMs   int64
		wantInWindow   map[string][]string
		wantContextIDs map[string][]string
	}{
		{
			name:           "parent_window_loads_after_to_child",
			fromMs:         tBaseMs - 1000,
			toMs:           tBaseMs,
			wantInWindow:   map[string][]string{"traceA": {"spanP"}},
			wantContextIDs: map[string][]string{"traceA": {"spanC"}},
		},
		{
			name:           "child_window_loads_before_from_parent_and_isolates_reused_span_id",
			fromMs:         tBaseMs,
			toMs:           uMs,
			wantInWindow:   map[string][]string{"traceA": {"spanC"}, "traceB": {"spanC"}},
			wantContextIDs: map[string][]string{"traceA": {"spanP"}},
		},
		{
			name:           "combined_window_has_no_context_and_excludes_upper_bound_U",
			fromMs:         tBaseMs - 1000,
			toMs:           uMs,
			wantInWindow:   map[string][]string{"traceA": {"spanP", "spanC"}, "traceB": {"spanC"}},
			wantContextIDs: map[string][]string{},
		},
		{
			name:           "independent_window_after_T_excludes_traceA_and_U",
			fromMs:         tBaseMs + 1,
			toMs:           uMs,
			wantInWindow:   map[string][]string{"traceB": {"spanC"}},
			wantContextIDs: map[string][]string{},
		},
	}

	for _, tc := range windows {
		t.Run(tc.name, func(t *testing.T) {
			fromNS, toNS := tc.fromMs*1e6, tc.toMs*1e6
			var inWindow []spanFixture
			inWindowTraces := map[string]bool{}
			for _, sp := range allSpans {
				if sp.tsNS >= fromNS && sp.tsNS < toNS {
					inWindow = append(inWindow, sp)
					inWindowTraces[sp.traceID] = true
				}
			}
			var outOfWindow []spanFixture
			contextCounts := map[string]int64{}
			for _, sp := range allSpans {
				if inWindowTraces[sp.traceID] && (sp.tsNS < fromNS || sp.tsNS >= toNS) {
					outOfWindow = append(outOfWindow, sp)
					contextCounts[sp.traceID]++
				}
			}

			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}

			// Single repeatable-read transaction for both in-window and context reads.
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").WillReturnRows(
				sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(len(inWindowTraces), len(inWindow), int64(len(inWindow)*3000), 3000),
			)
			rawRows := sqlmock.NewRows([]string{"trace_id", "span_id", "parent_span_id", "resource_attributes", "attributes", "events", "links", "payload", "start_time_unix_nano", "end_time_unix_nano", "status_code"})
			for _, sp := range inWindow {
				rawRows.AddRow(sp.traceID, sp.spanID, sp.parentID, `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, sp.attrs, `[]`, `[]`, `{}`, fmt.Sprint(sp.tsNS), fmt.Sprint(sp.tsNS+1), 0)
			}
			mock.ExpectQuery("SELECT trace_id,").WillReturnRows(rawRows)

			preflight := contextPreflightRows()
			for traceID, count := range contextCounts {
				preflight.AddRow(traceID, count, count*3000, int64(3000))
			}
			mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count,.*AND \(timestamp<\? OR timestamp>=\?\) GROUP BY BINARY trace_id,trace_id`).WillReturnRows(preflight)
			if len(outOfWindow) > 0 {
				ctxRows := contextSpanRows()
				for _, sp := range outOfWindow {
					ctxRows.AddRow(sp.traceID, sp.spanID, sp.parentID, fmt.Sprint(sp.tsNS), fmt.Sprint(sp.tsNS+1), `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, sp.attrs, `{}`)
				}
				mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,.*AND \(timestamp<\? OR timestamp>=\?\) ORDER BY BINARY trace_id,timestamp,BINARY span_id`).WillReturnRows(ctxRows)
			}
			mock.ExpectCommit()

			p := windowTestParams()
			p.From = tc.fromMs
			p.To = tc.toMs
			p.PricingContext = true
			result, err := store.traceMetricsWindow(context.Background(), "org", p, true)
			require.NoError(t, err)
			require.NoError(t, mock.ExpectationsWereMet())

			page := result.(map[string]any)
			meta := page["meta"].(map[string]any)
			require.Equal(t, "v1", meta["pricingContext"])
			require.EqualValues(t, len(outOfWindow), meta["contextSpanCount"])
			require.EqualValues(t, len(inWindow), meta["spanCount"])
			require.EqualValues(t, len(inWindow), meta["rawSpanCount"])

			gotInWindow := map[string][]string{}
			gotContext := map[string][]string{}
			for _, detail := range page["raw"].([]map[string]any) {
				id := detail["traceId"].(string)
				for _, sp := range detail["spans"].([]map[string]any) {
					gotInWindow[id] = append(gotInWindow[id], sp["span_id"].(string))
				}
				rawCtx, ok := detail["contextSpans"]
				require.True(t, ok, "verified raw trace %s must include explicit contextSpans array", id)
				ctxSpans, ok := rawCtx.([]map[string]any)
				require.True(t, ok)
				require.NotNil(t, ctxSpans)
				for _, sp := range ctxSpans {
					gotContext[id] = append(gotContext[id], sp["span_id"].(string))
					attrs := sp["attributes"].(map[string]any)
					require.NotContains(t, attrs, "gen_ai.input.messages")
					require.NotContains(t, attrs, "gen_ai.output.messages")
				}
			}
			require.Equal(t, tc.wantInWindow, gotInWindow)
			require.Equal(t, tc.wantContextIDs, gotContext)
		})
	}
}

func TestPricingContextStrictAllowlistAndBodyStripping(t *testing.T) {
	// Verify every canonical billability & decision-promotion attribute from
	// project_observation and normalize_usage is preserved, while heavy IO
	// bodies, tool payloads, events, links, raw payloads, and unrelated
	// resource/span attributes are stripped.
	attrs := map[string]any{
		// Kind & operation & provenance
		"langfuse.observation.type":      "DECISION",
		"gen_ai.span.kind":               "SPAN",
		"openinference.span.kind":        "LLM",
		"gen_ai.operation.name":          "model_request",
		"aivision.normalization.sources": map[string]any{"gen_ai.operation.name": "derived"},
		// Decision promotion & model fields
		"agentic.decision.type":           "model_routing",
		"agentic.decision.model":          "router-v1",
		"gen_ai.request.model":            "gpt-4.1",
		"gen_ai.response.model":           "gpt-4.1-2026",
		"langfuse.observation.model.name": "gpt-4.1",
		"llm.model_name":                  "gpt-4.1",
		// Standard OTel token usage (all 14 keys)
		"gen_ai.usage.input_tokens":                json.Number("9007199254740993"),
		"gen_ai.usage.output_tokens":               json.Number("42"),
		"gen_ai.usage.total_tokens":                json.Number("9007199254741035"),
		"gen_ai.usage.cache_read.input_tokens":     json.Number("10"),
		"gen_ai.usage.input_cached_tokens":         json.Number("11"),
		"gen_ai.usage.cache_read_input_tokens":     json.Number("12"),
		"gen_ai.usage.cache_creation.input_tokens": json.Number("13"),
		"gen_ai.usage.cache_write.input_tokens":    json.Number("14"),
		"gen_ai.usage.cache_creation_input_tokens": json.Number("15"),
		"gen_ai.usage.cache_write_input_tokens":    json.Number("16"),
		"gen_ai.usage.reasoning_tokens":            json.Number("17"),
		"gen_ai.usage.reasoning.output_tokens":     json.Number("18"),
		"gen_ai.usage.reasoning_output_tokens":     json.Number("19"),
		"gen_ai.usage.output_reasoning_tokens":     json.Number("20"),
		// OpenInference token usage (all 6 keys)
		"llm.token_count.prompt":                       json.Number("100"),
		"llm.token_count.completion":                   json.Number("20"),
		"llm.token_count.total":                        json.Number("120"),
		"llm.token_count.prompt_details.cache_read":    json.Number("5"),
		"llm.token_count.prompt_details.cache_write":   json.Number("6"),
		"llm.token_count.completion_details.reasoning": json.Number("7"),
		// Langfuse usage breakdown
		"langfuse.observation.usage_details": map[string]any{"input": json.Number("50"), "output": json.Number("10"), "total": json.Number("60")},
		// Native agent missing-usage markers (all 6 FIELDS)
		"agentic.usage.input_tokens.missing":           true,
		"agentic.usage.output_tokens.missing":          "true",
		"agentic.usage.total_tokens.missing":           false,
		"agentic.usage.cacheReadInput_tokens.missing":  true,
		"agentic.usage.cacheWriteInput_tokens.missing": "true",
		"agentic.usage.reasoning_tokens.missing":       true,
		// Alternate normalize_usage nesting forms
		"attributes.gen_ai.usage.input_tokens": json.Number("5"),
		"attributes.gen_ai.input.messages":     "must-be-stripped",
		"attributes": map[string]any{
			"gen_ai.usage.output_tokens": json.Number("6"),
			"gen_ai.output.messages":     "must-be-stripped",
		},
		// Heavy bodies & unrelated attributes that MUST be stripped
		"gen_ai.input.messages":          strings.Repeat("input-body-", 10000),
		"gen_ai.output.messages":         strings.Repeat("output-body-", 10000),
		"langfuse.observation.input":     strings.Repeat("lf-in-", 5000),
		"langfuse.observation.output":    strings.Repeat("lf-out-", 5000),
		"input.value":                    "strip-io",
		"output.value":                   "strip-io",
		"gen_ai.tool.call.arguments":     strings.Repeat("args-", 5000),
		"gen_ai.tool.call.result":        strings.Repeat("result-", 5000),
		"langfuse.observation.metadata":  map[string]any{"secret": "strip"},
		"langfuse.trace.metadata":        map[string]any{"secret": "strip"},
		"langfuse.trace.input":           "strip",
		"langfuse.trace.output":          "strip",
		"aivision.request.input":         "strip",
		"aivision.request.output":        "strip",
		"gen_ai.usage.total_cost":        "9.99",
		"aivision.billing.cost":          map[string]any{"total": "9.99"},
		"custom.large.unallowlisted.key": strings.Repeat("junk", 10000),
	}
	attrsJSON, err := json.Marshal(attrs)
	require.NoError(t, err)

	row := map[string]any{
		"trace_id":             "traceA",
		"span_id":              "spanP",
		"parent_span_id":       "spanGP",
		"start_time_unix_nano": "99000000",
		"end_time_unix_nano":   "99500000",
		"name":                 "should-not-appear",
		"events":               `[{"name":"huge","attributes":{"body":"` + strings.Repeat("e", 4096) + `"}}]`,
		"links":                `[{"trace_id":"other"}]`,
		"resource_attributes":  `{"attributes":{"aivision.space.id":"space-1","host.name":"secret-host"},"aivision.agent.id":"agent-1","aivision.agent.product":"langfuse","custom.huge":"` + strings.Repeat("r", 4096) + `"}`,
		"attributes":           string(attrsJSON),
		"payload":              `{"resource":{"attributes":{"aivision.space.id":"old-space","aivision.agent.id":"old-agent"}},"attributes":{"langfuse.observation.type":"LEGACY_SHADOWED","gen_ai.request.model":"legacy-model","gen_ai.input.messages":"legacy-huge-input"}}`,
	}

	projected, err := projectPricingContextSpan(row)
	require.NoError(t, err)

	// Exact top-level key allowlist.
	require.Equal(t, map[string]bool{
		"trace_id": true, "span_id": true, "parent_span_id": true,
		"start_time_unix_nano": true, "end_time_unix_nano": true,
		"resource_attributes": true, "attributes": true,
	}, mapKeys(projected))
	require.Equal(t, "traceA", projected["trace_id"])
	require.Equal(t, "spanP", projected["span_id"])
	require.Equal(t, "spanGP", projected["parent_span_id"])
	require.Equal(t, "1970-01-01T00:00:00.099Z", projected["start_time_unix_nano"])
	require.Equal(t, "1970-01-01T00:00:00.0995Z", projected["end_time_unix_nano"])

	// Resource attributes: unwrapped, column overrides payload, unrelated keys stripped.
	require.Equal(t, map[string]any{
		"aivision.space.id":      "space-1",
		"aivision.agent.id":      "agent-1",
		"aivision.agent.product": "langfuse",
	}, projected["resource_attributes"])

	kept := projected["attributes"].(map[string]any)
	// Every allowlisted key must survive with exact types & precedence.
	for key := range pricingContextKindAttributes {
		require.Contains(t, kept, key)
	}
	for key := range pricingContextUsageAttributes {
		require.Contains(t, kept, key)
	}
	require.Equal(t, "DECISION", kept["langfuse.observation.type"])
	require.Equal(t, json.Number("9007199254740993"), kept["gen_ai.usage.input_tokens"])
	require.Equal(t, json.Number("5"), kept["attributes.gen_ai.usage.input_tokens"])
	require.NotContains(t, kept, "attributes.gen_ai.input.messages")
	require.Equal(t, map[string]any{"gen_ai.usage.output_tokens": json.Number("6")}, kept["attributes"])

	// Every heavy body / non-allowlisted attribute must be gone.
	for _, stripped := range []string{
		"gen_ai.input.messages", "gen_ai.output.messages",
		"langfuse.observation.input", "langfuse.observation.output",
		"input.value", "output.value",
		"gen_ai.tool.call.arguments", "gen_ai.tool.call.result",
		"langfuse.observation.metadata", "langfuse.trace.metadata",
		"langfuse.trace.input", "langfuse.trace.output",
		"aivision.request.input", "aivision.request.output",
		"gen_ai.usage.total_cost", "aivision.billing.cost",
		"custom.large.unallowlisted.key",
	} {
		require.NotContains(t, kept, stripped)
	}

	encoded, err := json.Marshal(projected)
	require.NoError(t, err)
	require.Less(t, len(encoded), 4096)
}

func TestPricingContextLegacyPayloadFallbackAndInvalidJSONFailClosed(t *testing.T) {
	// Legacy double-encoded payload supplies attributes fallback (matching
	// compactNativeSpan), while payload-only resource scope stamps must NEVER
	// be promoted into the collector-stamped resource_attributes envelope.
	innerPayload, err := json.Marshal(map[string]any{
		"resource":                              map[string]any{"attributes": map[string]any{"aivision.space.id": "spoof-space", "aivision.agent.id": "spoof-agent"}},
		"resource_attributes":                   map[string]any{"aivision.space.id": "spoof-space-2", "aivision.agent.id": "spoof-agent-2"},
		"resource.attributes.aivision.space.id": "spoof-space-flat",
		"resource.attributes.aivision.agent.id": "spoof-agent-flat",
		"attributes": map[string]any{
			"langfuse.observation.type": "GENERATION",
			"gen_ai.input.messages":     "strip-me",
		},
	})
	require.NoError(t, err)
	encodedPayloadString, err := json.Marshal(string(innerPayload))
	require.NoError(t, err)

	projected, err := projectPricingContextSpan(map[string]any{
		"trace_id":             "t1",
		"span_id":              "s1",
		"parent_span_id":       "",
		"start_time_unix_nano": "50000000",
		"end_time_unix_nano":   "50000001",
		"resource_attributes":  `{}`,
		"attributes":           `{}`,
		"payload":              string(encodedPayloadString),
	})
	require.NoError(t, err)
	require.Empty(t, projected["resource_attributes"])
	require.Equal(t, map[string]any{"langfuse.observation.type": "GENERATION"}, projected["attributes"])

	// Partial resource_attributes column keeps only collector-stamped values and
	// never fills missing scope keys from payload.
	partial, err := projectPricingContextSpan(map[string]any{
		"trace_id":             "t1",
		"span_id":              "s2",
		"parent_span_id":       "",
		"start_time_unix_nano": "50000000",
		"end_time_unix_nano":   "50000001",
		"resource_attributes":  `{"aivision.space.id":"col-space"}`,
		"attributes":           `{}`,
		"payload":              string(innerPayload),
	})
	require.NoError(t, err)
	require.Equal(t, map[string]any{"aivision.space.id": "col-space"}, partial["resource_attributes"])

	// Invalid JSON or non-object attributes must fail closed.
	for _, tc := range []struct {
		name string
		row  map[string]any
	}{
		{"bad_attributes_json", map[string]any{"trace_id": "t", "span_id": "s", "resource_attributes": `{}`, "attributes": `{bad`, "payload": `{}`}},
		{"array_attributes", map[string]any{"trace_id": "t", "span_id": "s", "resource_attributes": `{}`, "attributes": `[]`, "payload": `{}`}},
		{"array_resource", map[string]any{"trace_id": "t", "span_id": "s", "resource_attributes": `[]`, "attributes": `{}`, "payload": `{}`}},
		{"array_payload_attrs", map[string]any{"trace_id": "t", "span_id": "s", "resource_attributes": `{}`, "attributes": `{}`, "payload": `{"attributes":[]}`}},
		{"bad_double_encoded_payload", map[string]any{"trace_id": "t", "span_id": "s", "resource_attributes": `{}`, "attributes": `{}`, "payload": `"{bad-json"`}},
		{"non_object_double_encoded_payload", map[string]any{"trace_id": "t", "span_id": "s", "resource_attributes": `{}`, "attributes": `{}`, "payload": `"[]"`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := projectPricingContextSpan(tc.row)
			require.Error(t, err)
		})
	}
}

func TestPricingContextResourceBudgetsReturn413WithoutLoadingContextRows(t *testing.T) {
	cases := []struct {
		name                       string
		inSpans, inBytes           int64
		ctxSpans, ctxBytes, ctxMax int64
	}{
		{"combined_span_count_exceeds_500k", 400000, 1024, 100001, 4096, 4096},
		{"combined_source_bytes_exceeds_512m", 1, traceWindowSourceByteLimit - 4096, 1, 4097, 4097},
		{"single_context_span_exceeds_16m", 1, 1024, 1, traceSpanSourceByteLimit + 1, traceSpanSourceByteLimit + 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").WillReturnRows(
				sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(1, tc.inSpans, tc.inBytes, 1024),
			)
			rawRows := windowSpanRows()
			for i := int64(0); i < tc.inSpans; i++ {
				if i == 0 {
					rawRows.AddRow("traceA", "s0", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{}`, `[]`, `[]`, `{}`, "100000000", "100000001", 0)
				}
			}
			// Keep test fast: test attachPricingContext directly for large span counts, and full traceWindowRepresentation for 1-span cases.
			if tc.inSpans > 1 {
				// Re-setup cleanly for direct attachPricingContext call.
				db2, mock2, err := sqlmock.New()
				require.NoError(t, err)
				defer db2.Close()
				store2 := &oceanBaseStore{db: db2, cfg: config{TablePrefix: "test"}}
				mock2.ExpectBegin()
				mock2.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
					contextPreflightRows().AddRow("traceA", tc.ctxSpans, tc.ctxBytes, tc.ctxMax),
				)
				mock2.ExpectRollback()
				tx, err := db2.Begin()
				require.NoError(t, err)
				_, err = store2.attachPricingContext(
					context.Background(), tx, "org", windowTestParams(),
					[]map[string]any{{"traceId": "traceA", "spans": []map[string]any{{"span_id": "s0"}}}},
					tc.inSpans, tc.inBytes, newTraceWindowWireBudget(traceWindowPayloadLimit),
				)
				require.ErrorIs(t, err, errTraceWindowResourceBudget)
				require.NoError(t, tx.Rollback())
				w := httptest.NewRecorder()
				(&handler{}).writeBackendError(w, err)
				require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
				require.NoError(t, mock2.ExpectationsWereMet())
				return
			}
			mock.ExpectQuery("SELECT trace_id,").WillReturnRows(rawRows)
			mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
				contextPreflightRows().AddRow("traceA", tc.ctxSpans, tc.ctxBytes, tc.ctxMax),
			)
			// Must NOT execute the context span fetch query!
			mock.ExpectRollback()

			p := windowTestParams()
			p.PricingContext = true
			result, err := store.traceMetricsWindow(context.Background(), "org", p, true)
			require.ErrorIs(t, err, errTraceWindowResourceBudget)
			require.Nil(t, result)
			w := httptest.NewRecorder()
			(&handler{}).writeBackendError(w, err)
			require.Equal(t, http.StatusRequestEntityTooLarge, w.Code, w.Body.String())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPricingContextWireBudgetAndHybridFallback(t *testing.T) {
	t.Run("raw_wire_budget_exceeded_returns_413", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").WillReturnRows(
			sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(1, 1, 3000, 3000),
		)
		mock.ExpectQuery("SELECT trace_id,").WillReturnRows(addWindowSpan(windowSpanRows(), "traceA"))
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow("traceA", 1, 4096, 4096),
		)
		mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,`).WillReturnRows(
			contextSpanRows().AddRow(
				"traceA", "parent", "", "99000000", "99500000",
				`{"aivision.space.id":"space","aivision.agent.id":"agent"}`,
				`{"langfuse.observation.type":"GENERATION","gen_ai.request.model":"`+strings.Repeat("m", 2048)+`"}`,
				`{}`,
			),
		)
		mock.ExpectRollback()

		p := windowTestParams()
		p.PricingContext = true
		result, err := store.traceWindowRepresentation(context.Background(), "org", p, true, traceWindowEnvelopeReserve+1500, true)
		require.ErrorIs(t, err, errTraceWindowPayloadBudget)
		require.Nil(t, result)
		w := httptest.NewRecorder()
		(&handler{}).writeBackendError(w, err)
		require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("hybrid_context_wire_overflow_retries_complete_raw_in_same_tx", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, true, false)
		mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").WillReturnRows(
			sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(2, 2, 6000, 3000),
		)
		expectWindowSummaryBytes(mock, 0)
		// Clean trace takes almost the whole small payload budget.
		mock.ExpectQuery("SELECT r.trace_id,r.span_count").WillReturnRows(
			sqlmock.NewRows([]string{"trace_id", "span_count", "agent_uuid", "row_json", "preview_json", "source_revision"}).
				AddRow("clean", 1, "agent", `{"trace_id":"clean","input":"`+strings.Repeat("y", 2500)+`"}`, `{}`, 1),
		)
		mock.ExpectQuery("SELECT trace_id,.*NOT EXISTS").WillReturnRows(addWindowSpan(windowSpanRows(), "cross"))
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow("cross", 1, 4096, 4096),
		)
		mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,`).WillReturnRows(
			contextSpanRows().AddRow(
				"cross", "parent", "", "99000000", "99500000",
				`{"aivision.space.id":"space","aivision.agent.id":"agent"}`,
				`{"langfuse.observation.type":"GENERATION","gen_ai.request.model":"`+strings.Repeat("m", 600)+`"}`,
				`{}`,
			),
		)
		// Retries complete raw inside the SAME transaction (no second Begin).
		mock.ExpectQuery("SELECT trace_id,").WillReturnRows(addWindowSpan(addWindowSpan(windowSpanRows(), "clean"), "cross"))
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow("cross", 1, 4096, 4096),
		)
		mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,`).WillReturnRows(
			contextSpanRows().AddRow(
				"cross", "parent", "", "99000000", "99500000",
				`{"aivision.space.id":"space","aivision.agent.id":"agent"}`,
				`{"langfuse.observation.type":"GENERATION","gen_ai.request.model":"`+strings.Repeat("m", 600)+`"}`,
				`{}`,
			),
		)
		mock.ExpectCommit()

		p := windowTestParams()
		p.PricingContext = true
		result, err := store.traceWindowWithPayloadLimit(context.Background(), "org", p, false, traceWindowEnvelopeReserve+4096)
		require.NoError(t, err)
		page := result.(map[string]any)
		meta := page["meta"].(map[string]any)
		require.Equal(t, true, meta["raw"])
		require.Equal(t, "canonical_summary_budget", meta["recoveryReason"])
		require.Equal(t, "v1", meta["pricingContext"])
		require.EqualValues(t, 1, meta["contextSpanCount"])
		require.Len(t, page["raw"].([]map[string]any), 2)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestPricingContextIntegrityChecksFailClosed(t *testing.T) {
	t.Run("incomplete_context_fetch_fails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow("traceA", 2, 4096, 2048),
		)
		mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,`).WillReturnRows(
			contextSpanRows().AddRow("traceA", "p1", "", "99000000", "99500000", `{}`, `{}`, `{}`),
		)
		mock.ExpectRollback()
		tx, err := db.Begin()
		require.NoError(t, err)
		_, err = store.attachPricingContext(
			context.Background(), tx, "org", windowTestParams(),
			[]map[string]any{{"traceId": "traceA", "spans": []map[string]any{{"span_id": "c1"}}}},
			1, 1024, newTraceWindowWireBudget(traceWindowPayloadLimit),
		)
		require.ErrorContains(t, err, "incomplete pricing context")
		require.NoError(t, tx.Rollback())
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("context_duplicating_in_window_span_fails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow("traceA", 1, 2048, 2048),
		)
		mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,`).WillReturnRows(
			contextSpanRows().AddRow("traceA", "c1", "", "99000000", "99500000", `{}`, `{}`, `{}`),
		)
		mock.ExpectRollback()
		tx, err := db.Begin()
		require.NoError(t, err)
		_, err = store.attachPricingContext(
			context.Background(), tx, "org", windowTestParams(),
			[]map[string]any{{"traceId": "traceA", "spans": []map[string]any{{"span_id": "c1"}}}},
			1, 1024, newTraceWindowWireBudget(traceWindowPayloadLimit),
		)
		require.ErrorContains(t, err, "duplicates in-window span")
		require.NoError(t, tx.Rollback())
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestPricingInventoryContractsWithPricingContext(t *testing.T) {
	receiptJSON := `[{"provider":"openai","model":"gpt-4.1","values":{"billableCalls":"1","knownCostCalls":"1","knownSubtotal":"10000000000"}}]`

	t.Run("pure_projected_inventory_marks_zero_context_without_extra_query", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, true, false)
		mock.ExpectQuery("SELECT r.trace_id,r.span_count,r.source_bytes,r.max_bytes,").WillReturnRows(
			sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "max_bytes", "receipt", "expected"}).
				AddRow("cleanTrace", 1, 2048, 2048, []byte(receiptJSON), 1),
		)
		mock.ExpectCommit()

		p := windowTestParams()
		p.PricingInventory = pricingMixed
		p.PricingContext = true
		res, err := store.traceMetricsWindow(context.Background(), "org", p, false)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
		inv := res.(map[string]any)
		require.Equal(t, pricingInventoryContract, inv["contract"])
		meta := inv["meta"].(map[string]any)
		require.Equal(t, "v1", meta["pricingContext"])
		require.EqualValues(t, 0, meta["contextSpanCount"])
		require.EqualValues(t, 1, meta["spanCount"])
	})

	t.Run("mixed_inventory_attaches_context_and_explicit_empty_arrays_on_residual_traces", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, true, false)
		mock.ExpectQuery("SELECT r.trace_id,r.span_count,r.source_bytes,r.max_bytes,").WillReturnRows(
			sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "max_bytes", "receipt", "expected"}).
				AddRow("cleanTrace", 1, 2048, 2048, []byte(receiptJSON), 1).
				AddRow("crossTrace", 1, 2048, 2048, nil, nil).
				AddRow("emptyTrace", 1, 2048, 2048, nil, nil),
		)
		mock.ExpectQuery("SELECT trace_id,.*trace_id IN").WillReturnRows(
			windowSpanRows().
				AddRow("crossTrace", "child", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{"langfuse.observation.type":"GENERATION"}`, `[]`, `[]`, `{}`, "100000000", "100000001", 0).
				AddRow("emptyTrace", "solo", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{"langfuse.observation.type":"GENERATION"}`, `[]`, `[]`, `{}`, "100000002", "100000003", 0),
		)
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count,.*AND \(timestamp<\? OR timestamp>=\?\) GROUP BY BINARY trace_id,trace_id`).WillReturnRows(
			contextPreflightRows().AddRow("crossTrace", 1, 3000, 3000),
		)
		mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,.*AND \(timestamp<\? OR timestamp>=\?\) ORDER BY BINARY trace_id,timestamp,BINARY span_id`).WillReturnRows(
			contextSpanRows().AddRow("crossTrace", "parent", "", "99000000", "99500000", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{"langfuse.observation.type":"GENERATION","gen_ai.input.messages":"strip"}`, `{}`),
		)
		mock.ExpectCommit()

		p := windowTestParams()
		p.PricingInventory = pricingMixed
		p.PricingContext = true
		res, err := store.traceMetricsWindow(context.Background(), "org", p, false)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
		mixed := res.(map[string]any)
		require.Equal(t, mixedPricingInventoryContract, mixed["contract"])
		require.Equal(t, "v1", mixed["pricingContext"])
		require.EqualValues(t, 1, mixed["contextSpanCount"])
		require.EqualValues(t, 3, mixed["traceCount"])
		require.EqualValues(t, 3, mixed["spanCount"])

		projected := mixed["projected"].(map[string]any)
		projMeta := projected["meta"].(map[string]any)
		require.Equal(t, "v1", projMeta["pricingContext"])
		require.EqualValues(t, 0, projMeta["contextSpanCount"])
		require.EqualValues(t, 1, projMeta["spanCount"])

		raw := mixed["raw"].([]map[string]any)
		require.Len(t, raw, 2)
		require.Equal(t, "crossTrace", raw[0]["traceId"])
		ctxSpans := raw[0]["contextSpans"].([]map[string]any)
		require.Len(t, ctxSpans, 1)
		require.Equal(t, "parent", ctxSpans[0]["span_id"])
		require.NotContains(t, ctxSpans[0]["attributes"].(map[string]any), "gen_ai.input.messages")

		require.Equal(t, "emptyTrace", raw[1]["traceId"])
		emptyCtx, ok := raw[1]["contextSpans"].([]map[string]any)
		require.True(t, ok)
		require.NotNil(t, emptyCtx)
		require.Empty(t, emptyCtx)
		encodedEmpty, err := json.Marshal(raw[1])
		require.NoError(t, err)
		require.Contains(t, string(encodedEmpty), `"contextSpans":[]`)
	})

	t.Run("mixed_inventory_context_resource_budget_returns_413_without_fallback", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, true, false)
		mock.ExpectQuery("SELECT r.trace_id,r.span_count,r.source_bytes,r.max_bytes,").WillReturnRows(
			sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "max_bytes", "receipt", "expected"}).
				AddRow("crossTrace", 1, 2048, 2048, nil, nil),
		)
		mock.ExpectQuery("SELECT trace_id,.*trace_id IN").WillReturnRows(
			windowSpanRows().AddRow("crossTrace", "child", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{}`, `[]`, `[]`, `{}`, "100000000", "100000001", 0),
		)
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow("crossTrace", 1, traceSpanSourceByteLimit+1, traceSpanSourceByteLimit+1),
		)
		mock.ExpectRollback()

		p := windowTestParams()
		p.PricingInventory = pricingMixed
		p.PricingContext = true
		res, err := store.traceMetricsWindow(context.Background(), "org", p, false)
		require.ErrorIs(t, err, errTraceWindowResourceBudget)
		require.Nil(t, res)
		w := httptest.NewRecorder()
		(&handler{}).writeBackendError(w, err)
		require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("mixed_inventory_context_wire_budget_returns_413_without_fallback", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, true, false)
		mock.ExpectQuery("SELECT r.trace_id,r.span_count,r.source_bytes,r.max_bytes,").WillReturnRows(
			sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "max_bytes", "receipt", "expected"}).
				AddRow("crossTrace", 1, 2048, 2048, nil, nil),
		)
		mock.ExpectQuery("SELECT trace_id,.*trace_id IN").WillReturnRows(
			windowSpanRows().AddRow("crossTrace", "child", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{}`, `[]`, `[]`, `{}`, "100000000", "100000001", 0),
		)
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow("crossTrace", 1, 4096, 4096),
		)
		mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,`).WillReturnRows(
			contextSpanRows().AddRow(
				"crossTrace", "parent", "", "99000000", "99500000",
				`{"aivision.space.id":"space","aivision.agent.id":"agent"}`,
				`{"langfuse.observation.type":"GENERATION","gen_ai.request.model":"`+strings.Repeat("m", 2048)+`"}`,
				`{}`,
			),
		)
		// Must fail closed with 413 directly without running redundant metrics-window/raw fallback scans.
		mock.ExpectRollback()

		p := windowTestParams()
		p.PricingInventory = pricingMixed
		p.PricingContext = true
		res, err := store.traceWindowRepresentation(context.Background(), "org", p, false, traceWindowEnvelopeReserve+1500, true)
		require.ErrorIs(t, err, errTraceWindowPayloadBudget)
		require.Nil(t, res)
		w := httptest.NewRecorder()
		(&handler{}).writeBackendError(w, err)
		require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("ordinary_inventory_wire_budget_preserves_fallback_without_context_header", func(t *testing.T) {
		multiGroupReceipt := `[` +
			`{"provider":"p1","model":"m1","values":{"billableCalls":"1"}},` +
			`{"provider":"p2","model":"m2","values":{"billableCalls":"1"}},` +
			`{"provider":"p3","model":"m3","values":{"billableCalls":"1"}},` +
			`{"provider":"p4","model":"m4","values":{"billableCalls":"1"}}` +
			`]`
		// Without PricingContext: 4 groups exceed traceWindowEnvelopeReserve+2048 in
		// pricingInventory, so it preserves the original fallback to metrics-window.
		t.Run("without_pricing_context_falls_back", func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, false)
			mock.ExpectQuery("SELECT r.trace_id,r.span_count,r.source_bytes,r.max_bytes,").WillReturnRows(
				sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "max_bytes", "receipt", "expected"}).
					AddRow("cleanTrace", 4, 4096, 1024, []byte(multiGroupReceipt), 4),
			)
			// Falls back to metrics-window with pricingTraceFilter inside the same tx.
			mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").WillReturnRows(
				sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(1, 4, 4096, 1024),
			)
			expectMetricsWindowStoredColumns(mock)
			mock.ExpectQuery(`SELECT COALESCE\(MAX\(OCTET_LENGTH\(p.row_json\)\),0\) FROM`).WillReturnRows(
				sqlmock.NewRows([]string{"max_projection_bytes"}).AddRow(512),
			)
			mock.ExpectQuery("SELECT r.trace_id,r.span_count,p.agent_uuid,").WillReturnRows(
				sqlmock.NewRows([]string{"trace_id", "span_count", "agent_uuid", "row_json", "row_keys", "metrics", "operation_previews", "source_revision"}).
					AddRow("cleanTrace", 4, "agent", `{"trace_id":"cleanTrace"}`, `["trace_id"]`, nil, nil, 1),
			)
			mock.ExpectQuery("SELECT trace_id,.*NOT EXISTS").WillReturnRows(windowSpanRows())
			mock.ExpectCommit()

			p := windowTestParams()
			p.PricingInventory = pricingMixed
			p.PricingContext = false
			res, err := store.traceWindowRepresentation(context.Background(), "org", p, false, traceWindowEnvelopeReserve+2048, true)
			require.NoError(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
			page := res.(map[string]any)
			require.Equal(t, traceMetricsWindowContract, page["contract"])
			require.NotContains(t, page["meta"].(map[string]any), "pricingContext")
		})

		// With PricingContext: returns 413 directly without fallback scans.
		t.Run("with_pricing_context_returns_413_directly", func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, false)
			mock.ExpectQuery("SELECT r.trace_id,r.span_count,r.source_bytes,r.max_bytes,").WillReturnRows(
				sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "max_bytes", "receipt", "expected"}).
					AddRow("cleanTrace", 4, 4096, 1024, []byte(multiGroupReceipt), 4),
			)
			mock.ExpectRollback()

			p := windowTestParams()
			p.PricingInventory = pricingMixed
			p.PricingContext = true
			res, err := store.traceWindowRepresentation(context.Background(), "org", p, false, traceWindowEnvelopeReserve+2048, true)
			require.ErrorIs(t, err, errTraceWindowPayloadBudget)
			require.Nil(t, res)
			w := httptest.NewRecorder()
			(&handler{}).writeBackendError(w, err)
			require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	})

	t.Run("pricing_groups_fallback_still_attaches_context", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, false, false)
		// pricingGroups sees a residual trace -> returns errPricingFallback.
		mock.ExpectQuery("SELECT r.trace_id,r.span_count,r.source_bytes,r.max_bytes,").WillReturnRows(
			sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "max_bytes", "receipt", "expected"}).
				AddRow("crossTrace", 1, 2048, 2048, nil, nil),
		)
		// Falls through to metrics-window with pricingTraceFilter + PricingContext.
		mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").WillReturnRows(
			sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(1, 1, 2048, 2048),
		)
		mock.ExpectQuery("SELECT trace_id,").WillReturnRows(
			windowSpanRows().AddRow("crossTrace", "child", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{}`, `[]`, `[]`, `{}`, "100000000", "100000001", 0),
		)
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow("crossTrace", 1, 2048, 2048),
		)
		mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,`).WillReturnRows(
			contextSpanRows().AddRow("crossTrace", "parent", "", "99000000", "99500000", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{"langfuse.observation.type":"GENERATION"}`, `{}`),
		)
		mock.ExpectCommit()

		p := windowTestParams()
		p.PricingInventory = pricingGroups
		p.PricingContext = true
		res, err := store.traceMetricsWindow(context.Background(), "org", p, false)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
		page := res.(map[string]any)
		require.Equal(t, traceMetricsWindowContract, page["contract"])
		meta := page["meta"].(map[string]any)
		require.Equal(t, "v1", meta["pricingContext"])
		require.EqualValues(t, 1, meta["contextSpanCount"])
		raw := page["raw"].([]map[string]any)
		require.Len(t, raw[0]["contextSpans"].([]map[string]any), 1)
	})
	t.Run("ordinary_mixed_and_inventory_without_context_header_byte_identical", func(t *testing.T) {
		ctxHash := strings.Repeat("a", 64)
		path := "/api/v1/ai-vision/traces/read-model/metrics-window?from=100&to=200&space_id=space&user=owner&agent_product=product&agent_uuid=agent&projection_context=" + ctxHash + "&raw=false"
		setup := func(mock sqlmock.Sqlmock) {
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, false)
			mock.ExpectQuery("SELECT r.trace_id,r.span_count,r.source_bytes,r.max_bytes,").WillReturnRows(
				sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "max_bytes", "receipt", "expected"}).
					AddRow("cleanTrace", 1, 2048, 2048, []byte(receiptJSON), 1).
					AddRow("crossTrace", 1, 2048, 2048, nil, nil),
			)
			mock.ExpectQuery("SELECT trace_id,.*trace_id IN").WillReturnRows(
				windowSpanRows().AddRow("crossTrace", "child", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{}`, `[]`, `[]`, `{}`, "100000000", "100000001", 0),
			)
			mock.ExpectCommit()
		}
		headers := map[string]string{
			"X-AIVision-Pricing-Inventory":      "1",
			"X-AIVision-Pricing-Representation": "mixed-v1",
		}
		first := runReadModelWindowHTTP(t, path, headers, setup)
		second := runReadModelWindowHTTP(t, path, map[string]string{
			"X-AIVision-Pricing-Inventory":      "1",
			"X-AIVision-Pricing-Representation": "mixed-v1",
			"X-AIVision-Pricing-Context":        "",
		}, setup)
		require.Equal(t, http.StatusOK, first.Code)
		require.Equal(t, first.Body.String(), second.Body.String())
		require.NotContains(t, first.Body.String(), "pricingContext")
		require.NotContains(t, first.Body.String(), "contextSpanCount")
		require.NotContains(t, first.Body.String(), "contextSpans")
	})

	t.Run("chunks_preflight_and_fetch_across_512_trace_batches", func(t *testing.T) {
		const totalTraces = pricingContextBatchSize + 1
		details := make([]map[string]any, 0, totalTraces)
		for i := 0; i < totalTraces; i++ {
			id := fmt.Sprintf("%032x", i+1)
			details = append(details, map[string]any{
				"traceId": id,
				"spans":   []map[string]any{{"span_id": "inwin"}},
			})
		}
		firstCrossing := fmt.Sprintf("%032x", 1)
		lastCrossing := fmt.Sprintf("%032x", totalTraces)

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		// Batch 1 (512 traces): only firstCrossing crosses boundary.
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow(firstCrossing, 1, 2048, 2048),
		)
		// Batch 2 (1 trace): lastCrossing crosses boundary.
		mock.ExpectQuery(`SELECT trace_id,COUNT\(\*\) AS span_count`).WillReturnRows(
			contextPreflightRows().AddRow(lastCrossing, 1, 2048, 2048),
		)
		// Single fetch batch for the 2 crossing traces (not all 513).
		mock.ExpectQuery(`SELECT trace_id,\s+span_id,\s+parent_span_id,`).WillReturnRows(
			contextSpanRows().
				AddRow(firstCrossing, "ctx1", "", "99000000", "99500000", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{"langfuse.observation.type":"GENERATION"}`, `{}`).
				AddRow(lastCrossing, "ctx2", "", "200000000", "200500000", `{"aivision.space.id":"space","aivision.agent.id":"agent"}`, `{"langfuse.observation.type":"EMBEDDING"}`, `{}`),
		)
		mock.ExpectCommit()

		tx, err := db.Begin()
		require.NoError(t, err)
		loaded, err := store.attachPricingContext(
			context.Background(), tx, "org", windowTestParams(), details,
			int64(totalTraces), int64(totalTraces*1024), newTraceWindowWireBudget(traceWindowPayloadLimit),
		)
		require.NoError(t, err)
		require.EqualValues(t, 2, loaded)
		require.NoError(t, tx.Commit())
		require.NoError(t, mock.ExpectationsWereMet())

		require.Len(t, details[0]["contextSpans"].([]map[string]any), 1)
		midCtx, ok := details[1]["contextSpans"].([]map[string]any)
		require.True(t, ok)
		require.NotNil(t, midCtx)
		require.Empty(t, midCtx)
		require.Len(t, details[totalTraces-1]["contextSpans"].([]map[string]any), 1)
	})

	t.Run("empty_context_framing_budget_fails_closed_before_preflight", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		mock.ExpectRollback()
		tx, err := db.Begin()
		require.NoError(t, err)
		// Budget has room for 0 context groups (only envelope reserve).
		_, err = store.attachPricingContext(
			context.Background(), tx, "org", windowTestParams(),
			[]map[string]any{{"traceId": "t1", "spans": []map[string]any{{"span_id": "s1"}}}},
			1, 1024, newTraceWindowWireBudget(traceWindowEnvelopeReserve),
		)
		require.ErrorIs(t, err, errTraceWindowPayloadBudget)
		require.NoError(t, tx.Rollback())
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestWindowWireBudgetCoversPricingContextHTTPEncoding(t *testing.T) {
	ctxSpan := map[string]any{
		"trace_id":             "cross",
		"span_id":              "parent",
		"parent_span_id":       "",
		"start_time_unix_nano": "1970-01-01T00:00:00.099Z",
		"end_time_unix_nano":   "1970-01-01T00:00:00.0995Z",
		"resource_attributes":  map[string]any{"aivision.space.id": "space", "aivision.agent.id": "agent"},
		"attributes":           map[string]any{"langfuse.observation.type": "GENERATION", "gen_ai.request.model": "gpt-4.1\u2028<>&"},
	}
	details := []map[string]any{
		{
			"traceId":      "cross",
			"spans":        []map[string]any{{"span_id": "child"}},
			"contextSpans": []map[string]any{ctxSpan},
		},
		{
			"traceId":      "verified-empty",
			"spans":        []map[string]any{{"span_id": "solo"}},
			"contextSpans": []map[string]any{},
		},
	}
	meta := map[string]any{
		"from": int64(100), "to": int64(200), "space_id": "space", "user": "owner",
		"agent_product": "product", "agent_uuid": "agent", "projection_context": strings.Repeat("a", 64),
		"raw": true, "traceCount": int64(2), "spanCount": int64(2), "rawSpanCount": int64(2),
		"projectedTraceCount": int64(0), "rawTraceCount": 2, "omittedAgentTraceCount": int64(0),
		"representation": "metrics-v1", "pricingContext": pricingContextVersion, "contextSpanCount": int64(1),
	}
	budget := newTraceWindowWireBudget(traceWindowPayloadLimit)
	for _, detail := range details {
		require.NoError(t, budget.addRawGroup(detail["traceId"].(string)))
		for _, span := range detail["spans"].([]map[string]any) {
			require.NoError(t, budget.addRow(span))
		}
		require.NoError(t, budget.addContextGroup())
		for _, span := range detail["contextSpans"].([]map[string]any) {
			require.NoError(t, budget.addRow(span))
		}
	}
	require.NoError(t, budget.validateEnvelope(meta))

	rec := httptest.NewRecorder()
	writeJSON(rec, http.StatusOK, traceWindowResponse(meta, []map[string]any{}, details))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"contextSpans":[]`)
	require.LessOrEqual(t, rec.Body.Len(), budget.used)
	require.LessOrEqual(t, budget.used, traceWindowPayloadLimit)
}

func mapKeys(m map[string]any) map[string]bool {
	out := make(map[string]bool, len(m))
	for k := range m {
		out[k] = true
	}
	return out
}
