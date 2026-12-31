package aivision

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/SigNoz/signoz/pkg/telemetrystore/oceanbasetelemetrystore"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/stretchr/testify/require"
)

func newTraceIsolationStore(t *testing.T) (*oceanBaseStore, tracePageIntegrationFixture) {
	t.Helper()
	db, prefix, org := newPreparedTraceListDB(t)
	ctx := context.Background()
	cfg := telemetrystore.NewConfigFactory().New().(telemetrystore.Config)
	cfg.Provider = "oceanbase"
	cfg.OceanBase.DSN = os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	cfg.OceanBase.TablePrefix = prefix
	settings := instrumentationtest.New().ToProviderSettings()
	backend, err := oceanbasetelemetrystore.New(ctx, settings, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backend.(interface{ Close() error }).Close()) })
	store := NewModule(settings, backend, nil, cfg).store
	f := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)}
	return store, f
}

func TestOceanBaseDiagnosisInputExcludesOnlyLocatedSpans(t *testing.T) {
	t.Setenv("AIVISION_DIAGNOSIS_STORAGE_KEY", "test-discovery")
	store, f := newTraceIsolationStore(t)
	h := NewHandler(&Module{store: store})
	root, output := f.pair("scope", 1)
	other, lookalike := f.pair("scope", 2)
	other.scope, other.resource["aivision.space.id"] = "elsewhere", "elsewhere"
	lookalike.parent = ""
	f.insert(t, []tracePageIntegrationSpan{root, output, other, lookalike})
	_, err := f.db.Exec("UPDATE "+f.table+" SET span_name='diagnosis_record', service_name='agentlens' WHERE span_id IN (?,?)", output.spanID, lookalike.spanID)
	require.NoError(t, err)
	_, err = f.db.Exec("UPDATE "+f.table+" SET agent_product='Pi' WHERE span_id=?", root.spanID)
	require.NoError(t, err)
	locations := telemetryTable(store.cfg.TablePrefix, "diagnosis_mixed")
	for _, key := range [][4]string{
		{f.org, "scope", output.traceID, output.spanID},
		{f.org, "elsewhere", lookalike.traceID, lookalike.spanID},
		{"other-org", "scope", lookalike.traceID, lookalike.spanID},
		{f.org, "scope", output.traceID, lookalike.spanID},
	} {
		_, err = f.db.Exec("INSERT INTO "+locations+" (org_id,space_id,trace_id,span_id) VALUES (?,?,?,?)", key[0], key[1], key[2], key[3])
		require.NoError(t, err)
	}

	read := func(path, extra string, diagnosis bool, result any) {
		t.Helper()
		url := fmt.Sprintf("/api/v1/ai-vision/traces%s?space_id=scope&from=%d&to=%d%s", path, f.start.UnixMilli(), f.start.Add(time.Minute).UnixMilli(), extra)
		if diagnosis {
			url += "&purpose=diagnosis_input"
		}
		req := httptest.NewRequest(http.MethodGet, url, nil)
		req = req.WithContext(authtypes.NewContextWithClaims(req.Context(), authtypes.Claims{OrgID: f.org}))
		res := httptest.NewRecorder()
		if path == "" {
			h.Traces(res, req)
		} else {
			h.TraceDetail(res, req)
		}
		require.Equal(t, http.StatusOK, res.Code, res.Body.String())
		require.Equal(t, diagnosis, res.Header().Get("X-AIVision-Trace-Purpose") == "diagnosis_input")
		envelope := struct {
			Data any `json:"data"`
		}{Data: result}
		require.NoError(t, json.Unmarshal(res.Body.Bytes(), &envelope))
	}
	// The first ID has only an output in the Codex scope. Filtering after
	// LIMIT would incorrectly consume the one available candidate slot.
	filter := "&agent_product=Codex&limit=1&orderBy=trace_id.asc"
	var page, raw nativeTraceListResponse
	read("", filter, true, &page)
	require.Equal(t, 1, page.Meta.TotalItems)
	require.Len(t, page.Data, 1)
	require.Equal(t, lookalike.traceID, page.Data[0]["trace_id"])
	read("", filter, false, &raw)
	require.Equal(t, 2, raw.Meta.TotalItems)
	require.Equal(t, output.traceID, raw.Data[0]["trace_id"])

	var count nativeTraceCountResponse
	read("/"+root.traceID, "&view=count", true, &count)
	require.EqualValues(t, 1, count.SpanCount)
	for _, view := range []string{"", "&view=preview", "&view=outline", "&media_view=1&bounded_content=1"} {
		var detail nativeTraceDetailResponse
		read("/"+root.traceID, view, true, &detail)
		require.Len(t, detail.Spans, 1)
		require.Equal(t, root.spanID, detail.Spans[0]["span_id"])
	}
	var history nativeTraceDetailResponse
	read("/"+root.traceID, "", false, &history)
	require.Len(t, history.Spans, 2)

	// Losing the locator must not silently turn a diagnosis read into a raw one.
	_, err = f.db.Exec("DROP TABLE " + locations)
	require.NoError(t, err)
	_, err = store.listTraces(context.Background(), f.org, nativeListParams{
		SpaceID: "scope", From: f.start.UnixMilli(), To: f.start.Add(time.Minute).UnixMilli(),
		Page: 1, Limit: 1, DiagnosisInput: true,
	})
	require.Error(t, err)
	read("", filter, false, &raw)
	require.Equal(t, 2, raw.Meta.TotalItems)
}

func TestOceanBaseTraceOutlineIsolatesOversizedSpan(t *testing.T) {
	ctx := context.Background()
	store, f := newTraceIsolationStore(t)
	db, org := f.db, f.org
	root, child := f.pair("scope", 1)
	child.attributes["gen_ai.input.messages"] = "small"
	_, withEvents := f.pair("scope", 2)
	_, withPayload := f.pair("scope", 3)
	withEvents.traceID, withEvents.parent, withEvents.start = root.traceID, root.spanID, child.start+1
	withPayload.traceID, withPayload.parent, withPayload.start = root.traceID, root.spanID, child.start+2
	f.insert(t, []tracePageIntegrationSpan{root, child, withEvents, withPayload})
	// Build large bodies in storage so the test never transfers them.
	for id, assignment := range map[string]string{
		root.spanID:        "attributes=JSON_OBJECT('gen_ai.input.messages',REPEAT('x',?))",
		withEvents.spanID:  "events=JSON_ARRAY(JSON_OBJECT('body',REPEAT('y',?)))",
		withPayload.spanID: "payload=JSON_OBJECT('attributes',JSON_OBJECT('gen_ai.output.messages',REPEAT('z',?)))",
	} {
		_, err := db.Exec("UPDATE "+f.table+" SET "+assignment+" WHERE org_id=? AND trace_id=? AND span_id=?", 33<<20, org, root.traceID, id)
		require.NoError(t, err)
	}
	params := nativeListParams{
		From: f.start.UnixMilli(), To: f.start.Add(time.Minute).UnixMilli(),
		SpaceID: "scope", User: "subject", AgentProduct: "Codex", TraceOutline: true,
		Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: "agent"}},
	}
	tree, err := store.getTraceDetail(ctx, org, root.traceID, params)
	require.NoError(t, err)
	require.Len(t, tree.Spans, 4)
	require.False(t, tree.FullPreviewAvailable)
	require.Equal(t, "span_payload_limit", tree.Spans[0]["contentUnavailableReason"])
	require.Equal(t, "clipped", tree.Spans[0]["outline_pricing_evidence"])
	require.Equal(t, root.spanID, tree.Spans[0]["span_id"])
	require.Equal(t, "agent", tree.Spans[0]["resource"].(map[string]any)["aivision.agent.id"])
	require.NotContains(t, tree.Spans[0]["attributes"], "gen_ai.input.messages")
	require.Contains(t, tree.Spans[0]["attributes"], "langfuse.trace.tags")
	require.Equal(t, root.spanID, tree.Spans[1]["parent_span_id"])
	require.NotContains(t, tree.Spans[1], "contentUnavailableReason")
	for _, span := range tree.Spans[2:] {
		require.Equal(t, "span_payload_limit", span["contentUnavailableReason"])
		require.Equal(t, "chat", span["attributes"].(map[string]any)["gen_ai.operation.name"])
		require.NotContains(t, span, "events")
		require.NotContains(t, span, "payload")
	}
	// Oversized events do not change pricing or environment evidence.
	require.Equal(t, "complete", tree.Spans[2]["outline_pricing_evidence"])
	require.Equal(t, "complete", tree.Spans[2]["outline_environment_evidence"])
	require.Equal(t, "clipped", tree.Spans[3]["outline_pricing_evidence"])
	require.Equal(t, "clipped", tree.Spans[3]["outline_environment_evidence"])

	params.TraceID = root.traceID
	params.TraceOutline = false
	params.SpanIDs = []string{child.spanID}
	batch, err := store.getSpanBatch(ctx, org, params)
	require.NoError(t, err)
	require.Len(t, batch.Spans, 1)
	require.Equal(t, "small", batch.Spans[0]["attributes"].(map[string]any)["gen_ai.input.messages"])
	require.Equal(t, tree.Spans[1]["source_row_revision"], batch.Spans[0]["source_row_revision"])
	params.SpanIDs = []string{root.spanID}
	_, err = store.getSpanBatch(ctx, org, params)
	require.ErrorIs(t, err, errTraceWindowPayloadBudget)
	params.SpanIDs = []string{child.spanID, root.spanID}
	_, err = store.getSpanBatch(ctx, org, params)
	require.ErrorIs(t, err, errTraceWindowPayloadBudget)
	params.Filters[0].Value = "another-agent"
	empty, err := store.getSpanBatch(ctx, org, params)
	require.NoError(t, err)
	require.Empty(t, empty.Spans)
}

// Exercise the actual stored byte count, including the per-Span overhead.
func TestOceanBaseTraceOutlineByteBoundary(t *testing.T) {
	ctx := context.Background()
	store, f := newTraceIsolationStore(t)
	db, org := f.db, f.org
	root, child := f.pair("scope", 1)
	_, last := f.pair("scope", 2)
	last.traceID, last.parent, last.start = root.traceID, root.spanID, child.start+1
	f.insert(t, []tracePageIntegrationSpan{root, child, last})
	for i, id := range []string{root.spanID, child.spanID, last.spanID} {
		var base int
		_, err := db.Exec("UPDATE "+f.table+" SET events=JSON_ARRAY('') WHERE span_id=?", id)
		require.NoError(t, err)
		sizeSQL := "SELECT " + nativeSpanSourceBytesSQL() + " FROM " + f.table + " WHERE span_id=?"
		require.NoError(t, db.QueryRow(sizeSQL, id).Scan(&base))
		target := (32 << 20) + i - 1
		_, err = db.Exec("UPDATE "+f.table+" SET events=JSON_ARRAY(REPEAT('x',?)) WHERE span_id=?", target-base, id)
		require.NoError(t, err)
		var stored int
		require.NoError(t, db.QueryRow(sizeSQL, id).Scan(&stored))
		require.Equal(t, target, stored)
	}
	params := nativeListParams{From: f.start.UnixMilli(), To: f.start.Add(time.Minute).UnixMilli(), SpaceID: "scope", User: "subject", AgentProduct: "Codex", TraceOutline: true}
	tree, err := store.getTraceDetail(ctx, org, root.traceID, params)
	require.NoError(t, err)
	require.Len(t, tree.Spans, 3)
	params.TraceOutline = false
	params.TraceID = root.traceID
	for i, span := range tree.Spans {
		params.SpanIDs = []string{span["span_id"].(string)}
		batch, err := store.getSpanBatch(ctx, org, params)
		if i == 2 {
			require.Equal(t, "span_payload_limit", span["contentUnavailableReason"])
			require.ErrorIs(t, err, errTraceWindowPayloadBudget)
			continue
		}
		require.NotContains(t, span, "contentUnavailableReason")
		require.NoError(t, err)
		require.Len(t, batch.Spans, 1)
	}
}
