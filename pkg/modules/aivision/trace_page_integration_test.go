package aivision

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/SigNoz/signoz/pkg/telemetrystore/oceanbasetelemetrystore"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/require"
)

// This test executes the production handler and SQL against OceanBase. It only
// creates, writes and drops its own uniquely named copy of the traces table.
// Run with SIGNOZ_TEST_OCEANBASE_DSN pointing to a schema with signoz_traces.
// Optionally set SIGNOZ_TEST_AIVISION_BACKEND and SIGNOZ_TEST_NATIVE_PYTHON to
// compare the same fixtures with AI Vision's NativeTraceWindow implementation.
func TestOceanBaseNativeTracePage(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set SIGNOZ_TEST_OCEANBASE_DSN for a real OceanBase integration test")
	}
	ctx := context.Background()
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	prefix := "sn_page_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	table := "`" + prefix + "_traces`"
	_, err = db.ExecContext(ctx, "CREATE TABLE "+table+" LIKE `signoz_traces`")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.ExecContext(context.Background(), "DROP TABLE "+table)
		require.NoError(t, err)
	})
	cfg := telemetrystore.NewConfigFactory().New().(telemetrystore.Config)
	cfg.Provider = "oceanbase"
	cfg.OceanBase.DSN = dsn
	cfg.OceanBase.TablePrefix = prefix
	settings := instrumentationtest.New().ToProviderSettings()
	backend, err := oceanbasetelemetrystore.New(ctx, settings, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backend.(interface{ Close() error }).Close()) })
	require.NoError(t, ingest.InitializeTracePageDimensions(ctx, db, prefix))
	h := NewHandler(NewModule(settings, backend, nil, cfg))
	var lastWire string
	fixture := tracePageIntegrationFixture{
		db: db, table: table, org: valuer.GenerateUUID().StringValue(),
		start: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), lastWire: &lastWire,
	}
	query := func(t *testing.T, scope string, extra url.Values) map[string]any {
		t.Helper()
		status, payload := fixture.call(t, h.TracePage, scope, extra)
		require.Equal(t, http.StatusOK, status, payload)
		require.Equal(t, "success", payload["status"], payload)
		result, ok := payload["data"].(map[string]any)
		require.True(t, ok, payload)
		meta, ok := result["meta"].(map[string]any)
		require.True(t, ok, result)
		require.Equal(t, "native-trace-page-v1", meta["contract"])
		require.Equal(t, true, meta["complete"])
		return result
	}

	t.Run("agent_trace_list_excludes_only_diagnosis_output_traces", func(t *testing.T) {
		const space = "agent-trace-list"
		span := func(index int, name, service, resourceService string) tracePageIntegrationSpan {
			root, _ := fixture.pair(space, index)
			root.name, root.service = name, service
			root.start += int64(index * 1000)
			if resourceService != "" {
				root.resource["service.name"] = resourceService
			}
			root.attributes["record.body"] = "opaque body"
			root.attributes["job_uuid"] = "job"
			root.attributes["task_uuid"] = "task"
			root.resource["ant.agent.env"] = "local"
			return root
		}
		result := span(9, "diagnosis_record", "agentlens", "agentlens")
		result.resource["ant.agent.env"] = "internal"
		stats := span(8, "task_stats", "agentlens", "")
		stats.resource["ant.agent.env"] = "internal"
		sameName := span(7, "diagnosis_record", "codex", "codex")
		mixed := span(6, "diagnosis_record", "", "agentlens")
		_, tool := fixture.pair(space, 6)
		blank := span(5, "task_stats", "", "agentlens")
		blank.attributes["task_uuid"] = "\u00a0\u2002\t\n\u001c"
		conflict := span(4, "diagnosis_record", "codex", "agentlens")
		number := span(3, "diagnosis_record", "agentlens", "agentlens")
		number.attributes["record.body"] = 42
		missing := span(2, "task_stats", "agentlens", "agentlens")
		delete(missing.attributes, "job_uuid")
		fixture.insert(t, []tracePageIntegrationSpan{result, stats, sameName, mixed, tool, blank, conflict, number, missing})

		ordinary := query(t, space, nil)
		require.Len(t, tracePageIntegrationItems(t, ordinary), 8)
		require.NotContains(t, ordinary["meta"], "purpose")
		params := url.Values{"purpose": {agentTraceListPurpose}, "limit": {"1"}}
		first := query(t, space, params)
		meta := first["meta"].(map[string]any)
		require.Equal(t, agentTraceListPurpose, meta["purpose"])
		require.EqualValues(t, 6, meta["totalItems"])
		require.EqualValues(t, 6, meta["totalPages"])
		require.Equal(t, []string{sameName.traceID}, tracePageIntegrationIDs(t, first))
		require.Equal(t, map[string]int{"local": 6}, tracePageIntegrationFacet(t, first, "env"))

		params.Set("limit", "6")
		all := query(t, space, params)
		require.Equal(t, []string{missing.traceID, number.traceID, conflict.traceID, blank.traceID, mixed.traceID, sameName.traceID}, tracePageIntegrationIDs(t, all))
		params.Set("trace_id", result.traceID)
		empty := query(t, space, params)
		require.Equal(t, agentTraceListPurpose, empty["meta"].(map[string]any)["purpose"])
		require.Empty(t, tracePageIntegrationItems(t, empty))
	})

	t.Run("bounded_small_preview_and_append", func(t *testing.T) {
		const space = "preview"
		root, child := fixture.pair(space, 1)
		root.attributes["langfuse.observation.input"] = "small preview body"
		other := child
		other.scope = "other-space"
		other.spanID = "fffffffffffffff1"
		other.attributes = map[string]any{"langfuse.observation.input": strings.Repeat("x", maxTracePreviewSourceBytes)}
		fixture.insert(t, []tracePageIntegrationSpan{root, child, other})

		read := func(view string, media bool, expectedStatus int) nativeTraceDetailResponse {
			t.Helper()
			params := url.Values{
				"from": {strconv.FormatInt(fixture.start.UnixMilli(), 10)}, "to": {strconv.FormatInt(fixture.start.Add(time.Minute).UnixMilli(), 10)},
				"view": {view}, "space_id": {space}, "agent_product": {"Codex"}, "user": {"subject"},
				"filters": {`[{"field":"resource.attributes.aivision.agent.id","op":"=","value":"agent"}]`},
			}
			if media {
				params.Set("media_view", "1")
			}
			request := httptest.NewRequest(http.MethodGet, "/api/v1/ai-vision/traces/"+root.traceID+"?"+params.Encode(), nil)
			request = request.WithContext(authtypes.NewContextWithClaims(ctx, authtypes.Claims{OrgID: fixture.org}))
			response := httptest.NewRecorder()
			h.TraceDetail(response, request)
			require.Equal(t, expectedStatus, response.Code, response.Body.String())
			if expectedStatus != http.StatusOK {
				require.Less(t, response.Body.Len(), 1024)
				return nativeTraceDetailResponse{}
			}
			var body struct{ Data nativeTraceDetailResponse }
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
			return body.Data
		}

		outline := read("outline", true, http.StatusOK)
		require.True(t, outline.FullPreviewAvailable)
		require.Len(t, outline.Spans, 2)
		require.NotContains(t, outline.Spans[0], "payload")
		ordinary := read("", false, http.StatusOK)
		preview := read("preview", true, http.StatusOK)
		require.Equal(t, "preview", preview.View)
		for i, span := range preview.Spans {
			revision := span["source_row_revision"]
			require.IsType(t, "", revision)
			require.NotEmpty(t, revision)
			require.Equal(t, outline.Spans[i]["source_row_revision"], revision)
			delete(span, "source_row_revision")
		}
		require.Equal(t, ordinary.Spans, preview.Spans)
		require.Equal(t, "small preview body", preview.Spans[0]["attributes"].(map[string]any)["langfuse.observation.input"])
		require.NotContains(t, preview.Spans[0], "preview_count")

		// An upsert changes only usage. The outline and the selected-body
		// reader must observe the same new revision without changing span IDs.
		_, err := db.Exec("UPDATE "+table+" SET attributes=JSON_SET(attributes, '$.\"gen_ai.usage.total_tokens\"', 42) WHERE org_id=? AND space_id=? AND trace_id=? AND span_id=?",
			fixture.org, space, root.traceID, root.spanID)
		require.NoError(t, err)
		batch, err := NewModule(settings, backend, nil, cfg).store.getSpanBatch(ctx, fixture.org, nativeListParams{
			TraceID: root.traceID, SpanIDs: []string{root.spanID}, SpaceID: space,
			From: fixture.start.UnixMilli(), To: fixture.start.Add(time.Minute).UnixMilli(),
		})
		require.NoError(t, err)
		require.Len(t, batch.Spans, 1)
		next := read("outline", true, http.StatusOK)
		require.NotEqual(t, outline.Spans[0]["source_row_revision"], next.Spans[0]["source_row_revision"])
		require.Equal(t, next.Spans[0]["source_row_revision"], batch.Spans[0]["source_row_revision"])
		require.Equal(t, next.Spans[1]["source_row_revision"], outline.Spans[1]["source_row_revision"])

		// Small on-row media references may point to large separately stored
		// originals. Raw preview must refuse before restoring those originals.
		media := child
		media.spanID = "fffffffffffffff2"
		media.attributes = map[string]any{ingest.MediaOriginalsAttribute: map[string]any{"key": strings.Repeat("a", 64)}}
		fixture.insert(t, []tracePageIntegrationSpan{media})
		read("preview", false, http.StatusRequestEntityTooLarge)
		read("preview", true, http.StatusOK)

		// The trace grew after its eligible outline. The guarded query now
		// emits a budget error without returning the oversized body to Go.
		giant := other
		giant.scope = space
		giant.spanID = "fffffffffffffff3"
		fixture.insert(t, []tracePageIntegrationSpan{giant})
		read("preview", true, http.StatusRequestEntityTooLarge)
		outline = read("outline", true, http.StatusOK)
		require.False(t, outline.FullPreviewAvailable)
		require.Len(t, outline.Spans, 4)
	})

	t.Run("no_preview_sdk_updates", func(t *testing.T) {
		const space = "sdk-updates"
		root, child := fixture.pair(space, 1)
		root.attributes["langfuse.observation.input"] = strings.Repeat("x", maxTracePreviewSourceBytes)
		root.attributes["gen_ai.user.id"] = "probe-user"
		root.attributes["langfuse.trace.tags"] = []string{"probe-tag", "second"}
		child.attributes["langfuse.user.id"] = "current"
		clear := child
		clear.spanID = "fffffffffffffff4"
		clear.attributes = map[string]any{"gen_ai.user.id": nil, "user.id": "shadowed", "langfuse.trace.tags": nil}
		wide := child
		wide.spanID = "fffffffffffffff5"
		wide.attributes = map[string]any{"user.id": strings.Repeat("界", 171), "langfuse.trace.tags": []string{strings.Repeat("界", 1366)}}
		fixture.insert(t, []tracePageIntegrationSpan{root, child, clear, wide})
		// Legacy rows can wrap the span payload in a JSON string. Normalized
		// attributes overwrite individual legacy keys, including with null.
		payload, err := json.Marshal(`{"attributes":{"langfuse.user.id":"old","user.id":9007199254740993,"langfuse.trace.tags":"[\"historical\"]"}}`)
		require.NoError(t, err)
		_, err = db.Exec("UPDATE "+table+" SET payload=? WHERE trace_id=? AND span_id IN (?,?) AND space_id=?",
			string(payload), root.traceID, child.spanID, clear.spanID, space)
		require.NoError(t, err)

		params := nativeListParams{From: fixture.start.UnixMilli(), To: fixture.start.Add(time.Minute).UnixMilli(),
			SpaceID: space, User: "subject", AgentProduct: "Codex", TraceOutline: true,
			Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: "agent"}},
		}
		store := NewModule(settings, backend, nil, cfg).store
		outline, err := store.getTraceDetail(ctx, fixture.org, root.traceID, params)
		require.NoError(t, err)
		require.False(t, outline.FullPreviewAvailable)
		require.Len(t, outline.Spans, 4)
		attrs := map[string]map[string]any{}
		for _, span := range outline.Spans {
			require.NotContains(t, span, "payload")
			attributes := span["attributes"].(map[string]any)
			require.NotContains(t, attributes, "langfuse.observation.input")
			attrs[span["span_id"].(string)] = attributes
		}
		require.Equal(t, "probe-user", attrs[root.spanID]["gen_ai.user.id"])
		require.Equal(t, []any{"probe-tag", "second"}, attrs[root.spanID]["langfuse.trace.tags"])
		require.NotContains(t, attrs[root.spanID], "user.id")
		require.Equal(t, "current", attrs[child.spanID]["langfuse.user.id"])
		require.Equal(t, json.Number("9007199254740993"), attrs[child.spanID]["user.id"])
		require.Equal(t, `["historical"]`, attrs[child.spanID]["langfuse.trace.tags"])
		require.NotContains(t, attrs[child.spanID], "gen_ai.user.id")
		require.Equal(t, "shadowed", attrs[clear.spanID]["user.id"])
		for _, tc := range []struct{ id, key string }{
			{clear.spanID, "gen_ai.user.id"}, {clear.spanID, "langfuse.trace.tags"},
			{wide.spanID, "user.id"}, {wide.spanID, "langfuse.trace.tags"},
		} {
			require.Contains(t, attrs[tc.id], tc.key)
			require.Nil(t, attrs[tc.id][tc.key])
		}
	})

	t.Run("compact_outline_above_4096", func(t *testing.T) {
		const space = "compact-outline"
		root, child := fixture.pair(space, 1)
		spans := []tracePageIntegrationSpan{root}
		for i := 0; i < 4096; i++ {
			child.spanID = fmt.Sprintf("%016x", i+100)
			spans = append(spans, child)
		}
		fixture.insert(t, spans)
		store := NewModule(settings, backend, nil, cfg).store
		params := nativeListParams{
			From: fixture.start.UnixMilli(), To: fixture.start.Add(time.Minute).UnixMilli(),
			SpaceID: space, User: "subject", AgentProduct: "Codex", TraceOutline: true,
			Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: "agent"}},
		}
		outline, err := store.getTraceDetail(ctx, fixture.org, root.traceID, params)
		require.NoError(t, err)
		require.Equal(t, "outline", outline.View)
		require.False(t, outline.FullPreviewAvailable)
		count, err := store.getTraceSpanCount(ctx, fixture.org, root.traceID, params)
		require.NoError(t, err)
		require.EqualValues(t, 4097, count.SpanCount)
		require.Len(t, outline.Spans, 4097)
		ids := make(map[string]bool, len(outline.Spans))
		for _, span := range outline.Spans {
			ids[span["span_id"].(string)] = true
			require.NotContains(t, span, "payload")
		}
		for _, span := range spans {
			require.True(t, ids[span.spanID], "missing span %s", span.spanID)
		}
	})

	for _, count := range []int{211, 1000} {
		t.Run(fmt.Sprintf("stable_pages_%d", count), func(t *testing.T) {
			scope := fmt.Sprintf("scale-%d", count)
			spans := make([]tracePageIntegrationSpan, 0, 2*count)
			for i := 0; i < count; i++ {
				root, child := fixture.pair(scope, i)
				// All traces tie on their timestamp. Paging must use trace ID as
				// a secondary sort, in the same direction as the primary key.
				root.resource["ant.agent.env"] = "prod"
				child.resource["ant.agent.env"] = "test"
				child.resource["ant.agent.scene"] = "coding"
				root.resource["ant.username"] = "subject"
				spans = append(spans, root, child)
			}
			fixture.insert(t, spans)
			seen := map[string]bool{}
			const limit = 20
			for page := 1; page <= (count+limit-1)/limit; page++ {
				result := query(t, scope, url.Values{"page": {strconv.Itoa(page)}, "limit": {"20"}})
				meta := result["meta"].(map[string]any)
				require.EqualValues(t, count, meta["totalItems"])
				require.EqualValues(t, (count+limit-1)/limit, meta["totalPages"])
				items := tracePageIntegrationItems(t, result)
				for index, item := range items {
					id := item["traceId"].(string)
					require.Equal(t, fmt.Sprintf("%032x", count-1-(page-1)*limit-index), id)
					require.False(t, seen[id], "trace repeated across stable pages")
					seen[id] = true
					require.EqualValues(t, 2, item["spanCount"])
					require.Len(t, item["spans"], 2, "page must carry complete traces")
				}
				require.Less(t, len(lastWire), 24*1024*1024, "wire response must fit the checked page budget")
				require.Equal(t, map[string]int{"prod": count, "test": count}, tracePageIntegrationFacet(t, result, "env"))
				require.Equal(t, map[string]int{"coding": count}, tracePageIntegrationFacet(t, result, "scene"))
				if page <= 2 {
					tracePageIntegrationOracle(t, scope, spans, map[string]any{"page": page}, result)
				}
			}
			require.Len(t, seen, count)
			ascending := query(t, scope, url.Values{"orderBy": {"start_time_unix_nano.asc"}, "limit": {"20"}})
			for i, item := range tracePageIntegrationItems(t, ascending) {
				require.Equal(t, fmt.Sprintf("%032x", i), item["traceId"])
			}
			outOfRange := query(t, scope, url.Values{"page": {"999"}})
			require.Empty(t, tracePageIntegrationItems(t, outOfRange))
			require.EqualValues(t, count, outOfRange["meta"].(map[string]any)["totalItems"])
			tracePageIntegrationOracle(t, scope, spans, map[string]any{"page": 999}, outOfRange)
		})
	}

	t.Run("cross_span_predicates_and_resource_username", func(t *testing.T) {
		scope := "cross-span"
		root, child := fixture.pair(scope, 1)
		root.resource["ant.agent.env"] = "prod"
		child.resource["ant.agent.scene"] = "coding"
		root.attributes["ant.username"] = "spoofed"
		child.resource["ant.username"] = "subject"
		nullRoot, nullChild := fixture.pair(scope, 2)
		nullRoot.resource["ant.agent.env"] = "test"
		nullRoot.attributes["ant.username"] = "spoofed"
		nullChild.resource["ant.username"] = nil
		spans := []tracePageIntegrationSpan{root, child, nullRoot, nullChild}
		fixture.insert(t, spans)
		cases := []struct {
			name    string
			filters []nativeFilter
			want    []string
		}{
			{"different_spans", []nativeFilter{{Field: "resource.attributes.ant.agent.env", Op: "=", Value: "prod"}, {Field: "resource.attributes.ant.agent.scene", Op: "=", Value: "coding"}}, []string{root.traceID}},
			{"negative_all_spans", []nativeFilter{{Field: "resource.attributes.ant.agent.env", Op: "!=", Value: "prod"}}, []string{nullRoot.traceID}},
			{"not_in", []nativeFilter{{Field: "resource.attributes.ant.agent.env", Op: "not_in", Value: []string{"prod", "test"}}}, []string{}},
			{"resource_username", []nativeFilter{{Field: "attributes.ant.username", Op: "=", Value: "subject"}}, []string{root.traceID}},
			{"attribute_spoof_ignored", []nativeFilter{{Field: "attributes.ant.username", Op: "=", Value: "spoofed"}}, []string{}},
			{"explicit_null_username", []nativeFilter{{Field: "attributes.ant.username", Op: "IS_NULL"}}, []string{nullRoot.traceID}},
		}
		for _, test := range cases {
			t.Run(test.name, func(t *testing.T) {
				filters, err := json.Marshal(test.filters)
				require.NoError(t, err)
				result := query(t, scope, url.Values{"filters": {string(filters)}})
				require.Equal(t, test.want, tracePageIntegrationIDs(t, result))
				tracePageIntegrationOracle(t, scope, spans, map[string]any{"filters": test.filters}, result)
			})
		}
		all := query(t, scope, nil)
		require.Equal(t, map[string]int{"subject": 1}, tracePageIntegrationFacet(t, all, "username"))
		filtered := query(t, scope, url.Values{"env": {"prod"}, "scene": {"coding"}, "username": {"subject"}})
		require.Equal(t, []string{root.traceID}, tracePageIntegrationIDs(t, filtered))
		require.Equal(t, map[string]int{"prod": 1}, tracePageIntegrationFacet(t, filtered, "env"), "trace facets retain their own dimension filter")
		require.Len(t, tracePageIntegrationItems(t, filtered)[0]["spans"], 2, "matching child predicates must not discard root spans")
	})

	t.Run("canonical_tag_updates_and_facets", func(t *testing.T) {
		scope := "tag-updates"
		root, child := fixture.pair(scope, 1)
		root.resource["ant.agent.env"] = "prod"
		root.attributes["langfuse.trace.tags"] = []string{"old"}
		child.attributes["langfuse.trace.tags"] = []string{"new", "shared", "new"}
		child.end = root.end + 1
		nullRoot, nullChild := fixture.pair(scope, 2)
		nullRoot.attributes["langfuse.trace.tags"] = []string{"old"}
		nullChild.attributes["langfuse.trace.tags"] = nil
		nullChild.end = nullRoot.end + 1
		encodedRoot, encodedChild := fixture.pair(scope, 3)
		encodedRoot.attributes["langfuse.trace.tags"] = `["encoded"]`
		// Completion order wins over start order: a root may complete last.
		lastRoot, lastChild := fixture.pair(scope, 4)
		lastRoot.attributes["langfuse.trace.tags"] = []string{"root-last"}
		lastChild.attributes["langfuse.trace.tags"] = []string{"child-early"}
		lastRoot.end = lastChild.end + 1
		spacedRoot, spacedChild := fixture.pair(scope, 5)
		spacedRoot.attributes["langfuse.trace.tags"] = []string{" padded "}
		spans := []tracePageIntegrationSpan{root, child, nullRoot, nullChild, encodedRoot, encodedChild, lastRoot, lastChild, spacedRoot, spacedChild}
		fixture.insert(t, spans)
		all := query(t, scope, nil)
		require.Equal(t, map[string]int{"new": 1, "shared": 1, "encoded": 1, "root-last": 1, " padded ": 1}, tracePageIntegrationFacet(t, all, "tags"))
		tracePageIntegrationOracle(t, scope, spans, map[string]any{}, all)
		selected := query(t, scope, url.Values{"tags": {`["missing","new"]`}})
		require.Equal(t, []string{root.traceID}, tracePageIntegrationIDs(t, selected), "tag multiselect uses OR")
		require.Equal(t, map[string]int{"new": 1, "shared": 1}, tracePageIntegrationFacet(t, selected, "tags"))
		tracePageIntegrationOracle(t, scope, spans, map[string]any{"tags": []string{"missing", "new"}}, selected)
		cleared := query(t, scope, url.Values{"tags": {`["old"]`}})
		require.Empty(t, tracePageIntegrationIDs(t, cleared), "explicit null and later updates clear old tags")
		emptyTags := query(t, scope, url.Values{"tags": {`[]`}})
		require.Equal(t, tracePageIntegrationIDs(t, all), tracePageIntegrationIDs(t, emptyTags))
		spaced := query(t, scope, url.Values{"tags": {`[" padded "]`}})
		require.Equal(t, []string{spacedRoot.traceID}, tracePageIntegrationIDs(t, spaced))
		tracePageIntegrationOracle(t, scope, spans, map[string]any{"tags": []string{" padded "}}, spaced)
	})

	t.Run("page_span_total_does_not_consume_per_trace_cap", func(t *testing.T) {
		scope := "span-cap"
		firstRoot, firstChild := fixture.pair(scope, 1)
		secondRoot, secondChild := fixture.pair(scope, 2)
		fixture.insert(t, []tracePageIntegrationSpan{firstRoot, firstChild, secondRoot, secondChild})
		limited := cfg
		limited.OceanBase.MaxResultRows = 2
		handler := NewHandler(NewModule(settings, backend, nil, limited))
		status, payload := fixture.call(t, handler.TracePage, scope, nil)
		require.Equal(t, http.StatusOK, status, payload)
		result := payload["data"].(map[string]any)
		require.Equal(t, true, result["meta"].(map[string]any)["complete"])
		require.Len(t, tracePageIntegrationItems(t, result), 2)
		for _, item := range tracePageIntegrationItems(t, result) {
			require.Len(t, item["spans"], 2)
		}
		third := secondChild
		third.spanID = "0000000000ff0001"
		fixture.insert(t, []tracePageIntegrationSpan{third})
		status, payload = fixture.call(t, handler.TracePage, scope, nil)
		require.GreaterOrEqual(t, status, 400, payload)
		require.NotEqual(t, "success", payload["status"], "a trace above the configured cap must fail rather than truncate")
	})

	t.Run("exact_nanoseconds_and_like_literals", func(t *testing.T) {
		scope := "exact-values"
		root, child := fixture.pair(scope, 1)
		root.resource["ant.agent.env"] = `prod_A\B`
		child.attributes["exact_int64"] = int64(9223372036854775807)
		otherRoot, otherChild := fixture.pair(scope, 2)
		otherRoot.resource["ant.agent.env"] = `prodXA\B`
		spans := []tracePageIntegrationSpan{root, child, otherRoot, otherChild}
		fixture.insert(t, spans)
		for _, filter := range []nativeFilter{
			{Field: "start_time_unix_nano", Op: "=", Value: fixture.start.UnixNano()},
			{Field: "start_time_unix_nano", Op: ">=", Value: fixture.start.UnixNano() + 1},
			{Field: "end_time_unix_nano", Op: "=", Value: child.end},
			{Field: "duration_ms", Op: ">", Value: 1000},
			{Field: "resource.attributes.ant.agent.env", Op: "LIKE", Value: `%_A\B`},
			{Field: "resource.attributes.ant.agent.env", Op: "LIKE", Value: `%_a\b`},
		} {
			filters := []nativeFilter{filter}
			encoded, err := json.Marshal(filters)
			require.NoError(t, err)
			result := query(t, scope, url.Values{"filters": {string(encoded)}})
			tracePageIntegrationOracle(t, scope, spans, map[string]any{"filters": filters}, result)
			switch {
			case filter.Op == ">=" || filter.Value == `%_a\b`:
				require.Empty(t, tracePageIntegrationIDs(t, result))
			case filter.Op == "LIKE":
				require.Equal(t, []string{root.traceID}, tracePageIntegrationIDs(t, result))
			default:
				require.Len(t, tracePageIntegrationItems(t, result), 2)
			}
			if len(tracePageIntegrationItems(t, result)) > 0 {
				require.Contains(t, lastWire, `"exact_int64":9223372036854775807`, "trace page wire must preserve int64 attribute values")
				require.Contains(t, lastWire, `2026-10-01T00:00:00.000000001Z`, "trace page wire must preserve nanosecond timestamps")
			}
		}
	})

	t.Run("invalid_identity_outside_page_fails", func(t *testing.T) {
		for _, kind := range []string{"mixed-agent", "missing-agent", "foreign-space"} {
			t.Run(kind, func(t *testing.T) {
				scope := "invalid-" + kind
				badRoot, badChild := fixture.pair(scope, 0)
				switch kind {
				case "mixed-agent":
					badChild.resource["aivision.agent.id"] = "other-agent"
				case "missing-agent":
					delete(badChild.resource, "aivision.agent.id")
				case "foreign-space":
					badChild.resource["aivision.space.id"] = "other-space"
				}
				goodRoot, goodChild := fixture.pair(scope, 1)
				fixture.insert(t, []tracePageIntegrationSpan{badRoot, badChild, goodRoot, goodChild})
				status, payload := fixture.call(t, h.TracePage, scope, url.Values{"limit": {"1"}})
				require.GreaterOrEqual(t, status, 400, payload)
				require.NotEqual(t, "success", payload["status"], "scope failures cannot trigger compatibility fallback")
			})
		}
	})

	t.Run("empty_window_and_explicit_unsupported", func(t *testing.T) {
		empty := query(t, "empty", nil)
		require.Empty(t, tracePageIntegrationItems(t, empty))
		require.EqualValues(t, 0, empty["meta"].(map[string]any)["totalItems"])
		for _, extra := range []url.Values{
			{"orderBy": {"total_tokens.desc"}},
			{"filters": {`[{"field":"total_tokens","op":">","value":0}]`}},
			{"searchType": {"input"}, "keyword": {"hello"}},
		} {
			status, payload := fixture.call(t, h.TracePage, "scale-211", extra)
			require.Equal(t, http.StatusOK, status, payload)
			data := payload["data"].(map[string]any)
			require.Equal(t, false, data["supported"])
			require.NotEmpty(t, data["reason"])
			require.Nil(t, data["meta"], "unsupported queries must not claim complete results")
		}
	})

	t.Run("safe_large_page_uses_encoded_size_bound", func(t *testing.T) {
		// Two ordinary 3 MiB inputs fit the 24 MiB page contract. A blanket
		// six-times source multiplier rejects them despite minimal escaping.
		scope := "large-safe-page"
		first, _ := fixture.pair(scope, 7001)
		second, _ := fixture.pair(scope, 7002)
		body := strings.Repeat("x", 3*1024*1024)
		first.attributes["gen_ai.input.messages"] = body
		second.attributes["gen_ai.input.messages"] = body
		fixture.insert(t, []tracePageIntegrationSpan{first, second})
		result := query(t, scope, nil)
		require.EqualValues(t, 2, result["meta"].(map[string]any)["totalItems"])
		items := tracePageIntegrationItems(t, result)
		require.Len(t, items, 2)
		for _, item := range items {
			spans := item["spans"].([]any)
			require.Len(t, spans, 1)
			attributes := spans[0].(map[string]any)["attributes"].(map[string]any)
			require.Equal(t, body, attributes["gen_ai.input.messages"])
		}
		require.Less(t, len(lastWire), 24*1024*1024)
	})

	t.Run("decoded_resource_alias_over_budget_returns_413", func(t *testing.T) {
		// The fixture stores no duplicated payload. Two 7 MiB resources fit
		// the SQL envelope, but the legacy resource aliases make the final
		// successful HTTP body exceed 28 MiB. Preflight alone cannot prove it.
		scope := "large-resource-alias"
		first, _ := fixture.pair(scope, 7051)
		second, _ := fixture.pair(scope, 7052)
		for _, span := range []*tracePageIntegrationSpan{&first, &second} {
			span.resource["large.resource"] = strings.Repeat("x", 7<<20)
		}
		fixture.insert(t, []tracePageIntegrationSpan{first, second})
		var storedBound int64
		require.NoError(t, db.QueryRow("SELECT SUM(page_wire_bytes_v1) FROM "+table+" WHERE org_id=? AND space_id=?", fixture.org, scope).Scan(&storedBound))
		require.Less(t, storedBound+4096, int64(24<<20), "the stored preflight must admit this regression fixture")
		status, payload := fixture.call(t, h.TracePage, scope, nil)
		require.Equal(t, http.StatusRequestEntityTooLarge, status)
		require.Equal(t, "error", payload["status"])
		require.NotContains(t, payload, "data", "a capacity failure must not return partial Traces")
		require.Less(t, len(lastWire), 4096)
	})

	t.Run("stored_wire_bound_covers_escaping_and_updates", func(t *testing.T) {
		scope := "wire-escaping"
		span, _ := fixture.pair(scope, 7101)
		fixture.insert(t, []tracePageIntegrationSpan{span})
		for _, value := range []string{
			strings.Repeat("plain", 8192),
			strings.Repeat("\x00\x01\b\f\n\r\t\\\"", 8192),
			strings.Repeat("中文😀<>&\u2028\u2029", 8192),
		} {
			var buf bytes.Buffer
			encoder := json.NewEncoder(&buf)
			encoder.SetEscapeHTML(false)
			require.NoError(t, encoder.Encode(map[string]any{"text": value, "null": nil, "integer": int64(9223372036854775807)}))
			_, err := db.Exec("UPDATE "+table+" SET span_name=?,status_message=?,attributes=? WHERE trace_id=?", string([]rune(value)[:100]), string([]rune(value)[:10000]), strings.TrimSpace(buf.String()), span.traceID)
			require.NoError(t, err)
			var bound, sqlBytes int64
			require.NoError(t, db.QueryRow("SELECT page_wire_bytes_v1,OCTET_LENGTH("+tracePageSpanJSON()+") FROM "+table+" b WHERE trace_id=?", span.traceID).Scan(&bound, &sqlBytes))
			require.GreaterOrEqual(t, bound, sqlBytes, "stored bound must cover database JSON encoding")
			result := query(t, scope, nil)
			require.EqualValues(t, 1, result["meta"].(map[string]any)["totalItems"])
			require.GreaterOrEqual(t, bound+4096, int64(len(lastWire)), "stored bound must cover Go HTML escaping too")
		}
	})
}

type tracePageIntegrationStore struct {
	telemetrystore.TelemetryStore
	queries int
	rows    int
}

func (s *tracePageIntegrationStore) QueryContext(ctx context.Context, query string, args ...any) (telemetrystore.Rows, error) {
	s.queries++
	rows, err := s.TelemetryStore.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return &tracePageIntegrationRows{Rows: rows, count: &s.rows}, nil
}

type tracePageIntegrationRows struct {
	telemetrystore.Rows
	count *int
}

func (r *tracePageIntegrationRows) Next() bool {
	next := r.Rows.Next()
	if next {
		*r.count++
	}
	return next
}

type tracePageIntegrationFixture struct {
	db       *sql.DB
	table    string
	org      string
	start    time.Time
	lastWire *string
}

type tracePageIntegrationSpan struct {
	scope, traceID, spanID, parent string
	name, service                  string
	start, end                     int64
	resource, attributes           map[string]any
}

func (f tracePageIntegrationFixture) pair(scope string, index int) (tracePageIntegrationSpan, tracePageIntegrationSpan) {
	span := func(offset int) tracePageIntegrationSpan {
		return tracePageIntegrationSpan{
			scope: scope, traceID: fmt.Sprintf("%032x", index), spanID: fmt.Sprintf("%016x", index*2+offset+1),
			start: f.start.UnixNano() + int64(offset), end: f.start.Add(time.Second).UnixNano() + int64(offset),
			resource:   map[string]any{"aivision.space.id": scope, "aivision.agent.id": "agent"},
			attributes: map[string]any{"gen_ai.operation.name": "invoke_agent"},
		}
	}
	root, child := span(0), span(1)
	child.parent = root.spanID
	child.attributes["gen_ai.operation.name"] = "chat"
	child.attributes["gen_ai.usage.input_tokens"] = 10
	child.attributes["gen_ai.usage.output_tokens"] = 2
	return root, child
}

func (f tracePageIntegrationFixture) insert(t *testing.T, spans []tracePageIntegrationSpan) {
	t.Helper()
	tx, err := f.db.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	defer tx.Rollback()
	statement, err := tx.Prepare("INSERT INTO " + f.table + " (org_id, space_id, timestamp, trace_id, span_id, parent_span_id, span_name, span_kind, service_name, start_time_unix_nano, end_time_unix_nano, duration_nano, scope_attributes, resource_attributes, attributes, events, links, payload, user_id, agent_product, status_code) VALUES (?, ?, ?, ?, ?, ?, ?, 'Internal', ?, ?, ?, ?, '{}', ?, ?, '[]', '[]', '{}', 'subject', 'Codex', 1)")
	require.NoError(t, err)
	defer statement.Close()
	for _, span := range spans {
		resource, err := json.Marshal(span.resource)
		require.NoError(t, err)
		attributes, err := json.Marshal(span.attributes)
		require.NoError(t, err)
		name := span.name
		if name == "" {
			name = "fixture"
		}
		_, err = statement.Exec(f.org, span.scope, span.start, span.traceID, span.spanID, span.parent, name, span.service, span.start, span.end, span.end-span.start, string(resource), string(attributes))
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
}

func (f tracePageIntegrationFixture) call(t *testing.T, handle http.HandlerFunc, scope string, extra url.Values) (int, map[string]any) {
	t.Helper()
	params := url.Values{
		"from": {strconv.FormatInt(f.start.UnixMilli(), 10)}, "to": {strconv.FormatInt(f.start.Add(time.Minute).UnixMilli(), 10)},
		"space_id": {scope}, "agent_uuid": {"agent"}, "agent_product": {"Codex"}, "page": {"1"}, "limit": {"20"},
	}
	for key, values := range extra {
		params[key] = values
	}
	request := httptest.NewRequest(http.MethodGet, "/api/v1/ai-vision/traces/page?"+params.Encode(), nil)
	request = request.WithContext(authtypes.NewContextWithClaims(request.Context(), authtypes.Claims{OrgID: f.org}))
	response := httptest.NewRecorder()
	handle(response, request)
	*f.lastWire = response.Body.String()
	var envelope map[string]any
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &envelope), response.Body.String())
	return response.Code, envelope
}

func tracePageIntegrationItems(t *testing.T, result map[string]any) []map[string]any {
	t.Helper()
	values, ok := result["data"].([]any)
	require.True(t, ok, result)
	items := make([]map[string]any, 0, len(values))
	for _, value := range values {
		item, ok := value.(map[string]any)
		require.True(t, ok, value)
		items = append(items, item)
	}
	return items
}

func tracePageIntegrationIDs(t *testing.T, result map[string]any) []string {
	t.Helper()
	ids := make([]string, 0)
	for _, item := range tracePageIntegrationItems(t, result) {
		ids = append(ids, item["traceId"].(string))
	}
	sort.Strings(ids)
	return ids
}

func tracePageIntegrationFacet(t *testing.T, result map[string]any, name string) map[string]int {
	t.Helper()
	facets, ok := result["facets"].(map[string]any)
	require.True(t, ok, result)
	values, ok := facets[name].([]any)
	require.True(t, ok, facets)
	counts := map[string]int{}
	for _, value := range values {
		item := value.(map[string]any)
		counts[item["value"].(string)] = int(item["count"].(float64))
	}
	return counts
}

func tracePageIntegrationOracle(t *testing.T, scope string, spans []tracePageIntegrationSpan, params map[string]any, result map[string]any) {
	t.Helper()
	backend := os.Getenv("SIGNOZ_TEST_AIVISION_BACKEND")
	if backend == "" {
		return
	}
	python := os.Getenv("SIGNOZ_TEST_NATIVE_PYTHON")
	if python == "" {
		python = "python3"
	}
	byID := map[string][]map[string]any{}
	for _, span := range spans {
		byID[span.traceID] = append(byID[span.traceID], map[string]any{
			"trace_id": span.traceID, "span_id": span.spanID, "parent_span_id": span.parent,
			"name": "fixture", "start_time_unix_nano": strconv.FormatInt(span.start, 10), "end_time_unix_nano": strconv.FormatInt(span.end, 10),
			"resource": span.resource, "attributes": span.attributes, "status": map[string]any{"code": "OK"},
		})
	}
	details := make([]map[string]any, 0, len(byID))
	for id, values := range byID {
		details = append(details, map[string]any{"traceId": id, "spans": values})
	}
	input, err := json.Marshal(map[string]any{"scope": scope, "details": details, "params": params, "payload": result})
	require.NoError(t, err)
	script := `import json, sys
from apps.core.trace_query.native_query import NativeTraceWindow
value = json.load(sys.stdin)
window = NativeTraceWindow(value["details"], project_id=value["scope"])
params = {"page": 1, "limit": 20, **value["params"]}
result = window.list(params)
from django.conf import settings
settings.configure(INSTALLED_APPS=["django.contrib.auth", "django.contrib.contenttypes", "apps.core"], DATABASES={"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}}, AUTH_USER_MODEL="core.User", SECRET_KEY="integration-test", LOGGING_CONFIG=None, AIVISION_MODEL_PRICES=[])
import django
django.setup()
from types import SimpleNamespace
from unittest.mock import Mock, patch
from apps.core.trace_query.signoz.provider import SignozTraceProvider
from apps.core.trace_query.types import TraceListQuery
client = Mock()
client.get.return_value = value["payload"]
provider = SignozTraceProvider()
request_params = {**params, "from": value["payload"]["meta"]["from"], "to": value["payload"]["meta"]["to"], "agent_uuid": "agent", "agent_product": "Codex"}
query = TraceListQuery(SimpleNamespace(uuid=value["scope"], type=2), None, request_params)
with patch.object(provider, "_context", return_value=(client, {"agent_product_filter": "Codex"})), patch.object(provider, "_window", side_effect=AssertionError("storage page must not invoke compatibility scan")):
    # Exercise the native-page contract directly. The public router may first
    # request read-model/snapshot contracts that this fixture does not provide.
    page = provider._query_trace_page(query)
assert page is not None
assert page["meta"]["queryMode"] == "storage", page["meta"]
assert page["meta"]["totalItems"] == result["meta"]["totalItems"], page["meta"]
assert [row["trace_id"] for row in page["data"]] == [row["trace_id"] for row in result["data"]]
# Legacy any-Span environment/collector-user facets are deliberately not
# advertised as canonical root-environment/SDK-user facets by the adapter.
expected_facets = window.facets(params)
if not page["meta"]["environmentFacetsComplete"]:
    assert "env" not in page["facets"]
    expected_facets.pop("env", None)
if not page["meta"]["userIdentityFacetsComplete"]:
    assert "username" not in page["facets"]
    expected_facets.pop("username", None)
assert page["facets"] == expected_facets, page["facets"]
assert client.get.call_count == 1, client.get.call_count
print(json.dumps({"ids": [row["trace_id"] for row in result["data"]], "total": result["meta"]["totalItems"], "facets": expected_facets}))
`
	command := exec.Command(python, "-c", script)
	command.Dir = backend
	command.Stdin = bytes.NewReader(input)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	require.NoError(t, err, stderr.String())
	var expected map[string]any
	require.NoError(t, json.Unmarshal(output, &expected), string(output))
	ids := make([]any, 0)
	for _, item := range tracePageIntegrationItems(t, result) {
		ids = append(ids, item["traceId"])
	}
	require.Equal(t, expected["ids"], ids, "storage selection must match NativeTraceWindow")
	require.Equal(t, expected["total"], result["meta"].(map[string]any)["totalItems"])
	for dimension, values := range expected["facets"].(map[string]any) {
		require.Equal(t, values, result["facets"].(map[string]any)[dimension], "declared canonical facets must match NativeTraceWindow")
	}
}
