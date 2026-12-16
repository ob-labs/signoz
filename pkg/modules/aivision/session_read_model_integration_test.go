package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func TestOceanBaseCanonicalSessionReadModel(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set isolated test DSN for real SQL validation")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	prefix := "session_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	org := valuer.GenerateUUID().StringValue()
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-session-test"}, slog.New(slog.NewTextHandler(io.Discard, nil))))
	t.Cleanup(func() {
		for _, suffix := range []string{"traces", "logs", "metric_samples", "trace_sources", "trace_projections", "trace_projection_coverage", "projection_maintenance"} {
			_, e := db.Exec("DROP TABLE IF EXISTS `" + prefix + "_" + suffix + "`")
			require.NoError(t, e)
		}
	})
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	start := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	fixture := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: start}
	spans := []tracePageIntegrationSpan{}
	for i := 1; i <= 7; i++ {
		root, child := fixture.pair("scope", i)
		spans = append(spans, root, child)
	}
	fixture.insert(t, spans)
	for {
		result, e := store.backfillTraceSources(ctx, org, "scope", 100)
		require.NoError(t, e)
		if result.(map[string]any)["complete"] == true {
			break
		}
	}
	contextHash := strings.Repeat("a", 64)
	for i := 1; i <= 7; i++ {
		trace := fmt.Sprintf("%032x", i)
		sid := "session-one"
		if i == 4 {
			sid = "session-two"
		}
		if i == 5 {
			sid = "session-unknown"
		}
		if i == 6 {
			sid = "session-tool-only"
		}
		if i == 7 {
			sid = "session-one"
		}
		user, tag := "alice", "alpha"
		if i == 2 {
			user, tag = "bob", "beta"
		}
		status := 1
		if i == 2 {
			status = 2
		}
		if i == 5 {
			status = 0
		}
		var tokens any = int64(i * 10)
		if i == 4 {
			tokens = int64(9007199254740993)
		}
		billable := 1
		if i == 5 {
			tokens = nil
		}
		if i == 3 || i == 6 {
			tokens = nil
			billable = 0
		}
		startNS := start.Add(time.Duration(i) * time.Second).UnixNano()
		endNS := startNS + int64(time.Second)
		fullInput := strings.Repeat("canonical root input ", 5000) + fmt.Sprintf("CANONICAL_COMPLETE_SENTINEL_%d", i)
		aliasIO := "SDK_FULL_IO_SENTINEL_" + strings.Repeat("duplicated SDK IO ", 5000)
		summary := map[string]any{"trace_id": trace, "session_id": sid, "start_time_unix_nano": fmt.Sprint(startNS), "end_time_unix_nano": fmt.Sprint(endNS), "usage": map[string]any{"total": tokens}, "coverage": map[string]any{"billableCalls": billable}, "attributes.gen_ai.input.messages": fullInput, "attributes.gen_ai.output.messages": "answer", "attributes.langfuse.trace.input": aliasIO, "attributes.langfuse.trace.output": aliasIO, "observation.input": map[string]any{"messages": []any{aliasIO}}, "observation.output": aliasIO, "attributes.eino.input": aliasIO}
		preview := validProjection().Preview
		if i == 5 {
			// A completed UNSET root and the child carrying its final answer
			// are distinct facts, even when the page omits full content.
			summary["status_code"], summary["root_status"], summary["root_error_marked"] = status, "unset", false
			summary["root_end_time_unix_nano"] = fmt.Sprint(endNS - 1)
			summary["rootObservationId"] = "000000000000000b"
			preview = json.RawMessage(`{
                "version":"native-trace-preview-v2","complete":true,"rootObservationId":"000000000000000b",
                "input":null,"inputTruncated":false,"inputSource":null,
                "output":"answer","outputTruncated":false,
                "outputSource":{"spanId":"000000000000000c","rule":"primary_agent_output_final_assistant"}
            }`)
		}
		row, err := json.Marshal(summary)
		require.NoError(t, err)
		env := "prod"
		duration := 1000.0
		physical := "subject"
		if i == 7 {
			physical = "other"
			_, e := db.Exec("UPDATE "+store.readModelTable("trace_sources")+" SET user_id=? WHERE org_id=? AND space_id='scope' AND trace_id=?", physical, org, trace)
			require.NoError(t, e)
		}
		projection := traceProjection{MaintenanceGeneration: integrationProjectionGeneration(t, db, prefix), ProjectionContext: contextHash, SpaceID: "scope", TraceID: trace, SourceRevision: 1, SemanticsVersion: 1, AgentUUID: "agent", AgentProduct: "Codex", UserID: physical, Period: startNS / 1000000, Duration: &duration, Status: status, NodeCount: 2, Environment: &env, Username: &user, SessionID: sid, Tags: []string{tag}, SceneValues: []string{}, InputText: fmt.Sprintf("needle %%_中文 turn-%d ", i) + strings.ToLower(fullInput), OutputText: "answer", Row: row, Preview: preview}
		result, e := store.publishTraceProjection(ctx, org, projection)
		require.NoError(t, e)
		require.Equal(t, true, result.(map[string]any)["published"])
	}
	p := sessionReadModelParams{nativeListParams: nativeListParams{ProjectionContext: contextHash, From: start.UnixMilli(), To: start.Add(time.Minute).UnixMilli(), SpaceID: "scope", User: "subject", AgentProduct: "Codex", AgentUUID: "agent", Page: 1, Limit: 20}}
	get := func(p sessionReadModelParams) map[string]any {
		response, e := store.sessionReadModelPage(ctx, org, p)
		require.NoError(t, e)
		result := response.(map[string]any)
		require.Equal(t, true, result["supported"])
		meta := result["meta"].(map[string]any)
		require.Equal(t, "batch", meta["sessionPageSummaryStrategy"])
		strategy := "not_requested"
		if p.MinTotalTokens != nil {
			strategy = "generated_columns"
		}
		require.Equal(t, strategy, meta["sessionTokenQueryStrategy"])
		return result
	}
	// The raw selected page exceeds the response budget because of removable
	// private statistics, while its persisted canonical summaries remain small.
	// A raw-row-size guard would regress this complete, previously valid page.
	ready, readyErr := ingest.TraceProjectionSummaryColumnsReady(ctx, db, prefix)
	require.NoError(t, readyErr)
	require.True(t, ready)
	t.Run("public Trace and Session content excludes private pricing bytes", func(t *testing.T) {
		table := store.readModelTable("trace_projections")
		t.Cleanup(func() {
			_, err := db.Exec("UPDATE " + table + " SET row_json=JSON_REMOVE(row_json,'$._pricingInventoryV1','$.pagePadding') WHERE user_id='subject'")
			require.NoError(t, err)
		})
		// The stored v1 expression on an upgraded installation retains private
		// pricing facts. Keep each receipt below the publisher's 64 KiB cap.
		receipt, err := json.Marshal([]pricingGroup{{Provider: "p", Model: strings.Repeat("m", 48<<10), Values: map[string]string{"billableCalls": "1"}}})
		require.NoError(t, err)
		_, err = db.Exec("UPDATE "+table+" SET row_json=JSON_SET(row_json,'$._pricingInventoryV1',JSON_EXTRACT(IF(JSON_UNQUOTE(JSON_EXTRACT(row_json,'$.coverage.billableCalls'))='1',?,'[]'),'$')) WHERE user_id='subject'", string(receipt))
		require.NoError(t, err)

		session := p
		session.Keyword, session.SearchType = "needle", "input"
		checkRows := func(t *testing.T, rows []map[string]any, padding int) {
			t.Helper()
			require.Len(t, rows, 6)
			for _, row := range rows {
				_, exposesReceipt := row["_pricingInventoryV1"]
				require.False(t, exposesReceipt, "Trace %v exposed its private receipt", row["trace_id"])
				input, _ := row["attributes.gen_ai.input.messages"].(string)
				require.True(t, strings.Contains(input, "CANONICAL_COMPLETE_SENTINEL_"))
				if padding > 0 {
					require.Len(t, row["pagePadding"], padding)
				}
			}
		}
		checkPages := func(name string, padding int, fits bool) {
			t.Run(name+"/trace", func(t *testing.T) {
				page, err := store.readModelPage(ctx, org, p.nativeListParams)
				require.NoError(t, err)
				if !fits {
					require.Equal(t, readModelUnsupported("projection_page_payload_limit"), page)
					return
				}
				result := page.(map[string]any)
				require.Equal(t, true, result["supported"], "%v", result["reason"])
				checkRows(t, result["data"].([]map[string]any), padding)
			})
			t.Run(name+"/session", func(t *testing.T) {
				page, err := store.sessionReadModelPage(ctx, org, session)
				require.NoError(t, err)
				if !fits {
					require.Equal(t, readModelUnsupported("session_page_payload_limit"), page)
					return
				}
				result := page.(map[string]any)
				require.Equal(t, true, result["supported"], "%v", result["reason"])
				var rows []map[string]any
				for _, group := range result["data"].([]map[string]any) {
					rows = append(rows, group["traces"].([]map[string]any)...)
				}
				checkRows(t, rows, padding)
			})
		}
		checkPages("small", 0, true)

		var publicBytes, storedBytes int
		sizes := "SELECT SUM(OCTET_LENGTH(JSON_REMOVE(content_json_v1,'$._pricingInventoryV1'))+OCTET_LENGTH(preview_json)+100), SUM(OCTET_LENGTH(content_json_v1)+OCTET_LENGTH(preview_json)+100) FROM " + table + " WHERE user_id='subject'"
		require.NoError(t, db.QueryRow(sizes).Scan(&publicBytes, &storedBytes))
		padding := (sessionPagePayloadLimit - publicBytes - (128 << 10)) / 6
		require.Positive(t, padding)
		setPadding := func(size int) {
			_, err := db.Exec("UPDATE "+table+" SET row_json=JSON_SET(row_json,'$.pagePadding',REPEAT('x',?)) WHERE user_id='subject'", size)
			require.NoError(t, err)
			require.NoError(t, db.QueryRow(sizes).Scan(&publicBytes, &storedBytes))
		}
		setPadding(padding)
		require.Less(t, publicBytes, sessionPagePayloadLimit)
		require.Greater(t, storedBytes, sessionPagePayloadLimit)
		checkPages("only_private_bytes_over_limit", padding, true)
		padding += 64 << 10
		setPadding(padding)
		require.Greater(t, publicBytes, sessionPagePayloadLimit)
		checkPages("public_bytes_over_limit", padding, false)
		// Ordinary reads must leave the stored facts available to pricing.
		var retained int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE user_id='subject' AND JSON_UNQUOTE(JSON_EXTRACT(row_json,'$._pricingInventoryV1[0].provider'))='p'").Scan(&retained))
		require.Equal(t, 4, retained)
	})
	for i := 1; i <= 7; i++ {
		_, e := db.Exec("UPDATE "+store.readModelTable("trace_projections")+" SET row_json=JSON_SET(row_json,'$._statistics',?) WHERE trace_id=?", strings.Repeat("removed statistics ", 180000), fmt.Sprintf("%032x", i))
		require.NoError(t, e)
	}
	var rawBytes int64
	require.NoError(t, db.QueryRow("SELECT SUM(OCTET_LENGTH(row_json)) FROM "+store.readModelTable("trace_projections")).Scan(&rawBytes))
	require.Greater(t, rawBytes, int64(sessionPagePayloadLimit))
	result := get(p)
	canonicalParams := p.nativeListParams
	canonicalParams.MetadataOnly = true
	canonicalPage, e := store.readModelPage(ctx, org, canonicalParams)
	require.NoError(t, e)
	require.Equal(t, true, canonicalPage.(map[string]any)["supported"])
	require.Len(t, canonicalPage.(map[string]any)["data"], 6)

	checkRoots := func(rows []map[string]any) {
		t.Helper()
		found := false
		for _, row := range rows {
			if row["trace_id"] != fmt.Sprintf("%032x", 5) {
				require.NotContains(t, row, "root_status", "legacy rows must not gain synthetic evidence")
				continue
			}
			found = true
			require.Equal(t, "unset", row["root_status"])
			require.Equal(t, fmt.Sprint(start.Add(6*time.Second).UnixNano()-1), row["root_end_time_unix_nano"])
			require.Equal(t, false, row["root_error_marked"])
			require.Nil(t, row["attributes.gen_ai.output.messages"])
			preview := row["ioPreview"].(map[string]any)
			require.Equal(t, "answer", preview["output"])
			require.Equal(t, "000000000000000c", preview["outputSource"].(map[string]any)["spanId"])
		}
		require.True(t, found)
	}
	checkRoots(canonicalPage.(map[string]any)["data"].([]map[string]any))
	var sessionRows []map[string]any
	for _, group := range result["data"].([]map[string]any) {
		sessionRows = append(sessionRows, group["traces"].([]map[string]any)...)
	}
	checkRoots(sessionRows)

	// Selected previews exceed the page budget together while each remains
	// below the engine's default 16 MiB packet limit. Both complete Sessions
	// and the canonical page select these four in-scope Trace rows.
	priorPreviews := make(map[string]string)
	var previewBytes int64
	for i := 1; i <= 4; i++ {
		previewTrace := fmt.Sprintf("%032x", i)
		var priorPreview string
		require.NoError(t, db.QueryRow("SELECT preview_json FROM "+store.readModelTable("trace_projections")+" WHERE trace_id=?", previewTrace).Scan(&priorPreview))
		priorPreviews[previewTrace] = priorPreview
		_, e = db.Exec("UPDATE "+store.readModelTable("trace_projections")+" SET preview_json=JSON_OBJECT('input',REPEAT('x',?)) WHERE trace_id=?", 5<<20, previewTrace)
		require.NoError(t, e)
		var rowBytes int64
		require.NoError(t, db.QueryRow("SELECT OCTET_LENGTH(preview_json) FROM "+store.readModelTable("trace_projections")+" WHERE trace_id=?", previewTrace).Scan(&rowBytes))
		previewBytes += rowBytes
	}
	require.Greater(t, previewBytes, int64(sessionPagePayloadLimit))
	oversizedSession, e := store.sessionReadModelPage(ctx, org, p)
	require.NoError(t, e)
	require.Equal(t, readModelUnsupported("session_page_payload_limit"), oversizedSession)
	oversizedTrace, e := store.readModelPage(ctx, org, canonicalParams)
	require.NoError(t, e)
	require.Equal(t, readModelUnsupported("projection_page_payload_limit"), oversizedTrace)
	firstTracePage := canonicalParams
	firstTracePage.Limit = 1
	offPageLarge, e := store.readModelPage(ctx, org, firstTracePage)
	require.NoError(t, e)
	require.Equal(t, true, offPageLarge.(map[string]any)["supported"], "an oversized off-page preview must not reject a bounded selected page")
	require.Equal(t, 6, offPageLarge.(map[string]any)["meta"].(map[string]any)["totalItems"])
	for previewTrace, priorPreview := range priorPreviews {
		_, e = db.Exec("UPDATE "+store.readModelTable("trace_projections")+" SET preview_json=? WHERE trace_id=?", priorPreview, previewTrace)
		require.NoError(t, e)
	}
	require.Equal(t, 4, result["meta"].(map[string]any)["totalItems"])
	for _, group := range result["data"].([]map[string]any) {
		if group["session_id"] == "session-two" {
			usage := group["traces"].([]map[string]any)[0]["usage"].(map[string]any)
			require.Equal(t, json.Number("9007199254740993"), usage["total"], "storage summary whitelist preserves usage integers above JavaScript precision")
		}
	}
	p.Tags = []string{"beta"}
	result = get(p)
	groups := result["data"].([]map[string]any)
	require.Len(t, groups, 1)
	require.EqualValues(t, 3, groups[0]["traceCount"])
	require.Len(t, groups[0]["traces"], 3)
	require.Equal(t, []string{fmt.Sprintf("%032x", 2)}, groups[0]["matchedTraceIds"])
	row := groups[0]["traces"].([]map[string]any)[0]
	require.Nil(t, row["attributes.gen_ai.input.messages"], "metadata session pages retain null IO placeholders and a separate bounded preview")
	for _, key := range []string{"attributes.langfuse.trace.input", "attributes.langfuse.trace.output", "observation.input", "observation.output", "attributes.eino.input"} {
		require.NotContains(t, row, key, "raw aliases must be absent from the storage summary whitelist")
	}
	bounded, err := json.Marshal(result)
	require.NoError(t, err)
	require.Less(t, len(bounded), 50000)
	require.NotContains(t, string(bounded), "SDK_FULL_IO_SENTINEL_")
	p.Username = "alice"
	result = get(p)
	require.Empty(t, result["data"], "user and tag must match same Trace, not different turns")
	p.Username = ""
	p.Tags = nil
	p.Keyword = "canonical_complete_sentinel_2"
	p.SearchType = "input"
	result = get(p)
	require.Equal(t, 1, result["meta"].(map[string]any)["totalItems"], "complete input text remains searchable beyond the bounded preview")
	require.Len(t, result["data"].([]map[string]any)[0]["traces"], 3)
	p.Keyword = "%_中文"
	p.SearchType = "input"
	result = get(p)
	require.Equal(t, 4, result["meta"].(map[string]any)["totalItems"])
	p.Keyword = ""
	p.SessionStatus = "error"
	result = get(p)
	require.Equal(t, 1, result["meta"].(map[string]any)["totalItems"])
	p.SessionStatus = ""
	minimum := int64(0)
	p.MinTotalTokens = &minimum
	result = get(p)
	require.Equal(t, 2, result["meta"].(map[string]any)["totalItems"], "unknown billable and all tool-only totals do not match reported zero")
	p.Tags = []string{"beta"}
	result = get(p)
	require.Len(t, result["data"].([]map[string]any)[0]["traces"], 3, "Token filter retains unrelated turns")
	require.Equal(t, []nativeFacetValue{{Value: "alpha", Count: 2}, {Value: "beta", Count: 1}}, result["facets"].(nativeFacets)["tags"], "tag facet excludes its own filter while retaining Token eligibility")
	p.Username = "alice"
	result = get(p)
	require.Empty(t, result["data"], "Token filtering preserves same-Trace user/tag matching")
	require.Equal(t, []nativeFacetValue{{Value: "bob", Count: 1}}, result["facets"].(nativeFacets)["username"], "username facet excludes its own filter")
	p.Username, p.Tags = "", nil
	p.Env = "missing"
	result = get(p)
	require.Empty(t, result["data"])
	require.Equal(t, []nativeFacetValue{{Value: "prod", Count: 2}}, result["facets"].(nativeFacets)["env"], "environment facet excludes its own filter")
	p.Env = ""
	p.SessionStatus = "error"
	duration := 2999.0
	p.MinDurationMS = &duration
	result = get(p)
	require.Equal(t, 1, result["meta"].(map[string]any)["totalItems"])
	duration = 3001
	require.Empty(t, get(p)["data"])
	p.SessionStatus, p.MinDurationMS = "", nil
	minimum = 9007199254740993
	result = get(p)
	require.Equal(t, "session-two", result["data"].([]map[string]any)[0]["session_id"])
	minimum++
	require.Empty(t, get(p)["data"], "threshold one above exact large integer must exclude it")
	minimum = 30
	p.MinTraceCount = &minimum
	result = get(p)
	require.Empty(t, result["data"])
	p.MinTraceCount = nil
	p.MinTotalTokens = nil
	p.SessionID = "session-one"
	result = get(p)
	require.Len(t, result["data"].([]map[string]any)[0]["traces"], 3, "same Session ID across physical user never leaks")
	p.AgentUUID = "other"
	result = get(p)
	require.Empty(t, result["data"])
	p.AgentUUID = "agent"
	_, err = db.Exec("UPDATE "+store.readModelTable("trace_sources")+" SET dirty=TRUE,user_id='new-subject' WHERE org_id=? AND space_id='scope' AND trace_id=?", org, fmt.Sprintf("%032x", 1))
	require.NoError(t, err)
	stale, e := store.sessionReadModelPage(ctx, org, p)
	require.NoError(t, e)
	require.Equal(t, readModelUnsupported("projection_coverage_stale"), stale, "old physical scope cannot serve previous session membership")
}
