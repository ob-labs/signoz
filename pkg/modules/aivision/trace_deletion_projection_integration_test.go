package aivision

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

func TestTraceDeletionRejectsReadableLegacyProjection(t *testing.T) {
	for _, env := range []string{"SIGNOZ_TEST_OCEANBASE_DSN", "SIGNOZ_TEST_SEEKDB_DSN"} {
		t.Run(env, func(t *testing.T) {
			dsn := os.Getenv(env)
			if dsn == "" {
				t.Skip("set a dedicated real engine DSN")
			}
			for _, disabled := range []bool{false, true} {
				t.Run(fmt.Sprintf("projection_disabled=%t", disabled), func(t *testing.T) {
					t.Setenv("AIVISION_TRACE_DELETION_EPOCH", "projection-guard")
					t.Setenv("SIGNOZ_TRACE_DELETION_KEY", "projection-guard-control")
					ctx := context.Background()
					db, err := sql.Open("mysql", dsn)
					require.NoError(t, err)
					prefix := "delproj_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
					org := valuer.GenerateUUID().StringValue()
					t.Cleanup(func() {
						defer db.Close()
						rows, e := db.Query("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME LIKE ?", prefix+"_%")
						require.NoError(t, e)
						var tables []string
						for rows.Next() {
							var table string
							require.NoError(t, rows.Scan(&table))
							require.True(t, strings.HasPrefix(table, prefix+"_"))
							tables = append(tables, "`"+table+"`")
						}
						require.NoError(t, rows.Err())
						require.NoError(t, rows.Close())
						if len(tables) > 0 {
							_, e = db.Exec("DROP TABLE " + strings.Join(tables, ","))
							require.NoError(t, e)
						}
					})
					router := mux.NewRouter()
					require.NoError(t, ingest.AddToRouter(router, ingest.Config{
						DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "projection-guard-ingest",
						ProjectionMaintenanceDisabled: disabled, ProjectionMaintenanceManaged: disabled,
					}, slog.New(slog.DiscardHandler)))
					identifier := fmt.Sprintf("%032x", 1)
					if !disabled {
						store := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
						start := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
						legacy := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: start}
						root, child := legacy.pair("scope", 1)
						legacy.insert(t, []tracePageIntegrationSpan{root, child})
						coverage, e := store.backfillTraceSources(ctx, org, "scope", 10)
						require.NoError(t, e)
						require.Equal(t, true, coverage.(map[string]any)["complete"])
						duration := 1000.0
						contextHash := strings.Repeat("a", 64)
						row, e := json.Marshal(map[string]any{"trace_id": identifier, "start_time_unix_nano": fmt.Sprint(start.UnixNano()), "end_time_unix_nano": fmt.Sprint(start.Add(time.Second).UnixNano()), "duration_ms": duration, "status_code": 1, "span_count": 2})
						require.NoError(t, e)
						projection := traceProjection{
							MaintenanceGeneration: integrationProjectionGeneration(t, db, prefix),
							ProjectionContext:     contextHash, SpaceID: "scope", TraceID: identifier, SourceRevision: 1,
							SemanticsVersion: 1, AgentUUID: "agent", AgentProduct: "Codex", UserID: "subject",
							Period: start.UnixMilli(), Duration: &duration, Status: 1, NodeCount: 2,
							InputText: "retained projection fixture", Row: row, Preview: validProjection().Preview,
						}
						published, e := store.publishTraceProjection(ctx, org, projection)
						require.NoError(t, e)
						require.Equal(t, true, published.(map[string]any)["published"])
						// Simulate raw-only historical retention with a retained
						// projection source and no v1 ownership history.
						_, e = db.Exec("DELETE FROM "+store.tracesTable()+" WHERE org_id=? AND space_id=? AND trace_id=?", org, "scope", identifier)
						require.NoError(t, e)
						var spans int
						require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+store.tracesTable()+" WHERE org_id=? AND space_id=? AND trace_id=?", org, "scope", identifier).Scan(&spans))
						require.Zero(t, spans)
						params := nativeListParams{
							ProjectionContext: contextHash, From: start.UnixMilli(), To: start.Add(time.Minute).UnixMilli(),
							SpaceID: "scope", User: "subject", AgentProduct: "Codex", AgentUUID: "agent", Page: 1, Limit: 10,
							OrderBy: "start_time_unix_nano.desc", Keyword: "retained projection fixture", SearchType: "input",
						}
						page, e := store.readModelPage(ctx, org, params)
						require.NoError(t, e)
						result := page.(map[string]any)
						require.Equal(t, true, result["supported"], "%v", result)
						rows := result["data"].([]map[string]any)
						require.Len(t, rows, 1)
						require.Equal(t, identifier, rows[0]["trace_id"])
					}
					input, e := json.Marshal(map[string]any{"org_id": org, "space_id": "scope", "agent_id": "agent", "request_id": "legacy-projection", "trace_ids": []string{identifier}})
					require.NoError(t, e)
					req := httptest.NewRequest(http.MethodPost, "/v1/trace-deletions/begin", bytes.NewReader(input))
					req.Header.Set("X-AIVision-Trace-Deletion-Key", "projection-guard-control")
					response := httptest.NewRecorder()
					router.ServeHTTP(response, req)
					if disabled {
						require.Equalf(t, 200, response.Code, "%s", response.Body.String())
						require.Contains(t, response.Body.String(), `"sources":[]`)
						var tables int
						require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (?,?)", prefix+"_trace_sources", prefix+"_trace_projections").Scan(&tables))
						require.Zero(t, tables, "admission does not materialize projection schema")
					} else {
						require.Equalf(t, 409, response.Code, "%s", response.Body.String())
						require.Contains(t, response.Body.String(), `"code":"trace_not_deletable"`)
						assertOwnedProjectionIsPurged(t, db, prefix, org, router)
					}
				})
			}
		})
	}
}

// Exercise the content-bearing optional tables: raw deletion alone is
// insufficient for a published, revision-matched projection.
func assertOwnedProjectionIsPurged(t *testing.T, db *sql.DB, prefix, org string, router *mux.Router) {
	t.Helper()
	ctx := context.Background()
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}, traceDeletionEnabled: true}
	start := time.Date(2026, 10, 1, 0, 0, 1, 0, time.UTC)
	traces := ptrace.NewTraces()
	resource := traces.ResourceSpans().AppendEmpty()
	resource.Resource().Attributes().PutStr("aivision.space.id", "scope")
	resource.Resource().Attributes().PutStr("aivision.agent.id", "agent")
	resource.Resource().Attributes().PutStr("aivision.user.id", "subject")
	resource.Resource().Attributes().PutStr("ant.agent.product", "Codex")
	span := resource.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	var id pcommon.TraceID
	id[15] = 2
	span.SetTraceID(id)
	span.SetSpanID(pcommon.SpanID{1})
	span.SetName("owned projection fixture")
	span.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
	span.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Second)))
	sendSpan := func() {
		raw, err := (&ptrace.JSONMarshaler{}).MarshalTraces(traces)
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Signoz-Ingest-Key", "projection-guard-ingest")
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		require.Equalf(t, 200, out.Code, "%s", out.Body.String())
	}
	sendSpan()
	trace := fmt.Sprintf("%032x", 2)
	contextHash := strings.Repeat("a", 64)
	duration := 1000.0
	row, err := json.Marshal(map[string]any{"trace_id": trace, "start_time_unix_nano": fmt.Sprint(start.UnixNano()), "end_time_unix_nano": fmt.Sprint(start.Add(time.Second).UnixNano()), "duration_ms": duration, "status_code": 1, "span_count": 1})
	require.NoError(t, err)
	projection := traceProjection{
		MaintenanceGeneration: integrationProjectionGeneration(t, db, prefix),
		ProjectionContext:     contextHash, SpaceID: "scope", TraceID: trace, SourceRevision: 1,
		SemanticsVersion: 1, AgentUUID: "agent", AgentProduct: "Codex", UserID: "subject",
		Period: start.UnixMilli(), Duration: &duration, Status: 1, NodeCount: 1,
		InputText: "owned projection fixture", Row: row, Preview: validProjection().Preview,
	}
	published, err := store.publishTraceProjection(ctx, org, projection)
	require.NoError(t, err)
	require.Equal(t, true, published.(map[string]any)["published"])
	for _, action := range []string{"begin", "commit", "finish"} {
		body := map[string]any{"org_id": org, "space_id": "scope", "agent_id": "agent", "request_id": "owned-projection"}
		if action == "begin" {
			body["trace_ids"] = []string{trace}
		}
		input, e := json.Marshal(body)
		require.NoError(t, e)
		r := httptest.NewRequest(http.MethodPost, "/v1/trace-deletions/"+action, bytes.NewReader(input))
		r.Header.Set("X-AIVision-Trace-Deletion-Key", "projection-guard-control")
		out := httptest.NewRecorder()
		router.ServeHTTP(out, r)
		require.Equalf(t, 200, out.Code, "%s", out.Body.String())
	}
	var count int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+store.readModelTable("trace_projections")+" WHERE org_id=? AND space_id=? AND trace_id=?", org, "scope", trace).Scan(&count))
	require.Zero(t, count, "raw purge must also remove the stored preview")
	dirty, err := store.dirtyTraceSources(ctx, org, "scope", contextHash, fmt.Sprintf("%032x", 1), 10, "", "", false)
	require.NoError(t, err)
	require.Empty(t, dirty.(map[string]any)["data"], "an erased Trace must leave the ordinary projector queue")
	params := nativeListParams{
		ProjectionContext: contextHash, From: 0, To: start.Add(time.Minute).UnixMilli(),
		SpaceID: "scope", User: "subject", AgentProduct: "Codex", AgentUUID: "agent", Page: 1, Limit: 10,
		OrderBy: "start_time_unix_nano.desc", Keyword: "owned projection fixture", SearchType: "input",
	}
	page, err := store.readModelPage(ctx, org, params)
	require.NoError(t, err)
	require.Equal(t, true, page.(map[string]any)["supported"], "%v", page)
	require.Empty(t, page.(map[string]any)["data"])

	resource.Resource().Attributes().PutStr("aivision.agent.id", "next-agent")
	sendSpan()
	projection.AgentUUID = "next-agent"
	stale, err := store.publishTraceProjection(ctx, org, projection)
	require.NoError(t, err)
	require.Equal(t, "trace_deletion_fence_changed", stale.(map[string]any)["reason"], "%v", stale)
	require.NoError(t, db.QueryRow("SELECT source_revision FROM "+store.readModelTable("trace_sources")+" WHERE org_id=? AND space_id=? AND trace_id=?", org, "scope", trace).Scan(&projection.SourceRevision))
	require.Greater(t, projection.SourceRevision, int64(1))
	fresh, err := store.publishTraceProjection(ctx, org, projection)
	require.NoError(t, err)
	require.Equal(t, true, fresh.(map[string]any)["published"], "%v", fresh)
}

// A prepared deletion fences only its target, even when two projections for
// one Agent share the same SQL chunk. Verify the receipts and committed state.
func TestOceanBasePreparedTraceProjectionIsolation(t *testing.T) {
	t.Setenv("AIVISION_TRACE_DELETION_EPOCH", "projection-isolation")
	t.Setenv("SIGNOZ_TRACE_DELETION_KEY", "isolated-control")
	db, prefix, org, router := newPreparedTraceListRouter(t)
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}, traceDeletionEnabled: true}
	generation := integrationProjectionGeneration(t, db, prefix)
	start := time.Date(2026, 10, 1, 0, 0, 1, 0, time.UTC)
	traces := ptrace.NewTraces()
	resource := traces.ResourceSpans().AppendEmpty()
	attrs := resource.Resource().Attributes()
	attrs.PutStr("aivision.space.id", "scope")
	attrs.PutStr("aivision.agent.id", "agent")
	attrs.PutStr("aivision.user.id", "subject")
	attrs.PutStr("ant.agent.product", "Codex")
	spans := resource.ScopeSpans().AppendEmpty().Spans()
	var items []traceProjection
	for i := 1; i <= 2; i++ {
		var id pcommon.TraceID
		id[15] = byte(i)
		span := spans.AppendEmpty()
		span.SetTraceID(id)
		span.SetSpanID(pcommon.SpanID{byte(i)})
		span.SetName("mixed projection")
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
		span.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Second)))
		p := validProjection()
		p.TraceID, p.SpaceID, p.AgentUUID = fmt.Sprintf("%032x", i), "scope", "agent"
		p.MaintenanceGeneration, p.UserID, p.AgentProduct, p.Period = generation, "subject", "Codex", start.UnixMilli()
		row, err := json.Marshal(map[string]any{"trace_id": p.TraceID, "start_time_unix_nano": fmt.Sprint(start.UnixNano())})
		require.NoError(t, err)
		p.Row = row
		items = append(items, p)
	}
	raw, err := (&ptrace.JSONMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signoz-Ingest-Key", "isolated-test")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	target, other := items[0].TraceID, items[1].TraceID
	command := func(action, phase string) {
		t.Helper()
		body := map[string]any{"org_id": org, "space_id": "scope", "agent_id": "agent", "request_id": "projection-isolation"}
		if action == "begin" {
			body["trace_ids"] = []string{target}
		}
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodPost, "/v1/trace-deletions/"+action, bytes.NewReader(raw))
		req.Header.Set("X-AIVision-Trace-Deletion-Key", "isolated-control")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var got struct {
			Phase   string
			Sources []struct {
				TraceID string `json:"trace_id"`
			}
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.Equal(t, phase, got.Phase)
		require.Len(t, got.Sources, 1)
		require.Equal(t, target, got.Sources[0].TraceID)
	}
	committed := func(trace string, want bool) {
		t.Helper()
		var clean, present bool
		q := "SELECT s.dirty=FALSE,p.trace_id IS NOT NULL FROM " + store.readModelTable("trace_sources") + " s LEFT JOIN " + store.readModelTable("trace_projections") + " p ON p.org_id=s.org_id AND p.space_id=s.space_id AND p.trace_id=s.trace_id AND p.source_revision=s.source_revision AND p.agent_uuid=? WHERE s.org_id=? AND s.space_id=? AND s.trace_id=?"
		require.NoError(t, db.QueryRow(q, "agent", org, "scope", trace).Scan(&clean, &present))
		require.Equal(t, want, clean)
		require.Equal(t, want, present)
	}
	committed(target, false)
	committed(other, false)
	command("begin", "prepared")
	require.GreaterOrEqual(t, projectionPublishChunkLimit, len(items))
	for _, scheduled := range []bool{true, false} {
		store.scheduledSQL = scheduled
		result, err := store.publishTraceBatch(t.Context(), org, items)
		require.NoError(t, err)
		receipts := result.(map[string]any)["data"].([]any)
		require.Len(t, receipts, 2)
		require.Equal(t, map[string]any{"trace_id": target, "supported": false, "reason": "trace_deletion_fence_changed"}, receipts[0])
		require.Equal(t, map[string]any{"trace_id": other, "supported": true, "published": true, "source_revision": int64(1), "maintenance_generation": generation}, receipts[1])
		committed(target, false)
		committed(other, true)
		t.Logf("prepared scheduled=%v target=fenced sibling=published", scheduled)
	}
	command("cancel", "canceled")
	result, err := store.publishTraceProjection(t.Context(), org, items[0])
	require.NoError(t, err)
	require.Equal(t, true, result.(map[string]any)["published"])
	committed(target, true)
	committed(other, true)
	t.Log("canceled target=published sibling=published")
}
