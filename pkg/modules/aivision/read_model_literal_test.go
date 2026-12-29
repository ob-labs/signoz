package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func TestReadModelPartialContentRequiresExplicitProjectionProof(t *testing.T) {
	p := validProjection()
	var row map[string]any
	require.NoError(t, json.Unmarshal(p.Row, &row))
	row["_bodyUnavailable"] = true
	row["_contentComplete"] = false
	p.Row, _ = json.Marshal(row)
	require.NoError(t, validateTraceProjection(p))
	row["_bodyUnavailable"] = false
	p.Row, _ = json.Marshal(row)
	require.NoError(t, validateTraceProjection(p))
	for _, bad := range []any{"true", 1, nil, []bool{true}} {
		row["_bodyUnavailable"] = bad
		p.Row, _ = json.Marshal(row)
		require.Error(t, validateTraceProjection(p))
	}
	row["_bodyUnavailable"] = true
	delete(row, "_contentComplete")
	p.Row, _ = json.Marshal(row)
	require.Error(t, validateTraceProjection(p))
}

func TestReadModelPartialContentRefusesNonLiteralAndFullRows(t *testing.T) {
	store := &oceanBaseStore{}
	p := sessionReadModelTestParams().nativeListParams
	p.Keyword, p.AllowPartialContent = "needle", true
	for _, metadata := range []bool{true, false} {
		p.MetadataOnly = metadata
		if metadata {
			p.SearchType = "traceId"
		} else {
			p.SearchType = "input"
		}
		result, err := store.readModelPage(context.Background(), "org", p)
		require.NoError(t, err)
		require.Equal(t, readModelUnsupported("partial_content_requires_metadata_literal_search"), result)
	}
}

// Exercise the wire and both storage layouts against isolated test tables.
func TestOceanBaseLiteralContentPage(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set SIGNOZ_TEST_OCEANBASE_DSN for isolated SQL validation")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	prefix := "rm_body_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[20:]
	org := valuer.GenerateUUID().StringValue()
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-test"}, slog.New(slog.DiscardHandler)))
	t.Cleanup(func() {
		for _, suffix := range []string{
			"trace_list_rows", "trace_list_jobs", "traces", "logs", "metric_samples", "trace_sources",
			"trace_projections", "trace_projection_coverage", "projection_maintenance",
			"trace_delete_agents", "trace_delete_commands", "trace_delete_evidence", "trace_delete_evidence_media",
			"trace_delete_markers", "trace_delete_ownership", "trace_delete_writers",
			"trace_media", "trace_media_original", "trace_media_quota",
		} {
			_, err := db.Exec("DROP TABLE IF EXISTS " + prefix + "_" + suffix)
			require.NoError(t, err)
		}
	})
	ctx := context.Background()
	cfg := config{Enabled: true, TablePrefix: prefix, MaxQueryRange: time.Hour, QueryTimeout: 15 * time.Second, MaxLimit: 200}
	store := &oceanBaseStore{db: db, cfg: cfg}
	h := &handler{backend: store, cfg: cfg}
	start := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	fixture := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: start}
	const needle = "i\u0307_%中文"
	contextHash := strings.Repeat("a", 64)
	for i := 1; i <= 4; i++ {
		root, child := fixture.pair("scope", i)
		fixture.insert(t, []tracePageIntegrationSpan{root, child})
	}
	_, err = store.backfillTraceSources(ctx, org, "scope", 10)
	require.NoError(t, err)
	generation := integrationProjectionGeneration(t, db, prefix)
	for i := 1; i <= 4; i++ {
		root, _ := fixture.pair("scope", i)
		row := map[string]any{"trace_id": root.traceID, "start_time_unix_nano": fmt.Sprint(start.UnixNano()), "_contentComplete": i < 3}
		env := "prod"
		if i == 3 {
			row["_bodyUnavailable"] = true
		} else if i == 4 {
			row["_bodyUnavailable"] = false
			env = "other"
		}
		data, err := json.Marshal(row)
		require.NoError(t, err)
		// All four texts contain the literal, even the unreliable stale copies.
		// None of the previews contains it.
		projection := traceProjection{
			ProjectionContext: contextHash, MaintenanceGeneration: generation,
			SpaceID: "scope", TraceID: root.traceID, SourceRevision: 1, SemanticsVersion: 1,
			AgentUUID: "agent", AgentProduct: "Codex", UserID: "subject",
			Period: start.UnixMilli(), Status: 1, NodeCount: 2, Row: data, Preview: validProjection().Preview,
			Environment: &env, Tags: []string{fmt.Sprint(i)},
			InputText: strings.Repeat("x", 1300<<10) + needle, OutputText: fmt.Sprintf("result %d", i),
		}
		require.NoError(t, validateTraceProjection(projection))
		published, err := store.publishTraceProjection(ctx, org, projection)
		require.NoError(t, err)
		require.Equal(t, true, published.(map[string]any)["published"])
	}
	query := url.Values{
		"projection_context": {contextHash}, "space_id": {"scope"}, "agent_uuid": {"agent"}, "agent_product": {"Codex"}, "user": {"subject"},
		"from": {fmt.Sprint(start.UnixMilli())}, "to": {fmt.Sprint(start.Add(time.Minute).UnixMilli())},
		"page": {"1"}, "limit": {"1"}, "metadata_only": {"true"}, "allow_partial_content": {"true"}, "env": {"prod"}, "searchType": {"input"}, "keyword": {needle},
	}
	request := func(t *testing.T) map[string]any {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/api/v1/ai-vision/traces/read-model/page?"+query.Encode(), nil)
		r = r.WithContext(authtypes.NewContextWithClaims(ctx, authtypes.Claims{OrgID: org}))
		w := httptest.NewRecorder()
		h.ReadModel(w, r)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var page map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &page))
		require.Equal(t, "success", page["status"])
		return page["data"].(map[string]any)
	}
	for _, strategy := range []string{"json", "generated_column"} {
		t.Run(strategy, func(t *testing.T) {
			if strategy == "generated_column" {
				require.NoError(t, ingest.InitializeTraceContentColumn(ctx, db, prefix))
			}
			page := request(t)
			require.Equal(t, true, page["supported"], "%v", page)
			meta := page["meta"].(map[string]any)
			require.Equal(t, strategy, meta["contentCoverageStrategy"])
			require.Equal(t, needle, meta["keyword"])
			require.Equal(t, "", meta["input_keyword"])
			require.Equal(t, "input", meta["searchType"])
			require.Equal(t, false, meta["contentSearchComplete"])
			require.EqualValues(t, 1, meta["unsearchedContentItems"])
			require.EqualValues(t, 2, meta["totalItems"])
			require.EqualValues(t, 4, meta["windowTotalItems"])
			require.Equal(t, fmt.Sprintf("%032x", 2), tracePageIntegrationItems(t, page)[0]["trace_id"])
			require.Len(t, page["facets"].(map[string]any)["tags"], 2)
			query.Set("page", "2")
			require.Equal(t, fmt.Sprintf("%032x", 1), tracePageIntegrationItems(t, request(t))[0]["trace_id"])
			query.Set("page", "1")
		})
	}
	query.Del("keyword")
	query.Del("searchType")
	query.Set("input_keyword", needle)
	page := request(t)
	require.EqualValues(t, 2, page["meta"].(map[string]any)["totalItems"])
	query.Set("input_keyword", "i\u0307__中文")
	page = request(t)
	require.Empty(t, tracePageIntegrationItems(t, page))
	require.EqualValues(t, 1, page["meta"].(map[string]any)["unsearchedContentItems"])
	query.Set("searchType", "output")
	query.Set("keyword", "result 2")
	query.Set("input_keyword", needle)
	query.Set("tags", "2")
	page = request(t)
	require.Equal(t, true, page["supported"], "%v", page)
	meta := page["meta"].(map[string]any)
	require.Equal(t, needle, meta["input_keyword"])
	require.EqualValues(t, 1, meta["totalItems"])
	require.EqualValues(t, 0, meta["unsearchedContentItems"])
	require.Equal(t, true, meta["contentSearchComplete"])
	query.Del("tags")
	query.Del("env")
	require.Equal(t, readModelUnsupported("content_projection_incomplete"), request(t))
	query.Set("env", "prod")
	query.Del("allow_partial_content")
	require.Equal(t, readModelUnsupported("content_projection_incomplete"), request(t))
	query.Set("allow_partial_content", "true")
	// A legacy row with no explicit publication proof must still refuse
	// when it is the sole gap and its stored text cannot match the keyword.
	_, err = db.Exec("UPDATE "+store.readModelTable("trace_projections")+" SET row_json=JSON_REMOVE(row_json,'$._bodyUnavailable','$._contentComplete') WHERE org_id=? AND space_id=? AND trace_id IN (?,?)", org, "scope", fmt.Sprintf("%032x", 3), fmt.Sprintf("%032x", 4))
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("content_projection_incomplete"), request(t))
	query.Set("projection_context", strings.Repeat("b", 64))
	require.Equal(t, readModelUnsupported("projection_coverage_stale"), request(t))
	query.Add("allow_partial_content", "true")
	require.Equal(t, readModelUnsupported("invalid_allow_partial_content"), request(t))

	t.Run("superseded summary cannot supply hits, facets or window counts", func(t *testing.T) {
		id := fmt.Sprintf("%032x", 2)
		source := store.readModelTable("trace_sources")
		_, err := db.Exec("UPDATE "+source+" SET source_revision=2,dirty=TRUE WHERE org_id=? AND space_id=? AND trace_id=?", org, "scope", id)
		require.NoError(t, err)
		recorded, err := ingest.RecordTraceSummaryLimit(ctx, db, prefix, org, "scope", id, generation, 2)
		require.NoError(t, err)
		require.True(t, recorded)
		query.Set("projection_context", contextHash)
		query.Set("allow_partial_content", "true")
		query.Set("searchType", "input")
		query.Set("keyword", needle)
		query.Del("input_keyword")
		query.Set("tags", "1")
		require.Equal(t, readModelUnsupported("projection_coverage_stale"), request(t))
		query.Set("allow_partial_summaries", "true")
		query.Del("allow_partial_content")
		require.Equal(t, readModelUnsupported("partial_summaries_require_bounded_list"), request(t))
		query.Set("allow_partial_content", "true")
		// Row 3 now lacks proof. No receipt for row 2 can excuse that gap.
		query.Del("tags")
		require.Equal(t, readModelUnsupported("content_projection_incomplete"), request(t))
		query.Set("tags", "1")
		limited := request(t)
		require.Equal(t, true, limited["supported"], "%v", limited)
		meta := limited["meta"].(map[string]any)
		require.Equal(t, false, meta["summaryCoverageComplete"])
		require.Equal(t, false, meta["contentSearchComplete"])
		require.EqualValues(t, 0, meta["unsearchedContentItems"])
		require.EqualValues(t, 3, meta["windowTotalItems"])
		require.EqualValues(t, 1, meta["totalItems"])
		query.Del("keyword")
		query.Del("allow_partial_content")
		query.Del("tags")
		limited = request(t)
		require.Equal(t, true, limited["supported"])
		require.EqualValues(t, 2, limited["meta"].(map[string]any)["totalItems"])
		require.Equal(t, map[string]int{"1": 1, "3": 1}, tracePageIntegrationFacet(t, limited, "tags"))
		// Managed sweeps can skip a measured refusal. Legacy readers still
		// see the dirty revision and must not trust the preceding projection.
		for _, opt := range []bool{true, false} {
			page, err := store.dirtyTraceSources(ctx, org, "scope", contextHash, "", 10, "", "", false, dirtySourceOptions{summaryLimits: opt})
			require.NoError(t, err)
			items := page.(map[string]any)["data"].([]map[string]any)
			if opt {
				require.Empty(t, items)
			} else {
				require.Len(t, items, 1)
				require.Equal(t, id, items[0]["trace_id"])
			}
		}
		for _, change := range []struct {
			marker   any
			revision int
		}{
			{"bad", 2}, {nil, 2}, {fmt.Sprintf("%d:2", generation+1), 2}, {fmt.Sprintf("%d:2", generation), 3},
		} {
			_, err = db.Exec("UPDATE "+source+" SET summary_limit_v1=?,source_revision=? WHERE org_id=? AND space_id=? AND trace_id=?", change.marker, change.revision, org, "scope", id)
			require.NoError(t, err)
			require.Equal(t, readModelUnsupported("projection_coverage_stale"), request(t))
		}
		query.Del("allow_partial_summaries")
	})

	// Reuse the same IDs in a second Space to exercise the scope fence on
	// small hit sets. A capped source and a filtered-out row also carry the
	// literals, but neither belongs in the counts, facets or page.
	const scope = "literal-boundary"
	const candidates = 203
	spans := make([]tracePageIntegrationSpan, 0, candidates)
	projections := make([]traceProjection, 0, candidates)
	for i := 1; i <= candidates; i++ {
		root, _ := fixture.pair(scope, i)
		spans = append(spans, root)
		row := map[string]any{"trace_id": root.traceID, "start_time_unix_nano": fmt.Sprint(start.UnixNano()), "_contentComplete": true}
		output, env := "broad sparse", "prod"
		switch i {
		case 201:
			output = "broad"
		case 202:
			row["_contentComplete"], row["_bodyUnavailable"] = false, true
		case 203:
			env = "other"
		}
		data, err := json.Marshal(row)
		require.NoError(t, err)
		projections = append(projections, traceProjection{
			ProjectionContext: contextHash, MaintenanceGeneration: generation,
			SpaceID: scope, TraceID: root.traceID, SourceRevision: 1, SemanticsVersion: 1,
			AgentUUID: "agent", AgentProduct: "Codex", UserID: "subject", Period: start.UnixMilli(),
			Status: 1, NodeCount: 1, Row: data, Preview: validProjection().Preview, Environment: &env,
			Tags: []string{fmt.Sprint(i % 2)}, OutputText: output,
		})
	}
	fixture.insert(t, spans)
	for {
		progress, err := store.backfillTraceSources(ctx, org, scope, 500)
		require.NoError(t, err)
		if progress.(map[string]any)["complete"] == true {
			break
		}
		require.NotZero(t, progress.(map[string]any)["enrolled"])
	}
	for offset := 0; offset < len(projections); offset += projectionBatchLimit {
		values, err := store.publishTraceBatch(ctx, org, projections[offset:min(offset+projectionBatchLimit, len(projections))])
		require.NoError(t, err)
		for _, receipt := range values.(map[string]any)["data"].([]any) {
			require.Equal(t, true, receipt.(map[string]any)["published"], "%v", receipt)
		}
	}
	query = url.Values{
		"projection_context": {contextHash}, "space_id": {scope}, "agent_uuid": {"agent"}, "agent_product": {"Codex"}, "user": {"subject"},
		"from": {fmt.Sprint(start.UnixMilli())}, "to": {fmt.Sprint(start.Add(time.Minute).UnixMilli())},
		"limit": {"100"}, "metadata_only": {"true"}, "allow_partial_content": {"true"}, "env": {"prod"}, "searchType": {"output"},
	}
	for _, tc := range []struct {
		keyword string
		total   int
	}{{"absent", 0}, {"sparse", 200}, {"broad", 201}} {
		t.Run(tc.keyword, func(t *testing.T) {
			query.Set("keyword", tc.keyword)
			pages := (tc.total + 99) / 100
			wantEnv, wantTags := map[string]int{}, map[string]int{}
			if tc.total > 0 {
				wantEnv["prod"] = tc.total
				wantTags["0"], wantTags["1"] = tc.total/2, (tc.total+1)/2
			}
			next := tc.total
			for number := 1; number <= pages+1; number++ {
				query.Set("page", fmt.Sprint(number))
				page := request(t)
				require.Equal(t, true, page["supported"], "%v", page)
				meta := page["meta"].(map[string]any)
				require.EqualValues(t, tc.total, meta["totalItems"])
				require.EqualValues(t, pages, meta["totalPages"])
				require.EqualValues(t, candidates, meta["windowTotalItems"])
				require.EqualValues(t, 1, meta["unsearchedContentItems"])
				require.Equal(t, false, meta["contentSearchComplete"])
				require.Equal(t, wantEnv, tracePageIntegrationFacet(t, page, "env"))
				require.Equal(t, wantTags, tracePageIntegrationFacet(t, page, "tags"))
				items := tracePageIntegrationItems(t, page)
				require.Len(t, items, min(100, next))
				for _, item := range items {
					require.Equal(t, fmt.Sprintf("%032x", next), item["trace_id"])
					next--
				}
			}
			require.Zero(t, next)
		})
	}
	t.Run("refresh never exposes stale text or inflates confirmed facets", func(t *testing.T) {
		query.Set("page", "1")
		query.Set("allow_pending_summaries", "true")
		require.Equal(t, readModelUnsupported("pending_summaries_require_scoped_partial_list"), request(t))
		query.Set("allow_partial_summaries", "true")
		query.Add("allow_pending_summaries", "true")
		require.Equal(t, readModelUnsupported("invalid_allow_pending_summaries"), request(t))
		query.Set("allow_pending_summaries", "true")
		source := store.readModelTable("trace_sources")
		expire := func(n int) {
			_, err := db.Exec("UPDATE "+source+" SET dirty=TRUE,source_revision=2 WHERE org_id=? AND space_id=? AND trace_id<=?", org, scope, fmt.Sprintf("%032x", n))
			require.NoError(t, err)
		}
		expire(2)
		query.Del("allow_pending_summaries")
		require.Equal(t, readModelUnsupported("projection_coverage_stale"), request(t))
		query.Set("allow_pending_summaries", "true")
		for _, limited := range []bool{false, true} {
			if limited {
				recorded, err := ingest.RecordTraceSummaryLimit(ctx, db, prefix, org, scope, projections[0].TraceID, generation, 2)
				require.NoError(t, err)
				require.True(t, recorded)
			}
			query.Set("page", "2")
			page := request(t)
			require.Equal(t, true, page["supported"], "%v", page)
			meta := page["meta"].(map[string]any)
			require.Equal(t, true, meta["summaryRefreshPending"])
			require.Equal(t, limited, meta["summaryCapacityLimited"])
			require.Equal(t, false, meta["summaryCoverageComplete"])
			require.Equal(t, false, meta["contentSearchComplete"])
			require.EqualValues(t, 1, meta["unsearchedContentItems"])
			require.EqualValues(t, 199, meta["totalItems"])
			require.EqualValues(t, 201, meta["windowTotalItems"])
			require.Equal(t, map[string]int{"0": 99, "1": 100}, tracePageIntegrationFacet(t, page, "tags"))
			items := tracePageIntegrationItems(t, page)
			require.Len(t, items, 99)
			require.Equal(t, projections[2].TraceID, items[98]["trace_id"])
		}
		query.Set("page", "1")
		query.Set("keyword", "absent")
		require.Equal(t, true, request(t)["meta"].(map[string]any)["summaryRefreshPending"])
		// A correct source revision must immediately re-enter. The other
		// capacity refusal stays in force without a spurious refresh flag.
		p := projections[1]
		p.SourceRevision = 2
		p.OutputText = "updated"
		published, err := store.publishTraceProjection(ctx, org, p)
		require.NoError(t, err)
		require.Equal(t, true, published.(map[string]any)["published"])
		query.Set("keyword", "updated")
		recovered := request(t)
		meta := recovered["meta"].(map[string]any)
		require.NotContains(t, meta, "summaryRefreshPending")
		require.NotContains(t, meta, "summaryCapacityLimited")
		require.Equal(t, false, meta["summaryCoverageComplete"])
		require.EqualValues(t, 1, meta["totalItems"])
		require.Equal(t, p.TraceID, tracePageIntegrationItems(t, recovered)[0]["trace_id"])
		query.Del("keyword")
		query.Del("allow_partial_content")
		_, err = db.Exec("UPDATE "+source+" SET scope_valid=FALSE WHERE org_id=? AND space_id=? AND trace_id=?", org, scope, p.TraceID)
		require.NoError(t, err)
		require.Equal(t, readModelUnsupported("projection_coverage_stale"), request(t))
		_, err = db.Exec("UPDATE "+source+" SET scope_valid=TRUE WHERE org_id=? AND space_id=? AND trace_id=?", org, scope, p.TraceID)
		require.NoError(t, err)
		expire(200)
		bounded := request(t)
		require.Equal(t, true, bounded["supported"], "%v", bounded)
		require.EqualValues(t, 2, bounded["meta"].(map[string]any)["totalItems"])
		expire(201)
		require.Equal(t, readModelUnsupported("projection_coverage_stale"), request(t))
	})
}
