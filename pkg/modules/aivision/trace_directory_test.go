package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func directoryRequest() traceListPrepareRequest {
	p := validPreparedRequest()
	p.AllowDirectoryRows = true
	p.QuerySpec = map[string]any{"fields": []any{"trace_id"}, "orderBy": "start_time_unix_nano.desc", "searchType": "traceId", "filters": []any{}, "allow_partial_summaries": true}
	return p
}

func TestDirectoryGate(t *testing.T) {
	req := directoryRequest()
	p, ok := req.directoryParams(1, 5)
	require.True(t, ok)
	req.AllowDirectoryRows = false
	id, err := traceListQueryID(req)
	require.NoError(t, err)
	opt, err := traceListQueryID(directoryRequest())
	require.NoError(t, err)
	require.NotEqual(t, id, opt)
	for key, value := range map[string]any{
		"filters": []any{map[string]any{"field": "trace_id"}}, "env": "prod", "keyword": "a", "orderBy": "duration.desc",
		"allow_partial_content": true, "allow_partial_summaries": false, "unknown": true, "purpose": "diagnosis_input",
	} {
		req := directoryRequest()
		req.QuerySpec[key] = value
		_, ok := req.directoryParams(1, 5)
		require.False(t, ok, key)
	}
	for _, mutate := range []func(*nativeListParams){
		func(p *nativeListParams) { p.Keyword = "x" }, func(p *nativeListParams) { p.Username = "reader" },
		func(p *nativeListParams) { p.TraceID = "abc" }, func(p *nativeListParams) { p.InputKeyword = "query" },
		func(p *nativeListParams) { p.MetadataOnly = false }, func(p *nativeListParams) { p.AllowPartialSummaries = false },
		func(p *nativeListParams) { p.AgentUUID = "" }, func(p *nativeListParams) { p.AgentProduct = "" },
		func(p *nativeListParams) { p.OrderBy = "duration.asc" }, func(p *nativeListParams) { p.Filters = []nativeFilter{{Field: "environment"}} },
	} {
		other := p
		mutate(&other)
		require.False(t, other.directoryAllowed())
	}
}

// Enumerate all placements, including ties, all-directory pages, pages
// beyond the last item and pages crossing the guaranteed healthy prefix.
func TestDirectoryMixedPagination(t *testing.T) {
	for _, asc := range []bool{false, true} {
		for mask := 0; mask < 64; mask++ {
			var all, healthy []directoryKey
			var dirs []directoryEntry
			for i := 0; i < 6; i++ {
				key := directoryKey{fmt.Sprint(i), int64(i / 3)}
				all = append(all, key)
				if mask&(1<<i) != 0 {
					dirs = append(dirs, directoryEntry{directoryKey: key})
				} else {
					healthy = append(healthy, key)
				}
			}
			if !asc {
				slices.Reverse(all)
				slices.Reverse(healthy)
				slices.Reverse(dirs)
			}
			for limit := 1; limit <= 6; limit++ {
				for offset := 0; offset <= 8; offset += limit {
					skip := min(offset, len(dirs))
					page := directoryPage{offset: offset - skip}
					subset := healthy[min(page.offset, len(healthy)):min(offset+limit, len(healthy))]
					page.place(nativeListParams{Limit: limit}, dirs[:min(len(dirs), offset+limit)], subset, skip, asc)
					var normal []map[string]any
					for _, key := range healthy[min(page.offset, len(healthy)):min(page.offset+page.limit, len(healthy))] {
						normal = append(normal, map[string]any{"trace_id": key.id})
					}
					got := page.merge(normal)
					want := all[min(offset, len(all)):min(offset+limit, len(all))]
					require.Len(t, got, len(want))
					for i, w := range want {
						require.Equal(t, w.id, got[i]["trace_id"])
					}
				}
			}
		}
	}
}

func TestOceanBaseTraceDirectory(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set SIGNOZ_TEST_OCEANBASE_DSN for isolated SQL validation")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	org := valuer.GenerateUUID().StringValue()
	prefix := "td_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	defer func() {
		for _, suffix := range []string{
			"trace_list_rows", "trace_list_jobs", "traces", "logs", "metric_samples", "trace_sources",
			"trace_projections", "trace_projection_coverage", "projection_maintenance",
			"trace_delete_agents", "trace_delete_commands", "trace_delete_evidence", "trace_delete_evidence_media",
			"trace_delete_markers", "trace_delete_ownership", "trace_delete_writers",
			"trace_media", "trace_media_original", "trace_media_quota", "trace_ingest_w1", "span_ingest_w1",
		} {
			_, err := db.Exec("DROP TABLE IF EXISTS " + store.readModelTable(suffix))
			require.NoError(t, err)
		}
	}()
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "test", TraceWriteIsolationEnabled: true}, slog.New(slog.DiscardHandler)))
	req := directoryRequest()
	generation := integrationProjectionGeneration(t, db, prefix)
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := db.Exec(query, args...)
		require.NoError(t, err)
	}
	exec("INSERT INTO "+store.readModelTable("trace_projection_coverage")+" (org_id,space_id,complete) VALUES (?,?,TRUE)", org, req.SpaceID)
	ledger := store.readModelTable("trace_ingest_w1")
	// The actual schema is populated with ledger and source facts only.
	// No raw spans can supply the rows below.
	for i := 1; i <= 9; i++ {
		id := fmt.Sprintf("%032x", i)
		exec("INSERT INTO "+store.readModelTable("trace_sources")+" (org_id,space_id,trace_id,source_revision,user_id,agent_product,scope_valid,min_timestamp,max_timestamp,dirty) VALUES (?,?,?,3,?,?,TRUE,110000000,110000001,TRUE)", org, req.SpaceID, id, req.User, req.AgentProduct)
		if i == 1 || i == 3 {
			p := validProjection()
			p.TraceID, p.SourceRevision, p.MaintenanceGeneration = id, 3, generation
			p.SpaceID, p.AgentUUID, p.AgentProduct, p.UserID, p.Period = req.SpaceID, req.AgentUUID, req.AgentProduct, req.User, 110
			p.Row = json.RawMessage(fmt.Sprintf(`{"trace_id":"%s","start_time_unix_nano":"110000000"}`, id))
			p.Tags = []string{"healthy"}
			result, err := store.publishTraceProjection(ctx, org, p)
			require.NoError(t, err)
			require.Equal(t, true, result.(map[string]any)["published"], "%v", result)
			continue
		}
		if i != 9 {
			recorded, err := ingest.RecordTraceSummaryLimit(ctx, db, prefix, org, req.SpaceID, id, generation, 3)
			require.NoError(t, err)
			require.True(t, recorded)
		}
		agent, product, user, space, tenant, start := req.AgentUUID, req.AgentProduct, req.User, req.SpaceID, org, 110000000
		switch i {
		case 4:
			agent = "Agent"
		case 5:
			product = "Product"
		case 6:
			user = "other"
		case 7:
			space = "other"
		case 8:
			tenant = "other"
		}
		exec("INSERT INTO "+ledger+" (org_id,space_id,trace_id,agent_uuid,agent_product,user_id,min_timestamp,max_timestamp,write_revision,accepted_spans,rejected_spans,normalized_bytes) VALUES (?,?,?,?,?,?,?,110000001,1,42,0,150000000)", tenant, space, id, agent, product, user, start)
	}
	p, ok := req.directoryParams(1, 2)
	require.True(t, ok)
	p.ProjectionContext = req.ProjectionContext
	p.AllowPendingSummaries = true
	direct := func(params nativeListParams) map[string]any {
		t.Helper()
		result, err := store.readModelPage(ctx, org, params)
		require.NoError(t, err)
		return result.(map[string]any)
	}
	check := func(page map[string]any, ids ...int) {
		t.Helper()
		require.Equal(t, true, page["supported"], "%v", page)
		meta := page["meta"].(map[string]any)
		require.Equal(t, 1, meta["directoryItems"])
		require.Equal(t, 3, meta["totalItems"])
		require.Equal(t, 3, meta["windowTotalItems"])
		require.Equal(t, 2, meta["totalPages"])
		require.Equal(t, false, meta["summaryCoverageComplete"])
		rows := page["data"].([]map[string]any)
		require.Len(t, rows, len(ids))
		for i, id := range ids {
			key := fmt.Sprintf("%032x", id)
			require.Equal(t, key, rows[i]["trace_id"])
			if id == 2 {
				require.Equal(t, map[string]any{"trace_id": key, "summaryState": "directory_only", "sourceRevision": int64(3), "start_time_unix_nano": "110000000", "span_count": int64(42), "normalizedBytes": int64(150000000), "resource.attributes.aivision.agent.id": req.AgentUUID, "resource.attributes.aivision.space.id": req.SpaceID}, rows[i])
			}
		}
	}
	check(direct(p), 3, 2)
	p.Page = 2
	check(direct(p), 1)
	p.Page, p.OrderBy = 1, "start_time_unix_nano.asc"
	check(direct(p), 1, 2)
	p.Tags = []string{"healthy"}
	require.Equal(t, 2, direct(p)["meta"].(map[string]any)["totalItems"])
	p.Tags = nil
	p.AllowDirectoryRows = false
	require.Equal(t, 2, direct(p)["meta"].(map[string]any)["totalItems"])
	p.AllowDirectoryRows = true
	strict := p
	strict.AllowPartialSummaries, strict.AllowPendingSummaries = false, false
	require.Equal(t, readModelUnsupported("projection_coverage_stale"), direct(strict))

	result, err := store.traceListPrepare(ctx, org, req)
	require.NoError(t, err)
	query := result.(map[string]any)["query_id"].(string)
	work, err := store.traceListWork(ctx, org, req.SpaceID, req.ProjectionContext, "worker", 25)
	require.NoError(t, err)
	job := work.(map[string]any)["job"].(map[string]any)
	pub := traceListPublishRequest{SpaceID: req.SpaceID, QueryID: query, MaintenanceGeneration: generation, LeaseToken: job["lease_token"].(string)}
	for i := 1; i <= 9; i++ {
		item := traceListPreparedRow{TraceID: fmt.Sprintf("%032x", i), SourceRevision: 3}
		switch i {
		case 1, 3:
			item.Matches, item.Eligible = true, true
			item.SortKey = fmt.Sprintf("%02x", 10-i)
			item.Row, err = json.Marshal(map[string]any{"trace_id": item.TraceID, "start_time_unix_nano": "110000000", "ioPreview": validProjection().Preview})
			require.NoError(t, err)
		case 9: // No worker proof of a capacity refusal.
		default:
			item.Row = json.RawMessage(`{"_summaryUnavailable":true}`)
		}
		pub.Rows = append(pub.Rows, item)
	}
	result, err = store.traceListPublish(ctx, org, pub)
	require.NoError(t, err)
	require.Equal(t, true, result.(map[string]any)["published"], "%v", result)
	prepared := func(page int) map[string]any {
		t.Helper()
		result, err := store.traceListPage(ctx, org, req.SpaceID, query, page, 2)
		require.NoError(t, err)
		return result.(map[string]any)
	}
	check(prepared(1), 3, 2)
	check(prepared(2), 1)
	exec("UPDATE "+ledger+" SET min_timestamp=109999999 WHERE trace_id=?", fmt.Sprintf("%032x", 2))
	require.Equal(t, 2, prepared(1)["meta"].(map[string]any)["totalItems"])
	exec("DROP TABLE " + ledger)
	for _, result := range []map[string]any{direct(p), prepared(1)} {
		meta := result["meta"].(map[string]any)
		require.NotContains(t, meta, "directoryItems")
		require.Equal(t, 2, meta["totalItems"])
	}
}
