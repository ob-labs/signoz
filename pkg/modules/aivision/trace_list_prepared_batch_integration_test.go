package aivision

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/require"
)

// Exercise the actual driver and OceanBase's handling of mixed widths, utf8mb4
// and binary sort keys. Use a private schema prefix in the supplied test DB.
func TestOceanBasePreparedBatchWrites(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set SIGNOZ_TEST_OCEANBASE_DSN for isolated SQL validation")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	prefix := "batch_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	defer func() {
		for _, suffix := range []string{"trace_list_jobs", "trace_list_rows", "trace_sources", "trace_projections", "trace_projection_coverage", "projection_maintenance"} {
			_, e := db.Exec("DROP TABLE IF EXISTS " + s.readModelTable(suffix))
			require.NoError(t, e)
		}
	}()
	require.NoError(t, ingest.InitializeTraceReadModelTracking(ctx, db, prefix))
	require.NoError(t, ingest.InitializeTraceListPreparationSchema(ctx, db, prefix))
	const org = "batch-test"
	p := validPreparedRequest()
	_, err = db.Exec("INSERT INTO "+s.readModelTable("trace_projection_coverage")+" (org_id,space_id,complete) VALUES (?,?,TRUE)", org, p.SpaceID)
	require.NoError(t, err)
	var args []any
	for i := 0; i < 101; i++ {
		args = append(args, org, p.SpaceID, fmt.Sprintf("%032x", i+1), i+1, p.User, p.AgentProduct)
	}
	_, err = db.Exec("INSERT INTO "+s.readModelTable("trace_sources")+" (org_id,space_id,trace_id,source_revision,user_id,agent_product,scope_valid,min_timestamp,max_timestamp,dirty) VALUES "+
		strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,?,TRUE,110000000,110000000,TRUE),", 101), ","), args...)
	require.NoError(t, err)
	for _, sample := range []struct {
		order string
		width int
	}{{"name.asc", 12}, {"name.desc", 63200}} {
		p.QuerySpec["orderBy"] = sample.order
		result, err := s.traceListPrepare(ctx, org, p)
		require.NoError(t, err)
		query := result.(map[string]any)["query_id"].(string)
		// Each sentinel differs by just one scope key from a real pending row.
		table := s.readModelTable("trace_list_rows")
		otherQuery := fmt.Sprintf("%064x", sample.width)
		for _, scope := range [][3]string{{"other", p.SpaceID, query}, {org, "other", query}, {org, p.SpaceID, otherQuery}} {
			_, err := db.Exec("INSERT INTO "+table+" (org_id,space_id,query_id,trace_id,source_revision) VALUES (?,?,?,?,1)",
				scope[0], scope[1], scope[2], fmt.Sprintf("%032x", 1))
			require.NoError(t, err)
		}
		done := 0
		for _, count := range []int{100, 1} {
			work, err := s.traceListWork(ctx, org, p.SpaceID, p.ProjectionContext, "worker", 100)
			require.NoError(t, err)
			job := work.(map[string]any)["job"].(map[string]any)
			require.Equal(t, query, job["query_id"])
			candidates := job["candidates"].([]map[string]any)
			require.Len(t, candidates, count)
			publication := traceListPublishRequest{SpaceID: p.SpaceID, QueryID: query, MaintenanceGeneration: job["maintenance_generation"].(int64), LeaseToken: job["lease_token"].(string)}
			for i, candidate := range candidates {
				item := validPreparedRow()
				item.TraceID = candidate["trace_id"].(string)
				item.SourceRevision, err = asInt64(candidate["source_revision"])
				require.NoError(t, err)
				item.SortKey = fmt.Sprintf("00ffff80%04x00", i)
				item.Facets["tags"] = []string{"蓝色 · build 🔎"}
				name := fmt.Sprintf("发布 🚀 %d ", i)
				if i > 0 {
					name += strings.Repeat("x", sample.width)
				}
				item.Row, err = json.Marshal(map[string]any{"trace_id": item.TraceID, "name": name, "ioPreview": validProjection().Preview})
				require.NoError(t, err)
				publication.Rows = append(publication.Rows, item)
			}
			started := time.Now()
			receipt, err := s.traceListPublish(ctx, org, publication)
			require.NoError(t, err)
			t.Logf("publish count=%d width=%d elapsed=%s", count, sample.width, time.Since(started))
			require.Equal(t, true, receipt.(map[string]any)["published"])
			done += count
			var prepared int
			require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE org_id=? AND space_id=? AND query_id=? AND prepared=TRUE", org, p.SpaceID, query).Scan(&prepared))
			require.Equal(t, done, prepared)
			for _, item := range publication.Rows {
				var key, raw, facets string
				require.NoError(t, db.QueryRow("SELECT sort_key,row_json,facets_json FROM "+table+" WHERE org_id=? AND space_id=? AND query_id=? AND trace_id=?", org, p.SpaceID, query, item.TraceID).Scan(&key, &raw, &facets))
				require.Equal(t, item.SortKey, hex.EncodeToString([]byte(key)))
				require.Equal(t, string(item.Row), raw)
				encoded, err := json.Marshal(item.Facets)
				require.NoError(t, err)
				require.Equal(t, string(encoded), facets)
			}
		}
		var pending int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE query_id IN (?,?) AND prepared=FALSE AND row_json IS NULL", query, otherQuery).Scan(&pending))
		require.Equal(t, 3, pending)
	}
	t.Run("superseded jobs release capacity and reject late publication", func(t *testing.T) {
		const space = "stale-batches"
		_, err := db.Exec("INSERT INTO "+s.readModelTable("trace_projection_coverage")+" (org_id,space_id,complete) VALUES (?,?,TRUE)", org, space)
		require.NoError(t, err)
		sources := s.readModelTable("trace_sources")
		prepare := func(i int) map[string]any {
			req := validPreparedRequest()
			req.SpaceID, req.TargetWindow = space, true
			req.QuerySpec["trace_id"] = fmt.Sprintf("%032x", i)
			result, err := s.traceListPrepare(ctx, org, req)
			require.NoError(t, err)
			return result.(map[string]any)
		}
		claim := func() any {
			work, err := s.traceListWork(ctx, org, space, p.ProjectionContext, "worker", 100)
			require.NoError(t, err)
			return work.(map[string]any)["job"]
		}
		for i := 1; i <= 9; i++ {
			_, err = db.Exec("INSERT INTO "+sources+" (org_id,space_id,trace_id,source_revision,user_id,agent_product,scope_valid,min_timestamp,max_timestamp,dirty) VALUES (?,?,?,1,?,?,TRUE,110000000,110000000,TRUE)", org, space, fmt.Sprintf("%032x", i), p.User, p.AgentProduct)
			require.NoError(t, err)
			if i <= 8 {
				require.Empty(t, prepare(i)["reason"])
			}
		}
		require.Equal(t, 3037, prepare(9)["failureCode"])
		old := claim().(map[string]any)
		_, err = db.Exec("UPDATE "+sources+" SET source_revision=2 WHERE org_id=? AND space_id=?", org, space)
		require.NoError(t, err)
		require.Nil(t, claim(), "none of the stale rows should reach raw snapshot retrieval")
		late, err := s.traceListPublish(ctx, org, traceListPublishRequest{
			SpaceID: space, QueryID: old["query_id"].(string), MaintenanceGeneration: old["maintenance_generation"].(int64),
			LeaseToken: old["lease_token"].(string), Rows: []traceListPreparedRow{validPreparedRow()},
		})
		require.NoError(t, err)
		require.Equal(t, readModelUnsupported("preparation_lease_expired"), late)
		refreshed := prepare(1)
		require.Empty(t, refreshed["reason"])
		_, err = db.Exec("DELETE FROM "+sources+" WHERE org_id=? AND space_id=? AND trace_id=?", org, space, fmt.Sprintf("%032x", 1))
		require.NoError(t, err)
		require.Empty(t, prepare(9)["reason"])
		// Put the missing source ahead of the new job even if created
		// in the same second. The worker must reach the live job in one poll.
		_, err = db.Exec("UPDATE "+s.readModelTable("trace_list_jobs")+" SET created_at=1 WHERE org_id=? AND space_id=? AND query_id=?", org, space, refreshed["query_id"])
		require.NoError(t, err)
		candidates := claim().(map[string]any)["candidates"].([]map[string]any)
		require.Len(t, candidates, 1)
		require.Equal(t, fmt.Sprintf("%032x", 9), candidates[0]["trace_id"])
		require.Equal(t, int64(2), candidates[0]["source_revision"])
	})
	t.Run("exact manifest ignores unrelated dirty sources", func(t *testing.T) {
		target := fmt.Sprintf("%032x", 2)
		for _, alias := range []string{"trace_id", "traceId"} {
			one := validPreparedRequest()
			one.QuerySpec[alias] = target
			require.Empty(t, one.targetIDs())
			one.TargetWindow = true
			result, err := s.traceListPrepare(ctx, org, one)
			require.NoError(t, err)
			query := result.(map[string]any)["query_id"].(string)
			var count int
			var id string
			require.NoError(t, db.QueryRow("SELECT COUNT(*),MIN(trace_id) FROM "+s.readModelTable("trace_list_rows")+" WHERE org_id=? AND space_id=? AND query_id=?", org, one.SpaceID, query).Scan(&count, &id))
			require.Equal(t, 1, count)
			require.Equal(t, target, id)
			current, err := s.traceListPrepare(ctx, org, one)
			require.NoError(t, err)
			require.Equal(t, result, current)
		}
		require.Empty(t, traceListPrepareRequest{TargetWindow: true, QuerySpec: map[string]any{"searchType": "traceId", "keyword": target}}.targetIDs())
		require.Empty(t, traceListPrepareRequest{TargetWindow: true, QuerySpec: map[string]any{"traceId": target, "trace_id": "other"}}.targetIDs())
		require.NoError(t, ingest.InitializeTraceProjectionSummaries(ctx, db, prefix))
		generation := integrationProjectionGeneration(t, db, prefix)
		refused := fmt.Sprintf("%032x", 3)
		ok, err := ingest.RecordTraceSummaryLimit(ctx, db, prefix, org, p.SpaceID, refused, generation, 3)
		require.NoError(t, err)
		require.True(t, ok)
		batch := validPreparedRequest()
		batch.TargetWindow = true
		ids := []any{target, fmt.Sprintf("%032x", 1)}
		batch.QuerySpec["filters"] = []any{map[string]any{"field": "trace_id", "op": "in", "value": ids}}
		result, err := s.traceListPrepare(ctx, org, batch)
		require.NoError(t, err)
		require.Equal(t, 2, result.(map[string]any)["progress"].(map[string]any)["total"])
		ids[1] = refused
		result, err = s.traceListPrepare(ctx, org, batch)
		require.NoError(t, err)
		require.Equal(t, "source_metadata_payload_limit", result.(map[string]any)["reason"])
	})
}
