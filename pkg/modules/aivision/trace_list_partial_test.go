package aivision

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/stretchr/testify/require"
)

func TestPreparedPartialSummaryValidation(t *testing.T) {
	p := validPreparedRequest()
	before, _ := traceListQueryID(p)
	p.PartialSummaries = true
	after, _ := traceListQueryID(p)
	require.NotEqual(t, before, after)
	// The original opt-in worker could discard a confirmed match on sort overflow.
	require.NotEqual(t, "11eb7d212c583f1674a8525e93d5de28d545ed04df4fe11ba0b240c092623f95", after)
	row := traceListPreparedRow{TraceID: "abc", SourceRevision: 1, Eligible: true, SummaryState: "unknown"}
	require.NoError(t, validateTraceListPreparedRow(row))
	row.Eligible = false
	require.Error(t, validateTraceListPreparedRow(row))
	row.Eligible = true
	row.Matches = true
	row.SortKey = "01"
	row.Row = json.RawMessage(`{"trace_id":"abc","summaryPartial":true,"summaryReason":"source_trace_payload_limit","duration_ms":1,"span_count":765,"start_time_unix_nano":"150000000","end_time_unix_nano":"151000000","resource.attributes.aivision.space.id":"space","resource.attributes.aivision.agent.id":"agent"}`)
	require.Error(t, validateTraceListPreparedRow(row))
	row.SummaryState = "partial"
	require.NoError(t, validateTraceListPreparedRow(row))
	var obj map[string]any
	require.NoError(t, json.Unmarshal(row.Row, &obj))
	require.NoError(t, validatePartialTraceRow(row, &p))
	for key, invalid := range map[string]any{
		"name": map[string]string{"input": "hidden"}, "span_count": 1.5, "start_time_unix_nano": "200000000",
		"end_time_unix_nano": "invalid", "duration_ms": false, "status_code": -1,
		"resource.attributes.aivision.space.id": "other", "resource.attributes.aivision.agent.id": "other",
	} {
		original := obj[key]
		obj[key] = invalid
		row.Row, _ = json.Marshal(obj)
		require.Error(t, validatePartialTraceRow(row, &p), key)
		if original == nil {
			delete(obj, key)
		} else {
			obj[key] = original
		}
	}
	for _, key := range []string{"attributes.gen_ai.input.messages", "ioPreview", "payload", "_matchedContentSources", "usage"} {
		obj[key] = "forbidden"
		row.Row, _ = json.Marshal(obj)
		require.Error(t, validateTraceListPreparedRow(row))
		delete(obj, key)
	}
}

func TestPreparedPartialConfirmedMatch(t *testing.T) {
	const revision int64 = 9007199254740993
	req := validPreparedRequest()
	req.PartialSummaries = true
	row := traceListPreparedRow{TraceID: "abc", SourceRevision: revision, Eligible: true, Matches: true, SummaryState: "partial", SortKey: "01"}
	data := map[string]any{
		"trace_id": "abc", "summaryPartial": true, "summaryReason": "summary_row_capacity",
		"span_count": 1, "duration_ms": 1, "start_time_unix_nano": "150000000", "end_time_unix_nano": "151000000",
		"resource.attributes.aivision.space.id": "space", "resource.attributes.aivision.agent.id": "agent",
		"_confirmedMatchRevision": revision,
	}
	check := func() error {
		var err error
		row.Row, err = json.Marshal(data)
		require.NoError(t, err)
		if err := validateTraceListPreparedRow(row); err != nil {
			return err
		}
		return validatePartialTraceRow(row, &req)
	}

	// Non-content filters need no media flag. Bind the match to the exact
	// int64 revision, including adjacent revisions beyond float64 precision.
	require.NoError(t, check())
	for _, invalid := range []any{nil, true, "9007199254740993", 1.5, 0, -1, revision - 1} {
		data["_confirmedMatchRevision"] = invalid
		require.Error(t, check(), "revision %v", invalid)
	}
	data["_confirmedMatchRevision"] = revision
	data["summaryReason"] = "source_trace_payload_limit"
	require.Error(t, check())
	data["summaryReason"] = "summary_row_capacity"
	data["ioPreview"] = map[string]any{"input": "forbidden"}
	require.Error(t, check())
	delete(data, "ioPreview")

	mcp := map[string]any{"topic": "mcp", "spanId": "ab1", "spanStartNs": "150000000", "sourceRevision": "2"}
	pdf := map[string]any{"topic": "pdf", "spanId": "bc2", "spanStartNs": "150000000", "sourceRevision": "3", "direction": "output"}
	for _, allow := range []bool{false, true} {
		req.QuerySpec["_allow_sensitive_media"] = allow
		require.Error(t, check(), "a confirmed content match needs a locator")
	}
	delete(req.QuerySpec, "_allow_sensitive_media")
	data["_matchedContentSources"] = []any{mcp}
	require.Error(t, check(), "missing media scope")
	req.QuerySpec["_allow_sensitive_media"] = "true"
	require.Error(t, check())
	req.QuerySpec["_allow_sensitive_media"] = false
	require.NoError(t, check())
	data["_matchedContentSources"] = []any{mcp, pdf}
	require.Error(t, check(), "masked media cannot accompany a non-file locator")
	req.QuerySpec["_allow_sensitive_media"] = true
	require.NoError(t, check())
	delete(data, "_confirmedMatchRevision")
	require.Error(t, check(), "metadata-only summaries cannot carry content evidence")
	data["_confirmedMatchRevision"] = revision
	for _, invalid := range []any{nil, []any{}, []any{mcp, mcp}, []any{"invalid"}} {
		data["_matchedContentSources"] = invalid
		require.Error(t, check())
	}
	pdf["url"] = "forbidden"
	data["_matchedContentSources"] = []any{pdf}
	require.Error(t, check())
}

func TestPreparedExpiredFailureKeepsCause(t *testing.T) {
	db, prefix, org := newPreparedTraceListDB(t)
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	p := validPreparedRequest()
	ctx := context.Background()
	_, err := db.Exec("INSERT INTO "+s.readModelTable("trace_projection_coverage")+" (org_id,space_id,complete) VALUES (?,?,TRUE)", org, p.SpaceID)
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO "+s.readModelTable("trace_sources")+" (org_id,space_id,trace_id,source_revision,user_id,agent_product,scope_valid,min_timestamp,max_timestamp) VALUES (?,?,?,3,?,?,TRUE,?,?)", org, p.SpaceID, "abc", p.User, p.AgentProduct, 150000000, 150000000)
	require.NoError(t, err)
	initial, err := s.traceListPrepare(ctx, org, p)
	require.NoError(t, err)
	id := initial.(map[string]any)["query_id"].(string)
	_, err = db.Exec("UPDATE "+s.readModelTable("trace_list_jobs")+" SET state='failed',reason='source_trace_payload_limit',failure_code=3036,expires_at=? WHERE query_id=?", time.Now().Unix()-1, id)
	require.NoError(t, err)
	result, err := s.traceListPrepare(ctx, org, p)
	require.NoError(t, err)
	require.Equal(t, "source_trace_payload_limit", result.(map[string]any)["reason"])
	result, err = s.traceListPage(ctx, org, p.SpaceID, id, 1, 20)
	require.NoError(t, err)
	require.Equal(t, "source_trace_payload_limit", result.(map[string]any)["reason"])
}

// Exercise the pre-upgrade cache layout on this test's disposable tables.
func TestOceanBasePreparedPartialUpgrade(t *testing.T) {
	db, prefix, org := newPreparedTraceListDB(t)
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	rows := s.readModelTable("trace_list_rows")
	_, err := db.Exec("ALTER TABLE " + rows + " DROP COLUMN summary_state")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO "+rows+" (org_id,space_id,query_id,trace_id,source_revision,prepared,eligible) VALUES (?,'space','q','abc',3,TRUE,TRUE)", org)
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, ingest.InitializeTraceListPreparationSchema(context.Background(), db, prefix))
	}
	var state string
	var revision int64
	require.NoError(t, db.QueryRow("SELECT summary_state,source_revision FROM "+rows+" WHERE org_id=? AND prepared=TRUE", org).Scan(&state, &revision))
	require.Empty(t, state)
	require.Equal(t, int64(3), revision)
}
