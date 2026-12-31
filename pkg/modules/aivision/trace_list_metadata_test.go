package aivision

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/stretchr/testify/require"
)

func listMetadataRequest(h *handler, org, query string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, "/api/v1/ai-vision/traces/read-model/list-metadata?"+query, nil)
	r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: org}))
	w := httptest.NewRecorder()
	h.ReadModel(w, r)
	return w
}

func TestTraceListMetadataRequiresExplicitScopeAndWindow(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	cfg := config{Enabled: true, TablePrefix: "test", MaxQueryRange: 31 * 24 * time.Hour, QueryTimeout: time.Second}
	h := &handler{cfg: cfg, backend: &oceanBaseStore{db: db, cfg: cfg}, logger: slog.New(slog.DiscardHandler)}
	for _, q := range []string{
		"space_id=space&trace_id=abc&from=1",
		"space_id=space&trace_id=abc&from=1&to=1",
		"space_id=space&trace_id=abc&from=1&to=2678400002",
		"space_id=space&trace_id=abc&from=9223372036854&to=9223372036855",
		"space_id=space&trace_id=abc&from=1&to=2&agent_uuid=other",
		"space_id=space&trace_id=abc&from=1&to=2&trace_id=def",
		"space_id=space&trace_id=xyz&from=1&to=2",
		"space_id=&trace_id=abc&from=1&to=2",
	} {
		w := listMetadataRequest(h, supplementTestOrg, q)
		require.Equal(t, http.StatusBadRequest, w.Code, q)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOceanBaseTraceListMetadata(t *testing.T) {
	db, prefix, org := newPreparedTraceListDB(t)
	cfg := config{Enabled: true, TablePrefix: prefix, MaxQueryRange: 31 * 24 * time.Hour, QueryTimeout: 30 * time.Second}
	s := &oceanBaseStore{db: db, cfg: cfg}
	h := &handler{cfg: cfg, backend: s, logger: slog.New(slog.DiscardHandler)}
	ctx := context.Background()
	f := tracePageIntegrationFixture{db: db, table: s.tracesTable(), org: org, start: time.UnixMilli(100)}
	root, child := f.pair("space", 1)
	child.start = time.UnixMilli(200).UnixNano()
	child.end = time.UnixMilli(1200).UnixNano()
	f.insert(t, []tracePageIntegrationSpan{root, child})
	// A generated input crosses the raw Span source ceiling without
	// transferring the content into the test process.
	_, err := db.Exec("UPDATE "+f.table+" SET attributes=JSON_OBJECT('gen_ai.input.messages',"+traceFixtureRepeatSQL('x', 32<<20)+") WHERE span_id=?", child.spanID)
	require.NoError(t, err)
	_, err = s.backfillTraceSources(ctx, org, "space", 100)
	require.NoError(t, err)
	source, err := s.traceSourcePage(ctx, org, "space", root.traceID, "")
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_trace_payload_limit"), source)
	read := func(space string, from, to int) map[string]any {
		t.Helper()
		w := listMetadataRequest(h, org, fmt.Sprintf("space_id=%s&trace_id=%s&from=%d&to=%d", space, root.traceID, from, to))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Less(t, w.Body.Len(), 2048)
		var body struct{ Data map[string]any }
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		return body.Data
	}
	var generation int64
	require.NoError(t, db.QueryRow("SELECT generation FROM "+s.readModelTable("projection_maintenance")+" WHERE id=1").Scan(&generation))
	full := read("space", 100, 201)
	require.Equal(t, map[string]any{
		"supported": true, "contract": "native-trace-list-metadata-v1", "space_id": "space", "trace_id": root.traceID,
		"source_revision": float64(1), "maintenance_generation": float64(generation), "scope_valid": true,
		"source_user_id": "subject", "source_agent_product": "Codex", "from": float64(100), "to": float64(201),
		"span_count": float64(2), "agent_uuid": "agent", "name": "fixture", "status_code": float64(1),
		"start_time_unix_nano": "100000000", "end_time_unix_nano": "1200000000",
	}, full)
	selected := read("space", 100, 200)
	require.Equal(t, float64(1), selected["span_count"])
	require.Equal(t, "1100000000", selected["end_time_unix_nano"])
	childOnly := read("space", 200, 201)
	require.Equal(t, float64(1), childOnly["span_count"])
	require.NotContains(t, childOnly, "status_code")
	require.NotContains(t, childOnly, "name")
	gap := read("space", 110, 200)
	require.Equal(t, float64(0), gap["span_count"])
	require.NotContains(t, gap, "agent_uuid")
	require.Equal(t, readModelUnsupported("source_not_enrolled"), read("SPACE", 100, 201))

	_, err = db.Exec("UPDATE "+f.table+" SET resource_attributes=JSON_OBJECT('aivision.space.id','space') WHERE span_id=?", root.spanID)
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_scope_unprojectable"), read("space", 100, 201))
	for _, agent := range []any{"Agent", "", "  ", nil, 42} {
		_, err = db.Exec("UPDATE "+f.table+" SET resource_attributes=JSON_OBJECT('aivision.space.id','space','aivision.agent.id',?) WHERE span_id=?", agent, root.spanID)
		require.NoError(t, err)
		require.Equal(t, readModelUnsupported("source_scope_unprojectable"), read("space", 100, 201))
		require.Equal(t, "agent", read("space", 200, 201)["agent_uuid"])
	}
	_, err = db.Exec("UPDATE "+f.table+" SET resource_attributes=JSON_OBJECT('aivision.space.id','Space','aivision.agent.id','agent') WHERE span_id=?", root.spanID)
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_scope_unprojectable"), read("space", 200, 201))
	_, err = db.Exec("UPDATE "+f.table+" SET resource_attributes=JSON_OBJECT('aivision.space.id','space','aivision.agent.id','agent'), user_id='Subject' WHERE span_id=?", root.spanID)
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_scope_unprojectable"), read("space", 200, 201))
	_, err = db.Exec("UPDATE "+f.table+" SET user_id='subject', agent_product='codex' WHERE span_id=?", root.spanID)
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_scope_unprojectable"), read("space", 200, 201))
	_, err = db.Exec("UPDATE "+f.table+" SET agent_product='Codex', parent_span_id='' WHERE trace_id=?", root.traceID)
	require.NoError(t, err)
	multipleRoots := read("space", 100, 201)
	require.Equal(t, float64(2), multipleRoots["span_count"])
	require.NotContains(t, multipleRoots, "status_code")
	require.NotContains(t, multipleRoots, "name")
	_, err = db.Exec("UPDATE " + s.readModelTable("trace_sources") + " SET scope_valid=FALSE")
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_scope_unprojectable"), read("space", 100, 201))
	_, err = db.Exec("UPDATE " + s.readModelTable("projection_maintenance") + " SET enabled=FALSE WHERE id=1")
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("projection_maintenance_unavailable"), read("space", 100, 201))
}
