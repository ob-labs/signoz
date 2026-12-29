package ingest

import (
	"database/sql"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestTraceFenceUsesCanonicalCommand(t *testing.T) {
	a := strings.Repeat("a", 32)
	b := strings.Repeat("b", 32)
	c := strings.Repeat("c", 32)
	encoded, _ := json.Marshal([]string{a, c})
	for _, tt := range []struct {
		phase, raw string
		valid      bool
	}{
		{"prepared", string(encoded), true}, {"committed", string(encoded), true},
		{"prepared", "[]", false}, {"prepared", "null", false}, {"prepared", "not-json", false},
		{"prepared", strings.Repeat(" ", 35002) + string(encoded), false},
		{"prepared", `["` + c + `","` + a + `"]`, false}, {"canceled", string(encoded), false},
		{"missing", "", false},
	} {
		t.Run(tt.phase, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			q := mock.ExpectQuery("SELECT phase,LEFT.*FOR UPDATE").WithArgs("org", "space", "agent", "request")
			if tt.phase == "missing" {
				q.WillReturnError(sql.ErrNoRows)
			} else {
				q.WillReturnRows(sqlmock.NewRows([]string{"phase", "trace_ids"}).AddRow(tt.phase, tt.raw))
			}
			mock.ExpectRollback()
			tx, err := db.Begin()
			require.NoError(t, err)
			fence, err := (traceDeletionStore{prefix: "lab"}).fenceForCommand(t.Context(), tx, deletionAgent{"org", "space", "agent"}, "request", true)
			require.NoError(t, err)
			require.True(t, fence.blocks(a))
			require.True(t, fence.blocks(c))
			require.True(t, fence.blocks(""))
			require.Equal(t, !tt.valid, fence.blocks(b))
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOceanBaseScopedDeletionEnvelope(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		dsn = os.Getenv("SIGNOZ_TEST_SEEKDB_DSN")
	}
	if dsn == "" {
		t.Skip("set dedicated engine test DSN")
	}
	f := newDeletionFixture(t, dsn, false)
	a := deletionAgent{"ORG", "SPACE", "agent-a"}
	target, other, missing := w1TestTraceID('A'), w1TestTraceID('B'), w1TestTraceID('X')
	request := traceDeletionInput{deletionAgent: a, RequestID: "scoped", TraceIDs: []string{target, missing}}
	require.Equal(t, 200, f.sendTraces(a, target, 1, nil).Code)
	require.Len(t, f.command(t, "begin", request, 200).Sources, 1)
	probe := func(want int, ids ...string) {
		t.Helper()
		res := f.post("/v1/trace-deletions/gate", "fixture-ingest", traceDeletionInput{deletionAgent: a, TraceIDs: ids})
		require.Equal(t, want, res.Code)
	}
	probe(409)
	probe(409, target, missing)
	probe(409, missing)
	probe(400, "invalid")
	probe(200, other)
	probe(200, target, other)
	require.Equal(t, 503, f.sendTraces(a, missing, 2, nil).Code)
	require.Equal(t, 200, f.sendLog(a, other, "sibling").Code)
	require.Equal(t, 503, f.sendLog(a, target, "target").Code)
	envelope := w1Fixture("AB")
	rs := envelope.ResourceSpans().At(0)
	rs.Resource().Attributes().PutStr(trustedOrgIDKey, a.Org)
	rs.Resource().Attributes().PutStr(trustedSpaceIDKey, a.Space)
	retry := f.postOTLP("/v1/traces", envelope)
	require.Equal(t, 503, retry.Code)
	require.Equal(t, "1", retry.Header().Get("Retry-After"))
	require.Equal(t, 1, f.count(t, "traces", target))
	require.Equal(t, 1, f.count(t, "traces", other))
	require.Equal(t, 0, f.count(t, "traces", missing))
	t.Log("prepared: collector probe 409 target / 200 sibling / 200 mixed; sibling log and span persisted, target unchanged, unknown command scope closed")
	f.command(t, "cancel", request, 200)
	require.Equal(t, 200, f.postOTLP("/v1/traces", envelope).Code)
	require.Equal(t, 2, f.count(t, "traces", target))
	require.Equal(t, 1, f.count(t, "traces", other))
	t.Log("cancel: envelope replay accepted, no duplicate sibling")
}
