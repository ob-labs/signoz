package ingest

import (
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestTraceDeletionWriterScope(t *testing.T) {
	a, b := strings.Repeat("a", 32), strings.Repeat("b", 32)
	in := traceDeletionInput{deletionAgent: deletionAgent{"org", "space", "agent"}, WriterID: "w"}
	for _, tc := range []struct {
		ids  []string
		busy bool
	}{
		{nil, true}, {[]string{}, true}, {[]string{b}, false},
		{[]string{b, a}, true}, {[]string{strings.ToUpper(b), b}, false},
	} {
		in.TraceIDs = tc.ids
		require.NoError(t, validateTraceDeletionInput("admit", &in))
		require.Equal(t, tc.busy, (traceFence{ids: []string{a}}).conflicts(in.TraceIDs))
	}
	require.Equal(t, []string{b}, in.TraceIDs)
	for _, ids := range [][]string{{b, "invalid"}, {strings.Repeat("0", 32)}, make([]string, 1001)} {
		in.TraceIDs = ids
		require.ErrorIs(t, validateTraceDeletionInput("admit", &in), errTraceDeletionInvalid)
	}
}

func TestTraceDeletionWriterRequiresCompleteOwnership(t *testing.T) {
	const valid = `{"owners":["agent"],"epoch":"current","source_id":"src","native":true}`
	a, b := strings.Repeat("a", 32), strings.Repeat("b", 32)
	for name, proof := range map[string]string{
		"both":         valid,
		"missing":      "",
		"broken":       "not-json",
		"old":          strings.Replace(valid, "current", "old", 1),
		"unidentified": strings.Replace(valid, "src", "", 1),
		"non-native":   strings.Replace(valid, "true", "false", 1),
		"foreign":      strings.Replace(valid, "agent", "other", 1),
		"shared":       strings.Replace(valid, `"agent"`, `"agent","other"`, 1),
		"incomplete":   strings.Replace(valid, `"native":true`, `"native":true,"incomplete":true`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			rows := sqlmock.NewRows([]string{"provenance"}).AddRow(valid)
			if proof != "" {
				rows.AddRow(proof)
			}
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT provenance FROM .*trace_delete_ownership").WithArgs("org", "space", a, b).WillReturnRows(rows)
			mock.ExpectRollback()
			tx, err := db.Begin()
			require.NoError(t, err)
			s := traceDeletionStore{prefix: "lab", epoch: "current"}
			ok, err := s.verifiedWriterScope(t.Context(), tx, traceDeletionInput{deletionAgent: deletionAgent{"org", "space", "agent"}, TraceIDs: []string{a, b}})
			require.NoError(t, err)
			require.Equal(t, name == "both", ok)
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestTraceDeletionWriterConflictChecksAllRows(t *testing.T) {
	a, b := strings.Repeat("a", 32), strings.Repeat("b", 32)
	for _, tc := range []struct {
		raw  any
		busy bool
	}{
		{nil, true}, {"null", true}, {"[]", true}, {"not-json", true},
		{strings.Repeat(" ", maxTraceScopeBytes) + `["` + b + `"]`, true},
		{`["` + b + `","` + b + `"]`, true}, {`["` + a + `"]`, true}, {`["` + b + `"]`, false},
	} {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT LEFT.*trace_delete_writers.*released=FALSE").WithArgs("org", "space", "agent").
			WillReturnRows(sqlmock.NewRows([]string{"trace_ids"}).AddRow(`["` + b + `"]`).AddRow(tc.raw))
		mock.ExpectRollback()
		tx, err := db.Begin()
		require.NoError(t, err)
		busy, err := (traceDeletionStore{prefix: "lab"}).writerConflict(t.Context(), tx, traceDeletionInput{deletionAgent: deletionAgent{"org", "space", "agent"}, TraceIDs: []string{a}})
		require.NoError(t, err)
		require.Equal(t, tc.busy, busy)
		require.NoError(t, tx.Rollback())
		require.NoError(t, mock.ExpectationsWereMet())
		_ = db.Close()
	}
}

func TestOceanBaseTraceDeletionWriterIsolation(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		dsn = os.Getenv("SIGNOZ_TEST_SEEKDB_DSN")
	}
	if dsn == "" {
		t.Skip("set dedicated engine test DSN")
	}
	f := newDeletionFixture(t, dsn, false)
	agent := deletionAgent{"ORG", "SPACE", "agent-a"}
	target, other, missing := w1TestTraceID('A'), w1TestTraceID('B'), w1TestTraceID('X')
	require.Equal(t, 200, f.sendTraces(agent, target, 1, nil).Code)
	require.Equal(t, 200, f.sendTraces(agent, other, 1, nil).Code)
	cmd := func(id string, ids ...string) traceDeletionInput {
		return traceDeletionInput{deletionAgent: agent, RequestID: id, TraceIDs: ids}
	}
	writer := func(id string, ids ...string) traceDeletionInput {
		return traceDeletionInput{deletionAgent: agent, WriterID: id, TraceIDs: ids}
	}

	// Simulate an upgrade on the fixture's own randomly prefixed table.
	table := tableName(f.prefix, writerDeletionTable)
	_, err := f.db.Exec("ALTER TABLE " + table + " DROP COLUMN trace_ids")
	require.NoError(t, err)
	_, err = f.db.Exec("INSERT INTO "+table+" (org_id,space_id,agent_id,writer_id) VALUES (?,?,?,'legacy')", agent.args()...)
	require.NoError(t, err)
	require.NoError(t, ensureTraceDeletionSchema(t.Context(), f.db, f.prefix))
	require.NoError(t, ensureTraceDeletionSchema(t.Context(), f.db, f.prefix))
	f.command(t, "admit", writer("legacy", other), 409)
	f.command(t, "begin", cmd("blocked-legacy", target), 409)
	f.command(t, "release", writer("legacy"), 200)
	f.command(t, "admit", writer("legacy"), 409)
	f.command(t, "admit", writer("old-client"), 200)
	f.command(t, "begin", cmd("blocked-client", target), 409)
	f.command(t, "release", writer("old-client"), 200)
	f.command(t, "admit", writer("partial", other, missing), 200)
	f.command(t, "begin", cmd("blocked-partial", target), 409)
	f.command(t, "release", writer("partial"), 200)
	t.Log("upgrade: legacy row / unscoped client each prevented begin (409); released writer replay refused (409)")

	b := writer("b", other)
	f.command(t, "admit", b, 200)
	f.command(t, "admit", b, 200)
	f.command(t, "admit", writer("b", target), 409)
	f.command(t, "admit", writer("b"), 409)
	f.command(t, "admit", writer("mixed", other, target), 200)
	f.command(t, "begin", cmd("blocked-mixed", target), 409)
	f.command(t, "release", writer("mixed"), 200)
	f.command(t, "begin", cmd("blocked-mixed", target), 409)
	f.command(t, "begin", cmd("blocked-b", other), 409)
	prepared := cmd("active", target, missing)
	require.Len(t, f.command(t, "begin", prepared, 200).Sources, 1)
	t.Log("writer first: writer B active, begin B 409 / A+missing 200; mixed writer blocked begin A (409)")
	check := func(phase string) {
		t.Helper()
		state := f.command(t, "state", cmd(""), 200)
		require.Equal(t, phase, state.Phase)
		require.Equal(t, prepared.RequestID, state.RequestID)
		require.ElementsMatch(t, prepared.TraceIDs, state.TraceIDs)
		require.Empty(t, f.command(t, "state", cmd("blocked-b"), 200).TraceIDs)
		f.command(t, "admit", writer(phase, other), 200)
		f.command(t, "admit", writer("target", target), 409)
		f.command(t, "admit", writer("missing", missing), 409)
		f.command(t, "admit", writer("overlap", target, other), 409)
		f.command(t, "admit", writer("unknown"), 409)
		f.command(t, "admit", writer("unowned", other, w1TestTraceID('Z')), 409)
		f.command(t, "admit", writer("invalid", other, "invalid"), 400)
		f.command(t, "release", writer(phase), 200)
		t.Logf("%s first: state requested=%d sources=%d; admit B 200 / A, missing, mixed, unknown 409 / malformed 400", phase, len(state.TraceIDs), len(state.Sources))
	}
	check("prepared")
	f.command(t, "commit", prepared, 200)
	check("committed")
	f.command(t, "finish", prepared, 200)
	require.Empty(t, f.command(t, "state", prepared, 200).TraceIDs)
	f.command(t, "release", b, 200)
	f.command(t, "admit", b, 409)
	require.Equal(t, 0, f.count(t, "traces", target))
	require.Equal(t, 1, f.count(t, "traces", other))
	var retained int
	require.NoError(t, f.db.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE released=FALSE OR trace_ids IS NOT NULL").Scan(&retained))
	require.Zero(t, retained)

	// Under concurrent attempts the Agent row must linearize the decisions:
	// both disjoint operations succeed, overlapping operations never both win.
	for i, id := range []string{missing, other} {
		key := fmt.Sprintf("race-%d", i)
		request, w := cmd(key, missing), writer(key, id)
		start, status := make(chan struct{}), make(chan int, 1)
		go func() {
			<-start
			status <- f.post("/v1/trace-deletions/admit", "fixture-control", w).Code
		}()
		close(start)
		begin := f.post("/v1/trace-deletions/begin", "fixture-control", request).Code
		admit := <-status
		if id == missing {
			require.ElementsMatch(t, []int{200, 409}, []int{begin, admit})
		} else {
			require.Equal(t, []int{200, 200}, []int{begin, admit})
		}
		t.Logf("concurrent overlap=%v: begin=%d admit=%d", id == missing, begin, admit)
		if begin == http.StatusOK {
			f.command(t, "cancel", request, 200)
		}
		f.command(t, "release", w, 200)
	}
}
