package ingest

import (
	"context"
	"database/sql/driver"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

// Restart the write path against the fixture's existing database pool. The
// offline migration must not reuse a fresh provider's pre-migration probe.
func (f *deletionFixture) restartAfterMigration(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	storage := splitStorage(f.prefix)
	require.NoError(t, storage.initialize(ctx, f.db))
	store := newTraceDeletionStore(f.db, f.prefix, "ORG")
	require.NoError(t, store.probeMigrationHistory(ctx))
	ep := endpoint{
		cfg:              Config{TablePrefix: f.prefix, OrgID: "ORG", InternalKey: "fixture-ingest", MaxBodyBytes: defaultMaxBodyBytes},
		db:               f.db,
		storage:          storage,
		traceDeletion:    &store,
		traceDeletionKey: "fixture-control",
		tracesTable:      spansTable(f.prefix),
		logger:           slog.New(slog.DiscardHandler),
	}
	f.router = mux.NewRouter()
	f.router.HandleFunc("/v1/traces", ep.handleTraces).Methods(http.MethodPost)
	for _, action := range []string{"resolve", "begin", "commit", "finish"} {
		f.router.HandleFunc("/v1/trace-deletions/"+action, ep.handleTraceDeletion(action)).Methods(http.MethodPost)
	}
}

func TestMigrationHistoryGuards(t *testing.T) {
	ctx := context.Background()
	key := traceSourceKey{"ORG", "SPACE", "a"}
	write := traceDeletionWrite{trace: key, span: "one"}
	for _, tc := range []struct {
		name                      string
		present, retired, failure bool
	}{
		{name: "fresh"},
		{name: "mixed only", present: true},
		{name: "retired", present: true, retired: true},
		{name: "unknown", failure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := newTraceDeletionStore(db, "test", "ORG")
			probe := mock.ExpectQuery("SELECT EXISTS.*test_diagnosis_mixed.*span_id=''")
			if tc.failure {
				probe.WillReturnError(context.DeadlineExceeded)
				require.Error(t, store.probeMigrationHistory(ctx))
			} else {
				probe.WillReturnRows(sqlmock.NewRows([]string{"present", "retired"}).AddRow(tc.present, tc.retired))
				require.NoError(t, store.probeMigrationHistory(ctx))
			}
			mock.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			defer tx.Rollback()
			if tc.present || tc.failure {
				span := "one"
				if tc.retired {
					span = ""
				}
				mock.ExpectQuery("SELECT .* FROM .*test_diagnosis_mixed").WithArgs("ORG", "SPACE", "a").
					WillReturnRows(sqlmock.NewRows([]string{"org_id", "space_id", "trace_id", "span_id"}).
						AddRow("ORG", "SPACE", "a", span))
				require.ErrorIs(t, store.guardMigratedKeys(ctx, tx, []traceSourceKey{key}, []traceDeletionWrite{write}), errDiagnosisConflict)
			} else {
				require.NoError(t, store.guardMigratedKeys(ctx, tx, []traceSourceKey{key}, []traceDeletionWrite{write}))
			}
			if tc.retired || tc.failure {
				mock.ExpectQuery("SELECT .* FROM .*test_diagnosis_mixed.*span_id='' .*FOR UPDATE").
					WillReturnRows(sqlmock.NewRows([]string{"org_id", "space_id", "trace_id", "span_id"}).
						AddRow("ORG", "SPACE", "a", ""))
			} else {
				mock.ExpectQuery("SELECT provenance FROM .*test_trace_delete_ownership").WithArgs("ORG", "SPACE", "a").
					WillReturnRows(sqlmock.NewRows([]string{"provenance"}))
			}
			_, err = store.resolve(ctx, tx, traceDeletionInput{deletionAgent: deletionAgent{"ORG", "SPACE", "agent"}, TraceIDs: []string{"a"}})
			require.NoError(t, err)
			mock.ExpectRollback()
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestResolveRetiredTraceBatches(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	store := newTraceDeletionStore(db, "test", "ORG")
	mock.ExpectBegin()
	in := traceDeletionInput{deletionAgent: deletionAgent{"ORG", "SPACE", "agent"}}
	for start := 0; start <= traceCoordinationBatchSize; start += traceCoordinationBatchSize {
		rows := sqlmock.NewRows([]string{"org_id", "space_id", "trace_id", "span_id"})
		var args []driver.Value
		for i := start; i < min(start+traceCoordinationBatchSize, traceCoordinationBatchSize+1); i++ {
			id := fmt.Sprintf("%032x", i+1)
			in.TraceIDs = append(in.TraceIDs, id)
			args = append(args, in.Org, in.Space, id)
			rows.AddRow(in.Org, in.Space, id, "")
		}
		mock.ExpectQuery("SELECT .* FROM .*test_diagnosis_mixed.*BINARY org_id.*span_id='' ORDER BY org_id,space_id,trace_id,span_id FOR UPDATE$").
			WithArgs(append(args, args...)...).WillReturnRows(rows)
	}
	// Deliberately pass unsorted input to exercise lock order across chunks.
	in.TraceIDs[0], in.TraceIDs[traceCoordinationBatchSize] = in.TraceIDs[traceCoordinationBatchSize], in.TraceIDs[0]
	mock.ExpectCommit()
	resolved, err := store.execute(context.Background(), "resolve", in)
	require.NoError(t, err)
	require.Empty(t, resolved.Sources)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestResolveMigrationHistoryDB(t *testing.T) {
	for _, name := range []string{"SIGNOZ_TEST_SEEKDB_DSN", "SIGNOZ_TEST_OCEANBASE_DSN"} {
		t.Run(name, func(t *testing.T) {
			dsn := os.Getenv(name)
			if dsn == "" {
				t.Skip("set disposable test DSN")
			}
			f := newDeletionFixture(t, dsn, false)
			scope := deletionAgent{"ORG", "SPACE", "agent"}
			const retired = "00000000000000000000000000000001"
			const mixed = "00000000000000000000000000000002"
			const live = "00000000000000000000000000000003"
			for _, id := range []string{retired, mixed, live} {
				require.Equal(t, 200, f.sendTraces(scope, id, 1, nil).Code)
			}
			// Simulate migrated ownership: a retired trace keeps its provenance,
			// a mixed trace reserves one span, and a different tenant owns a
			// retired trace with the same ID as a local business execution.
			_, err := f.db.Exec("DELETE FROM "+spansTable(f.prefix)+" WHERE trace_id=?", retired)
			require.NoError(t, err)
			_, err = f.db.Exec("INSERT INTO "+tableName(f.prefix, "diagnosis_mixed")+
				" VALUES ('ORG','SPACE',?,''),('ORG','SPACE',?,'0100000000000000'),('org','SPACE',?,''),('ORG','space',?,'')", retired, mixed, live, live)
			require.NoError(t, err)
			f.restartAfterMigration(t)
			resolved := f.command(t, "resolve", traceDeletionInput{deletionAgent: scope, TraceIDs: []string{live, mixed, retired}}, 200)
			require.Len(t, resolved.Sources, 2)
			require.Equal(t, mixed, resolved.Sources[0].Trace)
			require.Equal(t, live, resolved.Sources[1].Trace)
			require.Equal(t, 409, f.sendTraces(scope, retired, 2, nil).Code)
			require.Equal(t, 409, f.sendTraces(scope, mixed, 1, nil).Code)
			require.Equal(t, 200, f.sendTraces(scope, mixed, 2, nil).Code)
			require.Equal(t, 200, f.sendTraces(scope, live, 1, nil).Code)
		})
	}
}
