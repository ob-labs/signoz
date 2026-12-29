package ingest

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func retainedBatchStore(t *testing.T) (traceDeletionStore, sqlmock.Sqlmock, func()) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	store := traceDeletionStore{db: db, prefix: "test"}
	return store, mock, func() { db.Close() }
}

// The compatibility scan must cost one statement, not one per table: the
// maintenance fence is held until the surrounding transaction commits.
func TestRetainedTraceKeysReadEveryTableInOneStatement(t *testing.T) {
	store, mock, closeDB := retainedBatchStore(t)
	defer closeDB()
	mock.ExpectBegin()
	tx, err := store.db.Begin()
	require.NoError(t, err)

	mock.ExpectQuery("information_schema.COLUMNS").WillReturnRows(
		sqlmock.NewRows([]string{"count"}).AddRow(5))
	mock.ExpectQuery("UNION ALL").WillReturnRows(
		sqlmock.NewRows([]string{"source", "org_id", "space_id", "trace_id"}).
			AddRow(0, "org", "space", "abc"))

	key := traceSourceKey{OrgID: "org", SpaceID: "space", TraceID: "abc"}
	result, err := store.findRetainedTraceKeys(context.Background(), tx, []traceSourceKey{key}, false)
	require.NoError(t, err)
	require.True(t, result[key])
	require.NoError(t, mock.ExpectationsWereMet())
}

// Attribution still runs per table and in table order, so a key that a later
// table establishes is still checked against the earlier table's collation.
func TestRetainedTraceKeysKeepPerTableAttributionOrder(t *testing.T) {
	store, mock, closeDB := retainedBatchStore(t)
	defer closeDB()
	mock.ExpectBegin()
	tx, err := store.db.Begin()
	require.NoError(t, err)

	first := traceSourceKey{OrgID: "org", SpaceID: "space", TraceID: "abc"}
	second := traceSourceKey{OrgID: "org", SpaceID: "space", TraceID: "abd"}
	mock.ExpectQuery("information_schema.COLUMNS").WillReturnRows(
		sqlmock.NewRows([]string{"count"}).AddRow(0))
	mock.ExpectQuery("UNION ALL").WillReturnRows(
		sqlmock.NewRows([]string{"source", "org_id", "space_id", "trace_id"}).
			AddRow(1, second.OrgID, second.SpaceID, second.TraceID))
	// Table 1 found a row, so the key that no table matched is attributed
	// against that table's collation.
	mock.ExpectQuery("EXISTS").WillReturnRows(sqlmock.NewRows([]string{"index"}).AddRow(0))

	result, err := store.findRetainedTraceKeys(context.Background(), tx, []traceSourceKey{first, second}, false)
	require.NoError(t, err)
	require.True(t, result[second])
	require.True(t, result[first])
	require.NoError(t, mock.ExpectationsWereMet())
}
