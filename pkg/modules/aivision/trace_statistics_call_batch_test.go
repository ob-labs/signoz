package aivision

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func callStatisticsRow(observation string) []any {
	row := make([]any, 0, 19)
	for _, value := range []any{"org", "space", "trace", observation, "GENERATION", int64(1), "m", "p", false} {
		row = append(row, value)
	}
	for i := 0; i < 6; i++ {
		row = append(row, int64(1))
	}
	for i := 0; i < 3; i++ {
		row = append(row, "0.1")
	}
	return append(row, "USD")
}

func anyArgs(count int) []driver.Value {
	args := make([]driver.Value, count)
	for i := range args {
		args[i] = sqlmock.AnyArg()
	}
	return args
}

func TestCallStatisticsRowsKeepOrderInOneStatement(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)

	rows := [][]any{callStatisticsRow("first"), callStatisticsRow("second")}
	args := make([]driver.Value, 0, 38)
	for _, row := range rows {
		for _, value := range row {
			args = append(args, value)
		}
	}
	mock.ExpectExec("INSERT INTO test_call_statistics").WithArgs(args...).WillReturnResult(sqlmock.NewResult(0, 2))

	require.NoError(t, insertCallStatisticsRows(context.Background(), &projectionWriter{tx: tx}, "test_call_statistics", rows))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCallStatisticsRowsStayBoundedPerStatement(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)

	rows := make([][]any, 0, 600)
	for i := 0; i < 600; i++ {
		rows = append(rows, callStatisticsRow("observation"))
	}
	// 19 columns per row: 256 + 256 + 88 rows, each in its own statement.
	mock.ExpectExec("INSERT INTO test_call_statistics").WithArgs(anyArgs(19 * 256)...).WillReturnResult(sqlmock.NewResult(0, 256))
	mock.ExpectExec("INSERT INTO test_call_statistics").WithArgs(anyArgs(19 * 256)...).WillReturnResult(sqlmock.NewResult(0, 256))
	mock.ExpectExec("INSERT INTO test_call_statistics").WithArgs(anyArgs(19 * 88)...).WillReturnResult(sqlmock.NewResult(0, 88))

	require.NoError(t, insertCallStatisticsRows(context.Background(), &projectionWriter{tx: tx}, "test_call_statistics", rows))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCallStatisticsRowsSplitOversizedRowIntoItsOwnStatement(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)

	large := callStatisticsRow("large")
	large[6] = string(make([]byte, 1<<20))
	rows := [][]any{callStatisticsRow("small"), large, callStatisticsRow("after")}
	mock.ExpectExec("INSERT INTO test_call_statistics").WithArgs(anyArgs(19)...).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO test_call_statistics").WithArgs(anyArgs(19)...).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO test_call_statistics").WithArgs(anyArgs(19)...).WillReturnResult(sqlmock.NewResult(0, 1))

	require.NoError(t, insertCallStatisticsRows(context.Background(), &projectionWriter{tx: tx}, "test_call_statistics", rows))
	require.NoError(t, mock.ExpectationsWereMet())
}
