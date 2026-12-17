package ingest

import (
	"context"
	"database/sql"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func logQueryColumnRows(kind, extra, expression string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"COLUMN_TYPE", "EXTRA", "GENERATION_EXPRESSION"}).AddRow(kind, extra, expression)
}

func TestLogQueryAttributesCapability(t *testing.T) {
	const probe = "SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION"
	for _, tc := range []struct {
		name, kind, extra, expression string
		ready                         bool
	}{
		{"source", "longtext", "STORED GENERATED", LogQueryAttributesExpression, true},
		{"engine", "longtext", "STORED GENERATED", logQueryAttributesStoredExpression, true},
		{"ordinary", "longtext", "", LogQueryAttributesExpression, false},
		{"wrong", "longtext", "STORED GENERATED", `JSON_REMOVE(attributes,'$."other"')`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectQuery(probe).WithArgs("test_logs", LogQueryAttributesColumn).WillReturnRows(logQueryColumnRows(tc.kind, tc.extra, tc.expression))
			ready, _, err := logQueryAttributesDefinition(context.Background(), db, "test")
			require.NoError(t, err)
			require.Equal(t, tc.ready, ready)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestInitializeLogQueryAttributesAddsStoredColumn(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	const probe = "SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION"
	mock.ExpectQuery(probe).WithArgs("test_logs", LogQueryAttributesColumn).WillReturnError(sql.ErrNoRows)
	mock.ExpectQuery("SELECT @@session.ob_query_timeout").WillReturnRows(sqlmock.NewRows([]string{"timeout"}).AddRow(10_000_000))
	mock.ExpectExec("SET SESSION ob_query_timeout=600000000").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(probe).WithArgs("test_logs", LogQueryAttributesColumn).WillReturnError(sql.ErrNoRows)
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE `test_logs` ADD COLUMN " + LogQueryAttributesColumn + " LONGTEXT GENERATED ALWAYS AS (" + LogQueryAttributesExpression + ") STORED")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(probe).WithArgs("test_logs", LogQueryAttributesColumn).WillReturnRows(logQueryColumnRows("longtext", "STORED GENERATED", logQueryAttributesStoredExpression))
	mock.ExpectExec("SET SESSION ob_query_timeout=10000000").WillReturnResult(sqlmock.NewResult(0, 0))
	require.NoError(t, InitializeLogQueryAttributes(context.Background(), db, "test"))
	require.NoError(t, mock.ExpectationsWereMet())
}
