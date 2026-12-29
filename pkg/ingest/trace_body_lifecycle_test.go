package ingest

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestBodyCleanupRequiresPairedLayouts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tables []string
		denied bool
	}{
		{"disabled", nil, false},
		{"normalized prefix", []string{"lab_trace_body_views", "lab_trace_body_blocks"}, false},
		{"missing views", []string{"lab_trace_body_blocks_day"}, true},
		{"ambiguous", []string{"lab_trace_body_views", "Lab_trace_body_views", "lab_trace_body_blocks"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, m, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			m.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			rows := sqlmock.NewRows([]string{"TABLE_NAME"})
			for _, v := range tc.tables {
				rows.AddRow(v)
			}
			m.ExpectQuery("SELECT TABLE_NAME FROM information_schema.TABLES").WillReturnRows(rows)
			tables, err := (traceDeletionStore{prefix: "Lab"}).optionalPurgeTables(t.Context(), tx)
			if tc.denied {
				require.ErrorIs(t, err, errTraceDeletionUnavailable)
			} else {
				require.NoError(t, err)
				require.Equal(t, len(tc.tables) > 0, tables[bodyViews] && tables[bodyBlocks])
			}
			m.ExpectRollback()
			require.NoError(t, tx.Rollback())
			require.NoError(t, m.ExpectationsWereMet())
		})
	}
}

func TestBodyFallbackRequiresAbsentPair(t *testing.T) {
	missing := &mysql.MySQLError{Number: 1146}
	for _, tc := range []struct {
		name        string
		viewsAbsent bool
		err, want   error
	}{
		{"no tables", true, missing, ErrBodyNotPrepared},
		{"empty pair", false, sql.ErrNoRows, ErrBodyNotPrepared},
		{"only view table", false, missing, ErrBodyUnavailable},
		{"only block table", true, sql.ErrNoRows, ErrBodyUnavailable},
		{"orphan blocks", false, nil, ErrBodyUnavailable},
		{"storage timeout", false, context.DeadlineExceeded, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, m, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			m.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			q := m.ExpectQuery("SELECT 1 FROM .*trace_body_blocks_day")
			if tc.err != nil {
				q.WillReturnError(tc.err)
			} else {
				q.WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))
			}
			e := (bodyLayout{dated: true}).checkMiss(t.Context(), tx, "test", [32]byte{1}, [32]byte{2}, tc.viewsAbsent)
			require.ErrorIs(t, e, tc.want)
			require.Equal(t, tc.want == ErrBodyNotPrepared, errors.Is(e, ErrBodyNotPrepared))
			m.ExpectRollback()
			require.NoError(t, tx.Rollback())
			require.NoError(t, m.ExpectationsWereMet())
		})
	}
}
