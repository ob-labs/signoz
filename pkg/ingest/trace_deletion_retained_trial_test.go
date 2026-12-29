package ingest

import (
	"database/sql/driver"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestTraceRetainedTrialSingleUnseenKey(t *testing.T) {
	for _, tc := range []struct {
		name    string
		columns int
		hit     int
		failure string
	}{
		{"empty", 5, 0, ""},
		{"projection or alias", 5, 1, ""},
		{"raw only schema", 0, 1, ""},
		{"partial projection schema", 4, 0, ""},
		{"discovery failure", 5, 0, "discovery"},
		{"probe failure", 5, 0, "probe"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SIGNOZ_AIVISION_TRACE_ADMISSION_TRIAL", "3")
			db, mock, e := sqlmock.New()
			require.NoError(t, e)
			defer db.Close()
			mock.ExpectBegin()
			tx, e := db.Begin()
			require.NoError(t, e)
			s := traceDeletionStore{prefix: "test"}
			key := traceSourceKey{"org", "MixedCase", "abc"}
			interrupted := errors.New("inspection interrupted")
			discovery := mock.ExpectQuery("SELECT COUNT.*FROM information_schema.COLUMNS").WithArgs("test_trace_projections")
			if tc.failure == "discovery" {
				discovery.WillReturnError(interrupted)
			} else {
				discovery.WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(tc.columns))
				tables := []string{"traces", "logs", "trace_media", "trace_media_original", "trace_delete_evidence"}
				if tc.columns == 5 {
					tables = append(tables, "trace_projections")
				}
				// No binary equality or join may elide a match under an older collation.
				var probes []string
				var args []driver.Value
				for _, table := range tables {
					probes = append(probes, "EXISTS(SELECT 1 FROM "+s.table(table)+" WHERE org_id=? AND space_id=? AND trace_id=?)")
					args = append(args, key.OrgID, key.SpaceID, key.TraceID)
				}
				q := mock.ExpectQuery("^" + regexp.QuoteMeta("SELECT "+strings.Join(probes, " OR ")) + "$").WithArgs(args...)
				if tc.failure == "probe" {
					q.WillReturnError(interrupted)
				} else {
					q.WillReturnRows(sqlmock.NewRows([]string{"hit"}).AddRow(tc.hit))
				}
			}
			got, err := s.retainedTraceKeys(t.Context(), tx, []traceSourceKey{key}, true)
			if tc.failure != "" {
				require.ErrorIs(t, err, interrupted)
				require.Nil(t, got)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.hit == 1, got[key])
				require.Len(t, got, tc.hit)
			}
			mock.ExpectRollback()
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestTraceRetainedTrialKeepsOtherScans(t *testing.T) {
	one := traceSourceKey{"org", "s", "aa"}
	two := traceSourceKey{"org", "s", "bb"}
	for _, tc := range []struct {
		name, mode string
		keys       []traceSourceKey
		exact, w1  bool
	}{
		{"previous mode", "2", []traceSourceKey{one}, false, true},
		{"ordinary writes", "3", []traceSourceKey{one}, false, false},
		{"multiple keys", "3", []traceSourceKey{one, two}, false, true},
		{"exact evidence", "3", []traceSourceKey{one}, true, false},
		{"empty", "3", nil, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SIGNOZ_AIVISION_TRACE_ADMISSION_TRIAL", tc.mode)
			db, mock, e := sqlmock.New()
			require.NoError(t, e)
			defer db.Close()
			mock.ExpectBegin()
			tx, e := db.Begin()
			require.NoError(t, e)
			s := traceDeletionStore{prefix: "test"}
			if len(tc.keys) != 0 {
				mock.ExpectQuery("SELECT COUNT.*FROM information_schema.COLUMNS").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
				var args []driver.Value
				pattern := "^"
				for i, table := range []string{"traces", "logs", "trace_media", "trace_media_original", "trace_delete_evidence"} {
					if i > 0 {
						pattern += " UNION ALL "
					}
					pattern += "SELECT DISTINCT " + string(rune('0'+i)) + " AS source, BINARY org_id,BINARY space_id,BINARY trace_id FROM " + regexp.QuoteMeta(s.table(table)) + " WHERE "
					pattern += regexp.QuoteMeta("(org_id,space_id,trace_id) IN (" + strings.TrimSuffix(strings.Repeat("(?,?,?),", len(tc.keys)), ",") + ")")
					for _, k := range tc.keys {
						args = append(args, k.OrgID, k.SpaceID, k.TraceID)
					}
					if tc.exact {
						pattern += regexp.QuoteMeta(" AND (BINARY org_id,BINARY space_id,BINARY trace_id) IN ((BINARY ?,BINARY ?,BINARY ?))")
						for _, k := range tc.keys {
							args = append(args, k.OrgID, k.SpaceID, k.TraceID)
						}
					}
				}
				mock.ExpectQuery(pattern + "$").WithArgs(args...).WillReturnRows(sqlmock.NewRows([]string{"source", "org", "space", "trace"}))
			}
			var got map[traceSourceKey]bool
			if tc.exact {
				got, e = s.findRetainedTraceKeys(t.Context(), tx, tc.keys, true)
			} else {
				got, e = s.retainedTraceKeys(t.Context(), tx, tc.keys, tc.w1)
			}
			require.NoError(t, e)
			require.Empty(t, got)
			mock.ExpectRollback()
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
