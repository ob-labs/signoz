package aivision

import (
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestIsolatedSQLDirtyPrefix(t *testing.T) {
	for _, scenario := range []string{"backlog", "clean first", "clean lookahead", "empty", "scan failure", "prior mode"} {
		t.Run(scenario, func(t *testing.T) {
			db, m, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}, scheduledSQL: true, isolatedSQL: scenario != "prior mode"}
			m.ExpectBegin()
			expectProjectionMaintenance(m, true, false)
			expectProjectorStatisticsReady(m)
			m.ExpectQuery("SELECT COLUMN_TYPE,IS_NULLABLE,COLUMN_DEFAULT,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_sources", "summary_limit_v1").WillReturnRows(sqlmock.NewRows([]string{"type", "nullable", "default", "extra", "expression"}).AddRow("varchar(96)", "YES", nil, "", nil))
			suffix := " AND NOT (" + summaryLimitSQL + ") AND s.trace_id>? ORDER BY BINARY s.trace_id LIMIT ?"
			interrupted := errors.New("read interrupted")
			if store.isolatedSQL {
				// The LIMIT must see the unfiltered prefix, including clean
				// sources that may have stale or absent statistics receipts.
				q := "SELECT s.trace_id,s.source_revision,(s.scope_valid=FALSE OR s.dirty=TRUE) AS source_pending FROM " + store.readModelTable("trace_sources") + " s WHERE s.org_id=? AND s.space_id=?" + suffix
				probe := m.ExpectQuery("^"+regexp.QuoteMeta(q)+"$").WithArgs("org", "space", 1, "a", 2)
				rows := sqlmock.NewRows([]string{"trace_id", "source_revision", "source_pending"})
				switch scenario {
				case "clean first":
					rows.AddRow("b", 2, 0).AddRow("c", 3, 1)
				case "clean lookahead":
					rows.AddRow("b", 2, 1).AddRow("c", 3, 0)
				case "scan failure":
					rows.AddRow("b", 2, 1).AddRow("c", 3, 1).RowError(1, interrupted)
				case "backlog":
					rows.AddRow("b", 2, []byte("1")).AddRow("c", 3, 1)
				}
				probe.WillReturnRows(rows).RowsWillBeClosed()
			}
			wantCursor := "b"
			wantMore := true
			switch scenario {
			case "empty":
				wantCursor, wantMore = "", false
			case "clean first", "clean lookahead", "prior mode":
				// Always reconcile from the original cursor in the same
				// transaction, including the original summary exclusion.
				rows := sqlmock.NewRows([]string{"trace_id", "source_revision"})
				if scenario == "clean first" {
					rows.AddRow("c", 3).AddRow("d", 4)
					wantCursor = "c"
				} else {
					rows.AddRow("b", 2)
					wantMore = false
				}
				m.ExpectQuery("SELECT s.trace_id,s.source_revision FROM .* LEFT JOIN .*trace_projections.* LEFT JOIN .*trace_statistics.*statistics_receipt_v1.*"+regexp.QuoteMeta(suffix)+"$").WithArgs("org", "space", "ctx", 1, "a", 2).WillReturnRows(rows).RowsWillBeClosed()
			}
			if scenario == "scan failure" {
				m.ExpectRollback()
			} else {
				m.ExpectCommit()
			}
			result, e := store.dirtyTraceSources(t.Context(), "org", "space", "ctx", "a", 1, traceMetricsSupplementVersion, traceStatisticsVersion, false, dirtySourceOptions{scheduled: true, summaryLimits: true})
			if scenario == "scan failure" {
				require.ErrorIs(t, e, interrupted)
				require.Nil(t, result)
			} else {
				require.NoError(t, e)
				want := []map[string]any{}
				if wantCursor != "" {
					want = append(want, map[string]any{"trace_id": wantCursor, "source_revision": map[string]int64{"b": 2, "c": 3}[wantCursor]})
				}
				require.Equal(t, map[string]any{"supported": true, "data": want, "next_cursor": wantCursor, "has_more": wantMore, "required_statistics": traceStatisticsVersion, "required_supplement": traceMetricsSupplementVersion, "summary_limit_version": "v1"}, result)
			}
			require.NoError(t, m.ExpectationsWereMet())
		})
	}
}
