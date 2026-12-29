package aivision

import (
	"context"
	"database/sql/driver"
	"strconv"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

const foreignStamp = `{"aivision.space.id":"space","aivision.agent.id":"foreign"}`

func ownerProbeRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"trace_id", "span_count", "span_id", "start_time_unix_nano", "resource_attributes", "projected_owner"})
}

func TestStatisticsForeignTraceProof(t *testing.T) {
	cases := []struct {
		name             string
		second, previous driver.Value
		ok               bool
	}{
		{"matching", foreignStamp, "foreign", true},
		{"missing_projection", foreignStamp, nil, true},
		{"conflicting_projection", foreignStamp, "agent", false},
		{"target", strings.Replace(foreignStamp, "foreign", "agent", 1), nil, false},
		{"mixed", strings.Replace(foreignStamp, "foreign", "another", 1), nil, false},
		{"missing_span", nil, nil, false},
		{"wrong_space", strings.Replace(foreignStamp, `:"space"`, `:"wrong"`, 1), nil, false},
		{"duplicate_stamp", `{"aivision.space.id":"space","aivision.agent.id":"agent","aivision.agent.id":"foreign"}`, nil, false},
		{"nested_owner", `{"aivision.space.id":"space","aivision.agent.id":"foreign","attributes":{"aivision.agent.id":"agent"}}`, nil, false},
		{"non_string", `{"aivision.space.id":"space","aivision.agent.id":1}`, nil, false},
		{"invalid", foreignStamp + "x", nil, false},
		{"over_limit", "", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			expectOperationReadGate(mock, 1, 0)
			rows := ownerProbeRows().AddRow("abc", 2, "s1", 100000000, foreignStamp, tc.previous)
			if tc.second != nil {
				rows.AddRow("abc", 2, "s2", 199999999, tc.second, tc.previous)
			}
			mock.ExpectQuery("SELECT i.trace_id,i.span_count.*resource_attributes.*t.trace_id IS NULL.*LIMIT").WillReturnRows(rows)
			if tc.ok {
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			value, err := store.traceOperationPage(context.Background(), "org", windowTestParams(), 10)
			require.NoError(t, err)
			require.Equal(t, tc.ok, value.(map[string]any)["supported"])
			if !tc.ok {
				require.Equal(t, readModelUnsupported("statistics_window_incomplete"), value)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestMetricsRecoveryExcludesOnlyProvenLargeForeignBodies(t *testing.T) {
	for _, owner := range []string{"foreign", "agent", "unknown"} {
		t.Run(owner, func(t *testing.T) {
			db, mock, e := sqlmock.New()
			require.NoError(t, e)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			mock.ExpectBegin()
			sizeCols := []string{"traces", "spans", "bytes", "max_bytes"}
			mock.ExpectQuery("SELECT COUNT.*DISTINCT BINARY trace_id").WillReturnRows(sqlmock.NewRows(sizeCols).AddRow(2, 2, 150<<20, 149<<20))
			stamp := strings.Replace(foreignStamp, "foreign", owner, 1)
			if owner == "unknown" {
				stamp = "{}"
			}
			mock.ExpectQuery("SELECT i.trace_id,i.span_count.*HAVING.*LIMIT").WillReturnRows(ownerProbeRows().AddRow("huge", 1, "s1", 100000000, stamp, nil))
			if owner == "foreign" {
				mock.ExpectQuery("SELECT COUNT.*DISTINCT BINARY trace_id.*BINARY trace_id NOT IN").WillReturnRows(sqlmock.NewRows(sizeCols).AddRow(1, 1, 1024, 1024))
				rows := windowSpanRows()
				addWindowSpan(rows, "abc")
				mock.ExpectQuery("SELECT trace_id,.*BINARY r.trace_id NOT IN").WillReturnRows(rows)
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			v, err := store.traceMetricsWindow(context.Background(), "org", windowTestParams(), true)
			if owner == "foreign" {
				require.NoError(t, err)
				require.NotNil(t, v)
			} else {
				require.ErrorIs(t, err, errTraceWindowResourceBudget)
				require.Nil(t, v)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestAgentProofBudgetAndBoundaries(t *testing.T) {
	for _, name := range []string{"trace_ceiling", "span_ceiling", "duplicate", "start_before", "start_at_end", "two_missing_one_proven", "no_agent", "unknown_stamp", "query_failure"} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			p := windowTestParams()
			unresolved := 1
			switch name {
			case "no_agent":
				p.AgentUUID = ""
			case "trace_ceiling":
				unresolved = ownerProbeTraces + 1
			case "two_missing_one_proven":
				unresolved = 2
			}
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, false)
			mock.ExpectQuery("SELECT VERSION").WillReturnRows(sqlmock.NewRows([]string{"version"}).AddRow("5.7.25-OceanSeek-v4.6.3.1"))
			expectStatisticsReady(mock)
			mock.ExpectQuery("SELECT COUNT.*candidateTraceCount").WillReturnRows(statisticsGateRows(int64(unresolved), ownerProbeSpans+1, int64(unresolved), 0, 0, 0, 0, 0, 0, nil))
			if p.AgentUUID != "" && unresolved <= ownerProbeTraces {
				q := mock.ExpectQuery("SELECT i.trace_id,i.span_count")
				if name == "query_failure" {
					q.WillReturnError(context.DeadlineExceeded)
				} else {
					rows := ownerProbeRows().AddRow("abc", 1, "s", 100000000, foreignStamp, nil)
					switch name {
					case "duplicate":
						rows.AddRow("abc", 1, "s", 100000000, foreignStamp, nil)
					case "start_before":
						rows = ownerProbeRows().AddRow("abc", 1, "s", 99999999, foreignStamp, nil)
					case "start_at_end":
						rows = ownerProbeRows().AddRow("abc", 1, "s", 200000000, foreignStamp, nil)
					case "unknown_stamp":
						rows = ownerProbeRows().AddRow("abc", 1, "s", 100000000, `{"aivision.agent.id":"other","aivision.space.id":"space","aivision.user.id":"wrong"}`, nil)
					case "span_ceiling":
						for i := 0; i < ownerProbeSpans; i++ {
							rows.AddRow("second", ownerProbeSpans, strconv.Itoa(i), 100000000, foreignStamp, nil)
						}
					}
					q.WillReturnRows(rows)
				}
			}
			mock.ExpectRollback()
			v, err := store.traceMetricsAggregate(context.Background(), "org", p, "day", "model")
			if name == "query_failure" {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Nil(t, v)
			} else {
				require.NoError(t, err)
				require.Equal(t, readModelUnsupported("statistics_window_incomplete"), v)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPendingHintNeedsEveryGapProvenForeign(t *testing.T) {
	for _, tt := range []struct {
		name     string
		secondID string
		ok       bool
	}{
		{"all_foreign", "b", true}, {"wrong_ids", "c", false}, {"missing", "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			mock.ExpectBegin()
			rows := ownerProbeRows().AddRow("a", 1, "1", 100000000, foreignStamp, "foreign")
			if tt.secondID != "" {
				rows.AddRow(tt.secondID, 1, "2", 100000001, foreignStamp, nil)
			}
			mock.ExpectQuery("SELECT i.trace_id,i.span_count.*trace_id IN.*GROUP BY BINARY trace_id").WillReturnRows(rows)
			mock.ExpectRollback()
			tx, err := db.Begin()
			require.NoError(t, err)
			got, err := store.scopedSummaryHints(context.Background(), tx, "org", windowTestParams(), summaryGaps{ids: []string{"a", "b"}, pending: true, limited: true, limitedIDs: map[string]bool{"a": true}})
			require.NoError(t, err)
			require.Equal(t, !tt.ok, got.pending)
			require.False(t, got.limited, "foreign limit must not hide a pending local refresh")
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
