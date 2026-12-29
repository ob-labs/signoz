package ingest

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func expectLockedProjectionAgent(mock sqlmock.Sqlmock, space, agent, gate string) {
	mock.ExpectExec("INSERT INTO .*trace_delete_agents").WithArgs("org", space, agent).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT gate_request FROM .*trace_delete_agents.*FOR UPDATE").WithArgs("org", space, agent).WillReturnRows(sqlmock.NewRows([]string{"gate_request"}).AddRow(gate))
}

func projectedOwnershipRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"org_id", "space_id", "trace_id", "provenance", "revision_floor"})
}

func TestTraceProjectionLocksFiveStatementsForOneAgent(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	expectLockedProjectionAgent(mock, "s", "agent", "")
	var targets []TraceProjectionTarget
	var keys, markerArgs []driver.Value
	rows := projectedOwnershipRows()
	var flags []string
	for i := 1; i <= 25; i++ {
		id := fmt.Sprintf("%032x", i)
		targets = append(targets, TraceProjectionTarget{"s", "agent", id})
		keys = append(keys, "org", "s", id)
		rows.AddRow("org", "s", id, "{}", i)
		flags = append(flags, fmt.Sprint(i))
	}
	// A reverse-order caller must still lock source keys in ingestion order.
	slices.Reverse(targets)
	for _, target := range targets {
		markerArgs = append(markerArgs, "org", "s", target.TraceID, "agent")
	}
	mock.ExpectExec("INSERT INTO .*trace_delete_ownership").WithArgs(keys...).WillReturnResult(sqlmock.NewResult(0, 25))
	mock.ExpectQuery("SELECT org_id,space_id,trace_id,provenance,revision_floor FROM .*trace_delete_ownership.*ORDER BY org_id,space_id,trace_id FOR UPDATE").WithArgs(keys...).WillReturnRows(rows)
	mock.ExpectQuery("SELECT .* FROM .*trace_delete_markers.*FOR UPDATE").WithArgs(append(markerArgs, markerArgs...)...).WillReturnRows(sqlmock.NewRows(flags))
	mock.ExpectRollback()
	locked, err := LockTraceProjectionBatch(t.Context(), tx, "test", "org", targets)
	require.NoError(t, err)
	for i, target := range targets {
		floor := int64(len(targets) - i)
		require.True(t, locked.Allows(tx, "test", "org", target, floor))
		require.False(t, locked.Allows(tx, "test", "org", target, floor-1))
	}
	require.False(t, locked.Allows(nil, "test", "org", targets[0], 100))
	require.False(t, locked.Allows(tx, "other", "org", targets[0], 100))
	require.False(t, locked.Allows(tx, "test", "other", targets[0], 100))
	require.False(t, locked.Allows(tx, "test", "org", TraceProjectionTarget{"s", "other", targets[0].TraceID}, 100))
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
	t.Log("same agent 25 traces: 2 gate + 2 ownership (including floor) + 1 marker; no per-trace coordination queries")
}

func TestTraceProjectionLocksPreparedAndMarkedTargets(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	a, b, c := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	targets := []TraceProjectionTarget{
		{"z", "agent", a}, // equal ID in a different Space
		{"s", "agent", a}, // prepared
		{"s", "agent", b}, // alias and exact marker match the same stored key
		{"s", "Agent", b},
		{"s", "other", b}, // unrelated owner of same Trace
		{"s", "agent", c}, // missing exact ownership row
		{"s", "old", a},   // malformed gate
	}
	expectLockedProjectionAgent(mock, "s", "Agent", "")
	expectLockedProjectionAgent(mock, "s", "agent", "prepared")
	mock.ExpectQuery("SELECT phase,LEFT.*FOR UPDATE").WithArgs("org", "s", "agent", "prepared").WillReturnRows(sqlmock.NewRows([]string{"phase", "ids"}).AddRow("prepared", fmt.Sprintf("[%q]", a)))
	expectLockedProjectionAgent(mock, "s", "old", "orphan")
	mock.ExpectQuery("SELECT phase,LEFT.*FOR UPDATE").WithArgs("org", "s", "old", "orphan").WillReturnRows(sqlmock.NewRows([]string{"phase", "ids"}))
	expectLockedProjectionAgent(mock, "s", "other", "")
	expectLockedProjectionAgent(mock, "z", "agent", "")
	keys := []driver.Value{"org", "s", b, "org", "s", c, "org", "z", a}
	mock.ExpectExec("INSERT INTO .*trace_delete_ownership").WithArgs(keys...).WillReturnResult(sqlmock.NewResult(0, 3))
	mock.ExpectQuery("SELECT .*revision_floor .*FOR UPDATE").WithArgs(keys...).WillReturnRows(projectedOwnershipRows().AddRow("org", "s", b, "{}", 3).AddRow("org", "S", c, "{}", 0).AddRow("org", "z", a, "", 0))
	args := []driver.Value{"org", "z", a, "agent", "org", "s", b, "agent", "org", "s", b, "Agent", "org", "s", b, "other", "org", "s", c, "agent"}
	mock.ExpectQuery("SELECT .*agent_id=.+ FROM .*trace_delete_markers.*FOR UPDATE").WithArgs(append(args, args...)...).WillReturnRows(sqlmock.NewRows([]string{"m0", "m1", "m2", "m3", "m4"}).AddRow(0, 1, 1, 0, 0))
	mock.ExpectRollback()
	locked, err := LockTraceProjectionBatch(t.Context(), tx, "test", "org", targets)
	require.NoError(t, err)
	for i, want := range []bool{true, false, false, false, true, false, false} {
		require.Equal(t, want, locked.Allows(tx, "test", "org", targets[i], 3), "target %d", i)
	}
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestTraceProjectionLocksRejectInvalidCoordination(t *testing.T) {
	for _, tc := range []string{"provenance", "negative_floor", "duplicate", "marker_error", "unmatched_marker"} {
		t.Run(tc, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			expectLockedProjectionAgent(mock, "s", "a", "")
			mock.ExpectExec("INSERT INTO .*trace_delete_ownership").WillReturnResult(sqlmock.NewResult(0, 1))
			rows := projectedOwnershipRows()
			mock.ExpectQuery("SELECT .*revision_floor .*FOR UPDATE").WillReturnRows(rows)
			switch tc {
			case "provenance":
				rows.AddRow("org", "s", "abc", "{", 1)
			case "negative_floor":
				rows.AddRow("org", "s", "abc", "", -1)
			case "duplicate":
				rows.AddRow("org", "s", "abc", "", 1).AddRow("org", "s", "abc", "", 2)
			default:
				rows.AddRow("org", "s", "abc", "", 0)
				marker := mock.ExpectQuery("SELECT .* FROM .*trace_delete_markers.*FOR UPDATE")
				if tc == "marker_error" {
					marker.WillReturnError(errors.New("marker unavailable"))
				} else {
					marker.WillReturnRows(sqlmock.NewRows([]string{"m0"}).AddRow(false))
				}
			}
			mock.ExpectRollback()
			locked, err := LockTraceProjectionBatch(t.Context(), tx, "test", "org", []TraceProjectionTarget{{"s", "a", "abc"}})
			require.Error(t, err)
			require.Nil(t, locked)
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
