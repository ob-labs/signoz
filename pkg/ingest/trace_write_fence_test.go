package ingest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

const concurrentTraceEnv = "SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL"

// A held publication of A must not exclude a raw write of B, even for the
// same Agent. A concurrent suspension must revoke A's right to commit.
func TestOceanBaseOptimisticWriteFence(t *testing.T) {
	if os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN") == "" {
		t.Skip("set a dedicated OceanSeek DSN")
	}
	t.Setenv(concurrentTraceEnv, "1")
	t.Setenv(retryEnv, "true")
	t.Setenv(receiptPackEnv, "true")
	db, router, cfg := w1IntegrationRouter(t, true)
	f := deletionFixture{db, cfg.TablePrefix, router}
	scope := deletionAgent{"org", "trusted-space", "agent-a"}
	seed := func(id string) {
		t.Helper()
		require.Zero(t, postW1Fixture(t, router, w1Fixture(id), false).PartialSuccess().RejectedSpans())
	}
	seed("A")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	require.NoError(t, err)
	defer tx.Rollback()
	writer, err := BeginProjectionWrite(ctx, tx, f.prefix)
	require.NoError(t, err)
	require.True(t, writer.Optimistic())
	a := TraceProjectionTarget{scope.Space, scope.Agent, w1TestTraceID('A')}
	locks, err := writer.LockTargets(ctx, scope.Org, []TraceProjectionTarget{a})
	require.NoError(t, err)
	require.True(t, locks.Allows(tx, f.prefix, scope.Org, a, 1))
	// A reversible mutation in the pending transaction makes a stale
	// commit observable without writing synthetic production payloads.
	table := tableName(f.prefix, ownershipDeletionTable)
	_, err = tx.ExecContext(ctx, "UPDATE "+table+" SET revision_floor=100 WHERE trace_id=?", a.TraceID)
	require.NoError(t, err)
	seed("B")
	cmd := traceDeletionInput{deletionAgent: scope, RequestID: "concurrent", TraceIDs: []string{w1TestTraceID('B'), w1TestTraceID('X')}}
	require.Len(t, f.command(t, "begin", cmd, 200).Sources, 1)
	var absentReservation int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE trace_id=?", w1TestTraceID('X')).Scan(&absentReservation))
	require.Equal(t, 1, absentReservation)
	require.Equal(t, 503, requestW1Fixture(t, router, w1Fixture("X"), false).Code)
	seed("C")
	f.command(t, "cancel", cmd, 200)
	seed("X")
	t.Log("held A, sibling B and C committed, prepare reserved absent X, cancellation allowed X")
	require.NoError(t, SuspendProjectionMaintenance(ctx, db, f.prefix))
	require.ErrorIs(t, writer.Commit(ctx), errProjectionFenceChanged)
	require.NoError(t, tx.Rollback())
	var floor int64
	require.NoError(t, db.QueryRowContext(ctx, "SELECT revision_floor FROM "+table+" WHERE trace_id=?", a.TraceID).Scan(&floor))
	require.Zero(t, floor)
	seed("D")
	var offCount int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tableName(f.prefix, "trace_sources")+" WHERE trace_id=?", w1TestTraceID('D')).Scan(&offCount))
	require.Zero(t, offCount)
	t.Log("suspension invalidated pending publication, tentative mutation rolled back, OFF write left projection disabled")
}

func TestOptimisticPublicationValidation(t *testing.T) {
	t.Setenv(concurrentTraceEnv, "1")
	for _, tc := range []struct {
		name        string
		enabled     bool
		gen, schema int
		failure     error
	}{
		{"ready", true, 9, 1, nil},
		{"disabled", false, 9, 1, nil},
		{"resumed", true, 10, 1, nil},
		{"new schema", true, 9, 2, nil},
		{"missing", false, 0, 0, sql.ErrNoRows},
		{"invalidated", false, 0, 0, &mysql.MySQLError{Number: 1146}},
		{"timeout", false, 0, 0, &mysql.MySQLError{Number: 1205}},
		{"deadlock", false, 0, 0, &mysql.MySQLError{Number: 1213}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, m, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			m.ExpectBegin()
			tx, err := db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
			require.NoError(t, err)
			newRows := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"enabled", "generation", "schema_version"}) }
			m.ExpectQuery("SELECT enabled,generation,schema_version .* WHERE id=1$").WillReturnRows(newRows().AddRow(true, 9, 1))
			f, err := BeginProjectionWrite(t.Context(), tx, "test")
			require.NoError(t, err)
			require.True(t, f.Optimistic())
			expect := m.ExpectQuery("SELECT enabled,generation,schema_version .* WHERE id=1 FOR UPDATE WAIT 1$")
			if tc.failure != nil {
				expect.WillReturnError(tc.failure)
			} else {
				expect.WillReturnRows(newRows().AddRow(tc.enabled, tc.gen, tc.schema))
			}
			if tc.name == "ready" {
				m.ExpectCommit()
				require.NoError(t, f.Commit(t.Context()))
			} else {
				m.ExpectRollback()
				err = f.Commit(t.Context())
				if tc.name == "timeout" || tc.name == "deadlock" {
					require.ErrorIs(t, err, tc.failure)
				} else {
					require.ErrorIs(t, err, errProjectionFenceChanged)
				}
				require.NoError(t, tx.Rollback())
			}
			require.NoError(t, m.ExpectationsWereMet())
		})
	}
}

func TestOptimisticFenceRequiresEligibleWriter(t *testing.T) {
	for _, tc := range []struct {
		trial                   string
		disabled, isolated, off bool
	}{
		{"", false, false, false}, {"true", false, false, false}, {"1", true, false, false}, {"1", false, true, false}, {"1", false, false, true},
	} {
		t.Run(fmt.Sprint(tc), func(t *testing.T) {
			t.Setenv(concurrentTraceEnv, tc.trial)
			db, m, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			m.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			if tc.off {
				m.ExpectQuery("SELECT enabled.* WHERE id=1$").WillReturnRows(sqlmock.NewRows([]string{"enabled", "generation", "schema_version"}).AddRow(false, 8, 1))
			}
			// A resume between the initial read and fallback must use the new generation.
			m.ExpectQuery("SELECT enabled.* WHERE id=1 FOR UPDATE$").WillReturnRows(sqlmock.NewRows([]string{"enabled", "generation", "schema_version"}).AddRow(true, 9, 1))
			if tc.disabled {
				m.ExpectExec("UPDATE .* SET generation=generation").WillReturnResult(sqlmock.NewResult(0, 1))
			}
			ep := endpoint{cfg: Config{TablePrefix: "test", ProjectionMaintenanceDisabled: tc.disabled}}
			f, err := ep.beginW1Write(t.Context(), tx, []w1ChunkRow{{candidate: &w1SpanCandidate{isolated: tc.isolated}}})
			require.NoError(t, err)
			require.False(t, f.Optimistic())
			tracking, _ := f.State()
			require.Equal(t, !tc.disabled, tracking)
			m.ExpectCommit()
			require.NoError(t, f.Commit(t.Context()))
			require.NoError(t, m.ExpectationsWereMet())
		})
	}
}

func TestConcurrentDeletionReservesTraceBeforeFinalGateRead(t *testing.T) {
	t.Setenv(concurrentTraceEnv, "1")
	for _, pub := range []bool{false, true} {
		t.Run(fmt.Sprintf("publish=%v", pub), func(t *testing.T) {
			db, m, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			m.ExpectBegin()
			tx, err := db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
			require.NoError(t, err)
			a := deletionAgent{"org", "trusted-space", "agent-a"}
			id := w1TestTraceID('A')
			gate := func(name string) {
				m.ExpectQuery("SELECT gate_request .*agent_id=\\?$").WithArgs(a.Org, a.Space, a.Agent).WillReturnRows(sqlmock.NewRows([]string{"gate_request"}).AddRow(name))
			}
			gate("")
			m.ExpectExec("INSERT INTO .*trace_delete_ownership").WithArgs(a.Org, a.Space, id).WillReturnResult(sqlmock.NewResult(0, 1))
			owned := sqlmock.NewRows([]string{"org_id", "space_id", "trace_id", "provenance"}).AddRow(a.Org, a.Space, id, "")
			if pub {
				owned = projectedOwnershipRows().AddRow(a.Org, a.Space, id, "", 0)
			}
			m.ExpectQuery("SELECT .*trace_delete_ownership.*FOR UPDATE").WillReturnRows(owned)
			gate("prepared")
			m.ExpectQuery("SELECT phase,LEFT.*request_id=\\?$").WillReturnRows(sqlmock.NewRows([]string{"phase", "ids"}).AddRow("prepared", fmt.Sprintf("[%q]", id)))
			if pub {
				f := ProjectionWriteFence{tx: tx, prefix: "test", optimistic: true}
				target := TraceProjectionTarget{a.Space, a.Agent, id}
				locks, err := f.LockTargets(t.Context(), a.Org, []TraceProjectionTarget{target})
				require.NoError(t, err)
				require.False(t, locks.Allows(tx, "test", a.Org, target, 1))
			} else {
				rows, err := buildSpanRows(w1Fixture("A"), a.Org)
				require.NoError(t, err)
				s := traceDeletionStore{prefix: "test"}
				_, err = s.prepareWrites(t.Context(), tx, rows, true, a.Org, true, nil, true)
				require.True(t, errors.Is(err, errTraceDeletionBusy), "%v", err)
			}
			m.ExpectRollback()
			require.NoError(t, tx.Rollback())
			require.NoError(t, m.ExpectationsWereMet())
		})
	}
}
