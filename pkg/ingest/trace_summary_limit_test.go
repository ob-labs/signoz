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
	"github.com/stretchr/testify/require"
)

func expectTraceSummaryLimitDefinition(mock sqlmock.Sqlmock, present bool) {
	probe := mock.ExpectQuery("SELECT COLUMN_TYPE,IS_NULLABLE,COLUMN_DEFAULT,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_sources", "summary_limit_v1")
	if !present {
		probe.WillReturnError(sql.ErrNoRows)
		return
	}
	probe.WillReturnRows(sqlmock.NewRows([]string{"type", "nullable", "default", "extra", "expression"}).AddRow("varchar(96)", "YES", nil, "", ""))
}

// Exercise the same source row through an upgrade, a restart, revision
// changes, removal, and re-enrollment. No raw span payload is needed.
func TestOceanBaseTraceSummaryLimitLifecycle(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set isolated SQL DSN")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	prefix := fmt.Sprintf("limit_%x", time.Now().UnixNano())
	for _, suffix := range []string{"trace_projections", "trace_sources", "trace_projection_coverage", "projection_maintenance"} {
		defer func() {
			_, err := db.Exec("DROP TABLE IF EXISTS " + tableName(prefix, suffix))
			require.NoError(t, err)
		}()
	}
	require.NoError(t, EnsureTraceReadModelSchema(ctx, db, prefix))
	require.NoError(t, ensureProjectionMaintenanceControl(ctx, db, prefix))
	sources := tableName(prefix, "trace_sources")
	maintenance := tableName(prefix, "projection_maintenance")
	exec := func(query string) {
		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err)
	}
	exec("UPDATE " + maintenance + " SET enabled=TRUE,rebuild_required=FALSE,schema_version=1,generation=7")
	exec("ALTER TABLE " + sources + " DROP COLUMN summary_limit_v1")
	insert := "INSERT INTO " + sources + " (org_id,space_id,trace_id,source_revision,min_timestamp,max_timestamp,scope_valid) VALUES ('o','s','t',31,1,1,TRUE)"
	exec(insert)
	record := func(trace string, generation, revision int64, want bool) {
		ok, err := RecordTraceSummaryLimit(ctx, db, prefix, "o", "s", trace, generation, revision)
		require.NoError(t, err)
		require.Equal(t, want, ok)
	}
	record("t", 7, 31, false)
	require.NoError(t, InitializeTraceProjectionSummaries(ctx, db, prefix))
	record("t ", 7, 31, false)
	record("t", 7, 31, true)
	require.NoError(t, InitializeTraceProjectionSummaries(ctx, db, prefix))
	record("t", 7, 31, true)
	var marker string
	var dirty bool
	require.NoError(t, db.QueryRowContext(ctx, "SELECT summary_limit_v1,dirty FROM "+sources).Scan(&marker, &dirty))
	require.Equal(t, "7:31", marker)
	require.True(t, dirty)
	exec("UPDATE " + sources + " SET source_revision=32")
	record("t", 7, 31, false)
	exec("UPDATE " + sources + " SET scope_valid=FALSE")
	record("t", 7, 32, false)
	exec("UPDATE " + sources + " SET dirty=FALSE,scope_valid=TRUE")
	record("t", 7, 32, false)
	exec("DELETE FROM " + sources)
	record("t", 7, 32, false)
	exec(insert)
	var empty bool
	require.NoError(t, db.QueryRowContext(ctx, "SELECT summary_limit_v1 IS NULL FROM "+sources).Scan(&empty))
	require.True(t, empty)
	exec("UPDATE " + maintenance + " SET generation=8")
	record("t", 7, 31, false)
	record("t", 8, 31, true)
}

func TestTraceSummaryLimitUpgradeRechecksSourceUnderLease(t *testing.T) {
	for _, scenario := range []string{"existing", "upgrade", "concurrent_upgrade", "incompatible_column", "read_back_failed"} {
		t.Run(scenario, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			summaries := func() {
				for _, column := range traceProjectionSummaryColumns() {
					mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", column[0]).WillReturnRows(projectionSummaryColumnRows(column[1], "STORED GENERATED", column[2]))
				}
			}
			summaries()
			expectTraceSummaryLimitDefinition(mock, scenario == "existing")
			if scenario != "existing" {
				expectProjectionSummaryMigrationLease(mock)
				summaries()
				if scenario == "incompatible_column" {
					mock.ExpectQuery("SELECT COLUMN_TYPE,IS_NULLABLE,COLUMN_DEFAULT").WillReturnRows(sqlmock.NewRows([]string{"type", "nullable", "default", "extra", "expression"}).AddRow("varchar(96)", "YES", "1:1", "", ""))
				} else {
					expectTraceSummaryLimitDefinition(mock, scenario == "concurrent_upgrade")
					if scenario != "concurrent_upgrade" {
						mock.ExpectExec("ALTER TABLE .test_trace_sources. ADD COLUMN summary_limit_v1 VARCHAR\\(96\\) DEFAULT NULL").WillReturnResult(sqlmock.NewResult(0, 0))
						expectTraceSummaryLimitDefinition(mock, scenario != "read_back_failed")
					}
					if scenario != "read_back_failed" {
						summaries()
					}
				}
				expectProjectionSummaryMigrationRelease(mock)
			}
			err = InitializeTraceProjectionSummaries(context.Background(), db, "test")
			if scenario == "incompatible_column" || scenario == "read_back_failed" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestRecordTraceSummaryLimitUsesExactFencesAndLeavesDirty(t *testing.T) {
	for _, scenario := range []string{"missing_column", "disabled", "generation_changed", "source_changed", "idempotent", "write", "write_error", "commit_error"} {
		t.Run(scenario, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			expectTraceSummaryLimitDefinition(mock, scenario != "missing_column")
			if scenario != "missing_column" {
				generation := int64(7)
				if scenario == "generation_changed" {
					generation++
				}
				mock.ExpectQuery("SELECT enabled,generation,schema_version FROM .test_projection_maintenance. WHERE id=1 FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"enabled", "generation", "version"}).AddRow(scenario != "disabled", generation, ProjectionSchemaVersion))
			}
			failure := errors.New("storage unavailable")
			switch scenario {
			case "source_changed", "idempotent", "write", "write_error", "commit_error":
				rows := sqlmock.NewRows([]string{"summary_limit_v1"})
				switch scenario {
				case "idempotent":
					rows.AddRow("7:31")
				case "source_changed":
				case "write":
					rows.AddRow("7:30")
				default:
					rows.AddRow(nil)
				}
				mock.ExpectQuery("SELECT summary_limit_v1 FROM .test_trace_sources. WHERE .*BINARY org_id=.*BINARY space_id=.*BINARY trace_id=.*source_revision=.*scope_valid=TRUE AND dirty=TRUE FOR UPDATE").WithArgs("o", "s", "t", "o", "s", "t", 31).WillReturnRows(rows)
			}
			switch scenario {
			case "write", "write_error", "commit_error":
				update := mock.ExpectExec("UPDATE .test_trace_sources. SET summary_limit_v1=\\? WHERE .*source_revision=.*scope_valid=TRUE AND dirty=TRUE").WithArgs("7:31", "o", "s", "t", "o", "s", "t", 31)
				if scenario == "write_error" {
					update.WillReturnError(failure)
				} else {
					update.WillReturnResult(sqlmock.NewResult(0, 1))
				}
			}
			switch scenario {
			case "idempotent", "write":
				mock.ExpectCommit()
			case "commit_error":
				mock.ExpectCommit().WillReturnError(failure)
			default:
				mock.ExpectRollback()
			}
			stored, err := RecordTraceSummaryLimit(context.Background(), db, "test", "o", "s", "t", 7, 31)
			require.Equal(t, scenario == "idempotent" || scenario == "write", stored)
			if scenario == "write_error" || scenario == "commit_error" {
				require.ErrorIs(t, err, failure)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
