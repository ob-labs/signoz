package ingest

import (
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestTraceProjectorStatisticsReady(t *testing.T) {
	for _, variant := range []string{"complete", "missing", "duplicate", "type", "length", "nullable", "precision", "scale", "unknown zero scale", "receipt", "key", "interrupted", "unreadable"} {
		t.Run(variant, func(t *testing.T) {
			db, m, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			m.ExpectQuery("information_schema.TABLES").WithArgs("test_trace_statistics", "test_call_statistics").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(2))
			expr := StatisticsReceiptExpression
			if variant == "receipt" {
				expr = "other"
			}
			m.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION FROM information_schema.COLUMNS").WithArgs("test_trace_projections", StatisticsReceiptColumn).WillReturnRows(sqlmock.NewRows([]string{"type", "extra", "expression"}).AddRow("char(64)", "STORED GENERATED", expr))
			if variant != "receipt" {
				rows := sqlmock.NewRows([]string{"table", "name", "type", "nullable", "length", "precision", "scale"})
				for _, table := range requiredStatisticsTables() {
					for _, c := range table.columns {
						nullable := "NO"
						if c.nullable {
							nullable = "YES"
						}
						values := []driver.Value{"test_" + table.suffix, c.name, c.kind, nullable, nil, nil, nil}
						if c.length > 0 {
							values[4] = int64(c.length)
						}
						if c.precision > 0 {
							values[5], values[6] = int64(c.precision), int64(c.scale)
						}
						if c.name == "cost_total" {
							switch variant {
							case "missing":
								continue
							case "duplicate":
								rows.AddRow(values...)
							case "type":
								values[2] = "double"
							case "nullable":
								values[3] = "NO"
							case "precision":
								values[5] = int64(64)
							case "scale":
								values[6] = int64(0)
							case "unreadable":
								values[5] = "?"
							}
						}
						if c.name == "cost_currency" && variant == "length" {
							values[4] = int64(8)
						}
						if c.name == "input_tokens" && variant == "unknown zero scale" {
							values[6] = nil
						}
						rows.AddRow(values...)
					}
				}
				rows.AddRow("test_trace_statistics", "new_field", "varchar", "YES", int64(12), nil, nil)
				if variant == "interrupted" {
					rows.RowError(3, errors.New("interrupted"))
				}
				m.ExpectQuery("SELECT TABLE_NAME,COLUMN_NAME,DATA_TYPE,IS_NULLABLE,CHARACTER_MAXIMUM_LENGTH,NUMERIC_PRECISION,NUMERIC_SCALE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE\\(\\) AND TABLE_NAME IN").WithArgs("test_trace_statistics", "test_call_statistics").WillReturnRows(rows).RowsWillBeClosed()
				if variant == "complete" || variant == "key" {
					matches := 7
					if variant == "key" {
						matches--
					}
					m.ExpectQuery("information_schema.STATISTICS").WithArgs("test_call_statistics", "test_trace_statistics", "test_call_statistics").WillReturnRows(sqlmock.NewRows([]string{"n", "matching"}).AddRow(7, matches))
				}
			}
			ready, err := TraceProjectorStatisticsReady(t.Context(), db, "test")
			if variant == "unreadable" || variant == "interrupted" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, variant == "complete", ready)
			require.NoError(t, m.ExpectationsWereMet())
		})
	}
}
