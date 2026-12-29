package aivision

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestProjectionBatchValidatesEntireInputBeforeAnyReadOrWrite(t *testing.T) {
	store := &oceanBaseStore{}
	_, e := store.traceSourceBatch(context.Background(), "org", "space", []string{"abc", "abc"})
	require.Error(t, e)
	_, e = store.traceSourceBatch(context.Background(), "org", "space", make([]string, 101))
	require.Error(t, e)
	valid := validProjection()
	invalid := validProjection()
	invalid.SourceRevision = 0
	_, e = store.publishTraceBatch(context.Background(), "org", []traceProjection{valid, invalid})
	require.Error(t, e)
	_, e = store.publishTraceBatch(context.Background(), "org", []traceProjection{valid, valid})
	require.Error(t, e)
}

func TestProjectionBatchKeepsPerTraceCASAndReceipts(t *testing.T) {
	db, mock, e := sqlmock.New()
	require.NoError(t, e)
	defer db.Close()
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	first := validProjection()
	first.UserID = "owner"
	first.AgentProduct = "product"
	second := first
	second.TraceID = "abc"
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	for _, p := range []traceProjection{first, second} {
		mock.ExpectQuery("SELECT source_revision,user_id,agent_product,scope_valid").WithArgs("org", p.SpaceID, p.TraceID).WillReturnRows(sqlmock.NewRows([]string{"revision", "user", "product", "valid"}).AddRow(2, "owner", "product", true))
	}
	mock.ExpectCommit()
	// The second row is validated before the first is attempted, including its
	// canonical identity. Make it valid while preserving a distinct ID.
	second.Row = []byte(`{"trace_id":"abc","start_time_unix_nano":"100000000"}`)
	result, e := store.publishTraceBatch(context.Background(), "org", []traceProjection{first, second})
	require.NoError(t, e)
	r := result.(map[string]any)
	require.Equal(t, "native-trace-publish-batch-v1", r["contract"])
	data := r["data"].([]any)
	for i, p := range []traceProjection{first, second} {
		receipt := data[i].(map[string]any)
		require.Equal(t, p.TraceID, receipt["trace_id"])
		require.Equal(t, "source_revision_changed", receipt["reason"])
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestProjectionSourceBatchRetainsUnsupportedPerTraceReceipts(t *testing.T) {
	db, mock, e := sqlmock.New()
	require.NoError(t, e)
	defer db.Close()
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, false)
	mock.ExpectQuery("SELECT trace_id,source_revision,min_timestamp").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "source_revision", "min_timestamp", "max_timestamp", "user_id", "agent_product", "scope_valid"}))
	mock.ExpectCommit()
	result, e := store.traceSourceBatch(context.Background(), "org", "space", []string{"abc", "def"})
	require.NoError(t, e)
	r := result.(map[string]any)
	require.Equal(t, "native-trace-source-batch-v1", r["contract"])
	data := r["data"].([]any)
	require.Len(t, data, 2)
	for i, item := range data {
		receipt := item.(map[string]any)
		require.Equal(t, []string{"abc", "def"}[i], receipt["trace_id"])
		require.Equal(t, "source_not_enrolled", receipt["reason"])
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestProjectionSourceBatchUsesFourQueriesAndOneSnapshot(t *testing.T) {
	db, mock, e := sqlmock.New()
	require.NoError(t, e)
	defer db.Close()
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT enabled,generation,schema_version").WillReturnRows(sqlmock.NewRows([]string{"enabled", "generation", "schema_version"}).AddRow(true, 7, 1))
	mock.ExpectQuery("SELECT trace_id,source_revision,min_timestamp,max_timestamp,user_id,agent_product,scope_valid").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "source_revision", "min_timestamp", "max_timestamp", "user_id", "agent_product", "scope_valid"}).AddRow("abc", 1, 100000000, 100000000, "owner", "product", true).AddRow("def", 2, 100000000, 100000000, "owner", "product", false))
	mock.ExpectQuery("SELECT trace_id,COUNT.*source_bytes").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "maximum_span_bytes"}).AddRow("abc", 1, 3000, 3000).AddRow("def", 1, 3000, 3000))
	rows := windowSpanRows()
	addWindowSpan(rows, "abc")
	rows.AddRow("def", "span", `{}`, `{invalid`, `[]`, `[]`, `{}`, "100000000", "100000001", 0)
	mock.ExpectQuery("SELECT trace_id,").WillReturnRows(rows)
	mock.ExpectCommit()
	response, e := store.traceSourceBatch(context.Background(), "org", "space", []string{"abc", "def", "aaa"})
	require.NoError(t, e)
	result := response.(map[string]any)
	require.True(t, result["supported"].(bool))
	data := result["data"].([]any)
	require.Len(t, data, 3)
	first := data[0].(map[string]any)
	require.Equal(t, "abc", first["trace_id"])
	require.EqualValues(t, 7, first["maintenance_generation"])
	require.EqualValues(t, 1, first["source_revision"])
	require.Len(t, first["spans"], 1)
	require.Equal(t, "source_json_invalid", data[1].(map[string]any)["reason"])
	require.Equal(t, "source_not_enrolled", data[2].(map[string]any)["reason"])
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestProjectionSourceBatchPreflightAndIncompleteReceipts(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		firstBytes, secondBytes int64
		firstMax                int64
		firstCount              int
		reason                  string
		raw                     bool
	}{
		{"whole_batch_bytes", 9 << 20, 9 << 20, 9 << 20, 1, "source_batch_payload_limit", false},
		{"one_oversized_source", 17 << 20, 3000, 17 << 20, 1, "source_snapshot_payload_limit", true},
		{"paged_limits_inclusive", 128 << 20, 3000, 32 << 20, 4, "source_snapshot_payload_limit", true},
		{"one_unpageable_span", 32<<20 + 1, 3000, 32<<20 + 1, 1, "source_trace_payload_limit", true},
		{"one_unpageable_trace", 128<<20 + 1, 3000, 32 << 20, 5, "source_trace_payload_limit", true},
		{"one_incomplete_source", 3000, 3000, 3000, 2, "source_snapshot_incomplete", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, e := sqlmock.New()
			require.NoError(t, e)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, false)
			mock.ExpectQuery("SELECT trace_id,source_revision").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "source_revision", "min_timestamp", "max_timestamp", "user_id", "agent_product", "scope_valid"}).AddRow("abc", 1, 100, 200, "owner-a", "product-a", true).AddRow("def", 9, 300, 400, "owner-b", "product-b", false))
			mock.ExpectQuery("SELECT trace_id,COUNT").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "maximum_span_bytes"}).AddRow("abc", tc.firstCount, tc.firstBytes, tc.firstMax).AddRow("def", 1, tc.secondBytes, 3000))
			if tc.raw {
				rows := windowSpanRows()
				if tc.firstCount == 2 {
					addWindowSpan(rows, "abc")
				}
				addWindowSpan(rows, "def")
				mock.ExpectQuery("SELECT trace_id,").WillReturnRows(rows)
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			response, e := store.traceSourceBatch(context.Background(), "org", "space", []string{"abc", "def"})
			require.NoError(t, e)
			result := response.(map[string]any)
			if !tc.raw {
				require.Equal(t, readModelUnsupported(tc.reason), result)
			} else {
				data := result["data"].([]any)
				require.Equal(t, tc.reason, data[0].(map[string]any)["reason"])
				second := data[1].(map[string]any)
				require.True(t, second["supported"].(bool))
				require.Equal(t, "owner-b", second["source_user_id"])
				require.Equal(t, "product-b", second["source_agent_product"])
				require.False(t, second["scope_valid"].(bool))
				require.EqualValues(t, 9, second["source_revision"])
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProjectionSourceBatchDatabaseFailureIsNotPartialSuccess(t *testing.T) {
	db, mock, e := sqlmock.New()
	require.NoError(t, e)
	defer db.Close()
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, false)
	mock.ExpectQuery("SELECT trace_id,source_revision").WillReturnError(fmt.Errorf("source metadata permission denied"))
	mock.ExpectRollback()
	result, e := store.traceSourceBatch(context.Background(), "org", "space", []string{"abc", "def"})
	require.ErrorContains(t, e, "permission denied")
	require.Nil(t, result)
	require.NoError(t, mock.ExpectationsWereMet())
}

func expectProjectorStatisticsReady(mock sqlmock.Sqlmock) {
	mock.ExpectQuery("information_schema.TABLES").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(2))
	mock.ExpectQuery("information_schema.COLUMNS").WillReturnRows(sqlmock.NewRows([]string{"type", "extra", "expression"}).AddRow("char(64)", "STORED GENERATED", "JSON_UNQUOTE(JSON_EXTRACT(row_json,'$._statistics.receipt'))"))
	rows := sqlmock.NewRows([]string{"table", "name", "type", "nullable", "length", "precision", "scale"})
	const trace, calls = "test_trace_statistics", "test_call_statistics"
	add := func(table, names, kind, nullable string, length, precision, scale int) {
		for _, name := range strings.Fields(names) {
			rows.AddRow(table, name, kind, nullable, length, precision, scale)
		}
	}
	for _, table := range []string{trace, calls} {
		add(table, "org_id space_id", "varchar", "NO", 255, 0, 0)
		add(table, "trace_id", "varchar", "NO", 32, 0, 0)
	}
	add(trace, "source_revision span_count generation_count tool_count", "bigint", "NO", 0, 0, 0)
	add(trace, "projection_context receipt", "char", "NO", 64, 0, 0)
	add(trace, "eligible error_count", "tinyint", "NO", 0, 0, 0)
	add(trace, "latency_ms", "double", "YES", 0, 0, 0)
	add(calls, "observation_id", "varchar", "NO", 255, 0, 0)
	add(calls, "kind", "varchar", "NO", 16, 0, 0)
	add(calls, "start_ns", "bigint", "NO", 0, 0, 0)
	add(calls, "model provider", "varchar", "YES", 255, 0, 0)
	add(calls, "ambiguous", "tinyint", "NO", 0, 0, 0)
	add(calls, "input_tokens output_tokens total_tokens cache_read_input_tokens cache_write_input_tokens reasoning_tokens", "decimal", "YES", 0, 65, 0)
	add(calls, "cost_total cost_input cost_output", "decimal", "YES", 0, 65, 18)
	add(calls, "cost_currency", "varchar", "YES", 16, 0, 0)
	mock.ExpectQuery("SELECT TABLE_NAME,COLUMN_NAME,DATA_TYPE").WithArgs(trace, calls).WillReturnRows(rows).RowsWillBeClosed()
	mock.ExpectQuery("information_schema.STATISTICS").WillReturnRows(sqlmock.NewRows([]string{"primary", "matching"}).AddRow(7, 7))
}

func TestScheduledSQLProjectionPublication(t *testing.T) {
	for _, failure := range []string{"none", "prepare", "clear", "commit"} {
		t.Run(failure, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}, scheduledSQL: true}
			a := statisticsFixture()
			b, c := a, a
			b.TraceID = "bbb"
			c.TraceID = "ccc"
			c.SpaceID = "second"
			b.Row = []byte(strings.Replace(string(a.Row), a.TraceID, b.TraceID, 1))
			c.Row = []byte(strings.Replace(string(a.Row), a.TraceID, c.TraceID, 1))
			items := []traceProjection{a, b, c}
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, true)
			expectProjectorStatisticsReady(mock)
			source := mock.ExpectPrepare("SELECT source_revision,user_id,agent_product,scope_valid FROM .* FOR UPDATE")
			injected := fmt.Errorf("failure at %s", failure)
			if failure == "prepare" {
				source.WillReturnError(injected)
				mock.ExpectRollback()
			} else {
				source.WillBeClosed()
				var writes []*sqlmock.ExpectedPrepare
				for i, p := range items {
					revision := p.SourceRevision
					if i == 1 {
						revision++
					}
					source.ExpectQuery().WithArgs("org", p.SpaceID, p.TraceID).WillReturnRows(sqlmock.NewRows([]string{"revision", "user", "product", "valid"}).AddRow(revision, p.UserID, p.AgentProduct, true))
					if i == 1 {
						continue
					}
					for j, query := range []string{"INSERT INTO .*trace_projections", "DELETE FROM .*call_statistics", "DELETE FROM .*trace_statistics", "INSERT INTO .*trace_statistics", "INSERT INTO .*call_statistics"} {
						if i == 0 {
							writes = append(writes, mock.ExpectPrepare(query).WillBeClosed())
						}
						if j == 4 {
							args := anyArgs(38)
							facts, err := parseTraceStatistics(p)
							require.NoError(t, err)
							require.Len(t, facts.Calls, 2)
							for k, c := range facts.Calls {
								args[19*k], args[19*k+1], args[19*k+2], args[19*k+3] = "org", p.SpaceID, p.TraceID, c.ID
							}
							writes[j].ExpectExec().WithArgs(args...).WillReturnResult(sqlmock.NewResult(0, 2))
						} else {
							writes[j].ExpectExec().WillReturnResult(sqlmock.NewResult(0, 1))
						}
					}

				}
				clear := mock.ExpectExec("UPDATE .* SET dirty=FALSE WHERE org_id=.*source_revision=.* OR .*source_revision=").WithArgs("org", a.SpaceID, a.TraceID, a.SourceRevision, c.SpaceID, c.TraceID, c.SourceRevision)
				if failure == "clear" {
					clear.WillReturnError(injected)
					mock.ExpectRollback()
				} else {
					clear.WillReturnResult(sqlmock.NewResult(0, 2))
					commit := mock.ExpectCommit()
					if failure == "commit" {
						commit.WillReturnError(injected)
					}
				}
			}
			got, err := store.publishTraceBatch(t.Context(), "org", items)
			if failure != "none" {
				require.ErrorIs(t, err, injected)
				require.Nil(t, got)
			} else {
				require.NoError(t, err)
				receipts := got.(map[string]any)["data"].([]any)
				require.Len(t, receipts, 3)
				for i, p := range items {
					receipt := receipts[i].(map[string]any)
					require.Equal(t, p.TraceID, receipt["trace_id"])
					if i == 1 {
						require.Equal(t, "source_revision_changed", receipt["reason"])
					} else {
						require.Equal(t, true, receipt["published"])
					}
				}
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
