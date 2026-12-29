package ingest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func projectionSummaryColumnRows(kind, extra, expression string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"kind", "extra", "expression"}).AddRow(kind, extra, expression)
}

func TestProjectionSummaryCapabilityRejectsUnstoredOrChangedExpressions(t *testing.T) {
	for _, tc := range []struct {
		name, kind, extra, expression string
		ready                         bool
	}{
		{"source", "longtext", "STORED GENERATED", TraceProjectionMetadataExpression, true},
		{"engine_quoted_paths", "longtext", "STORED GENERATED", strings.ReplaceAll(TraceProjectionMetadataExpression, `"`, `\"`), true},
		{"ordinary", "longtext", "", TraceProjectionMetadataExpression, false},
		{"virtual", "longtext", "VIRTUAL GENERATED", TraceProjectionMetadataExpression, false},
		{"short_type", "text", "STORED GENERATED", TraceProjectionMetadataExpression, false},
		{"missing_null_io", "longtext", "STORED GENERATED", strings.Replace(TraceProjectionMetadataExpression, "'attributes.gen_ai.input.messages',NULL,", "", 1), false},
		{"changed_path", "longtext", "STORED GENERATED", strings.Replace(TraceProjectionMetadataExpression, `$."usage"`, `$."other"`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", TraceProjectionMetadataColumn).WillReturnRows(projectionSummaryColumnRows(tc.kind, tc.extra, tc.expression))
			if tc.ready {
				mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", TraceProjectionContentColumn).WillReturnRows(projectionSummaryColumnRows("longtext", "STORED GENERATED", TraceProjectionContentExpression))
				mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", TraceProjectionRootColumn).WillReturnRows(projectionSummaryColumnRows("longtext", "STORED GENERATED", TraceProjectionRootExpression))
			}
			ready, err := TraceProjectionSummaryColumnsReady(context.Background(), db, "test")
			require.NoError(t, err)
			require.Equal(t, tc.ready, ready)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProjectionTopicsCapability(t *testing.T) {
	for _, tc := range []struct {
		name, maskType, maskExpr, sourcesExtra, sourcesExpr string
		ready                                               bool
	}{
		{"signed", "bigint", TraceProjectionTopicsMaskExpression, "STORED GENERATED", TraceProjectionTopicsSourcesExpression, true},
		{"signed_width", "bigint(20)", TraceProjectionTopicsMaskExpression, "STORED GENERATED", TraceProjectionTopicsSourcesExpression, true},
		{"unsigned", "bigint(20) unsigned", TraceProjectionTopicsMaskExpression, "", "", false},
		{"wrong_mask", "bigint", "0", "", "", false},
		{"missing_sources", "bigint", TraceProjectionTopicsMaskExpression, "", "", false},
		{"virtual_sources", "bigint", TraceProjectionTopicsMaskExpression, "VIRTUAL GENERATED", TraceProjectionTopicsSourcesExpression, false},
		{"wrong_sources", "bigint", TraceProjectionTopicsMaskExpression, "STORED GENERATED", "JSON_EXTRACT(row_json,'$.other')", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			const probe = "SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION"
			mock.ExpectQuery(probe).WithArgs("test_trace_projections", TraceProjectionTopicsMaskColumn).WillReturnRows(projectionSummaryColumnRows(tc.maskType, "STORED GENERATED", tc.maskExpr))
			if tc.name == "missing_sources" {
				mock.ExpectQuery(probe).WithArgs("test_trace_projections", TraceProjectionTopicsSourcesColumn).WillReturnError(sql.ErrNoRows)
			} else if tc.sourcesExpr != "" {
				mock.ExpectQuery(probe).WithArgs("test_trace_projections", TraceProjectionTopicsSourcesColumn).WillReturnRows(projectionSummaryColumnRows("longtext", tc.sourcesExtra, tc.sourcesExpr))
			}
			ready, err := TraceProjectionTopicsReady(context.Background(), db, "test")
			require.NoError(t, err)
			require.Equal(t, tc.ready, ready)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProjectionModelsCapability(t *testing.T) {
	for _, tc := range []struct {
		name, kind, extra, expression string
		ready                         bool
	}{
		{"stored", "longtext", "STORED GENERATED", TraceProjectionModelsExpression, true},
		{"short_type", "text", "STORED GENERATED", TraceProjectionModelsExpression, false},
		{"wrong_path", "longtext", "STORED GENERATED", TraceProjectionTopicsSourcesExpression, false},
		{"virtual", "longtext", "VIRTUAL GENERATED", TraceProjectionModelsExpression, false},
		{"missing", "", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			probe := mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", TraceProjectionModelsColumn)
			if tc.kind == "" {
				probe.WillReturnError(sql.ErrNoRows)
			} else {
				probe.WillReturnRows(projectionSummaryColumnRows(tc.kind, tc.extra, tc.expression))
			}
			ready, err := TraceProjectionModelsReady(context.Background(), db, "test")
			require.NoError(t, err)
			require.Equal(t, tc.ready, ready)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProjectionSummaryMigrationUsesOneAlterForOnlyMissingColumns(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		existing             map[string]bool
		completedBeforeLease bool
	}{
		{"all_missing", map[string]bool{}, false},
		{"partial_existing", map[string]bool{TraceProjectionMetadataColumn: true, TraceProjectionMetricsVersionColumn: true}, false},
		{"upgrade_existing_summaries", map[string]bool{TraceProjectionMetadataColumn: true, TraceProjectionContentColumn: true, TraceProjectionMetricsVersionColumn: true, TraceProjectionOperationPreviewsColumn: true}, false},
		{"upgrade_pre_topic_columns", map[string]bool{
			TraceProjectionMetadataColumn: true, TraceProjectionContentColumn: true, TraceProjectionMetricsVersionColumn: true,
			TraceProjectionOperationPreviewsColumn: true, TraceProjectionMetricsColumn: true, TraceProjectionRowKeysColumn: true,
		}, false},
		{"upgrade_topics_without_models", map[string]bool{
			TraceProjectionMetadataColumn: true, TraceProjectionContentColumn: true, TraceProjectionMetricsVersionColumn: true,
			TraceProjectionOperationPreviewsColumn: true, TraceProjectionMetricsColumn: true, TraceProjectionRowKeysColumn: true,
			TraceProjectionTopicsMaskColumn: true, TraceProjectionTopicsSourcesColumn: true,
		}, false},
		{"completed_before_lease", map[string]bool{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			probe := "SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION"
			for _, column := range traceProjectionSummaryColumns() {
				expect := mock.ExpectQuery(probe).WithArgs("test_trace_projections", column[0])
				if tc.existing[column[0]] {
					expect.WillReturnRows(projectionSummaryColumnRows(column[1], "STORED GENERATED", column[2]))
				} else {
					expect.WillReturnError(sql.ErrNoRows)
				}
			}
			expectTraceSummaryLimitDefinition(mock, true)
			expectProjectionSummaryMigrationLease(mock)
			additions := []string{}
			// Recheck every definition under the lease before any table backfill.
			for _, column := range traceProjectionSummaryColumns() {
				expect := mock.ExpectQuery(probe).WithArgs("test_trace_projections", column[0])
				if tc.existing[column[0]] || tc.completedBeforeLease {
					expect.WillReturnRows(projectionSummaryColumnRows(column[1], "STORED GENERATED", column[2]))
				} else {
					expect.WillReturnError(sql.ErrNoRows)
					additions = append(additions, "ADD COLUMN "+column[0]+" "+column[1]+" GENERATED ALWAYS AS ("+column[2]+") STORED")
				}
			}
			expectTraceSummaryLimitDefinition(mock, true)
			if len(additions) > 0 {
				mock.ExpectExec("^" + regexp.QuoteMeta("ALTER TABLE `test_trace_projections` "+strings.Join(additions, ",")) + "$").WillReturnResult(sqlmock.NewResult(0, 0))
			}
			for _, column := range traceProjectionSummaryColumns() {
				mock.ExpectQuery(probe).WithArgs("test_trace_projections", column[0]).WillReturnRows(projectionSummaryColumnRows(column[1], "STORED GENERATED", column[2]))
			}
			expectProjectionSummaryMigrationRelease(mock)
			require.NoError(t, InitializeTraceProjectionSummaries(context.Background(), db, "test"))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func expectProjectionSummaryMigrationLease(mock sqlmock.Sqlmock) {
	mock.ExpectQuery("SELECT generation FROM .*enabled=TRUE.*suspended=FALSE.*rebuild_required=FALSE").WithArgs(ProjectionSchemaVersion).WillReturnRows(sqlmock.NewRows([]string{"generation"}).AddRow(7))
	mock.ExpectExec("UPDATE .*SET migration_owner=\\?,migration_until=UNIX_TIMESTAMP\\(\\)\\+1200 WHERE").WithArgs(sqlmock.AnyArg(), ProjectionSchemaVersion, int64(7)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT @@session.ob_query_timeout").WillReturnRows(sqlmock.NewRows([]string{"timeout"}).AddRow(10000000))
	mock.ExpectExec("SET SESSION ob_query_timeout=900000000").WillReturnResult(sqlmock.NewResult(0, 0))
}

func expectProjectionSummaryMigrationRelease(mock sqlmock.Sqlmock) {
	mock.ExpectExec("SET SESSION ob_query_timeout=10000000").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("UPDATE .*SET migration_owner='',migration_until=0 WHERE").WithArgs(sqlmock.AnyArg(), int64(7)).WillReturnResult(sqlmock.NewResult(0, 1))
}

func TestProjectionSummaryMigrationRechecksConflictBeforeAnyAlter(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	probe := "SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION"
	for range traceProjectionSummaryColumns() {
		mock.ExpectQuery(probe).WillReturnError(sql.ErrNoRows)
	}
	expectTraceSummaryLimitDefinition(mock, true)
	expectProjectionSummaryMigrationLease(mock)
	for _, column := range traceProjectionSummaryColumns() {
		expect := mock.ExpectQuery(probe).WithArgs("test_trace_projections", column[0])
		if column[0] == TraceProjectionOperationPreviewsColumn {
			expect.WillReturnRows(projectionSummaryColumnRows("longtext", "", "'{}'"))
			break
		}
		expect.WillReturnError(sql.ErrNoRows)
	}
	expectProjectionSummaryMigrationRelease(mock)
	err = InitializeTraceProjectionSummaries(context.Background(), db, "test")
	require.ErrorContains(t, err, "incompatible projection summary column "+TraceProjectionOperationPreviewsColumn)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestProjectionSummaryMigrationPreservesConflictAndDurableOff(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(fmt.Sprint(conflict), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			if conflict {
				mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WillReturnRows(projectionSummaryColumnRows("longtext", "", "'{}'"))
			} else {
				for range traceProjectionSummaryColumns() {
					mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WillReturnError(sql.ErrNoRows)
				}
				expectTraceSummaryLimitDefinition(mock, false)
				mock.ExpectQuery("SELECT generation FROM").WillReturnError(sql.ErrNoRows)
			}
			err = InitializeTraceProjectionSummaries(context.Background(), db, "test")
			if conflict {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// Backfill and old-writer updates must preserve the exact former SQL output,
// including explicit null I/O, large integers, usage coverage, and complete I/O.
func TestOceanBaseProjectionSummaryColumnsBackfillAndUpdates(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set isolated SQL DSN")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	prefix := fmt.Sprintf("summary_%x", time.Now().UnixNano())
	for _, suffix := range []string{"trace_projections", "trace_sources", "projection_maintenance"} {
		suffix := suffix
		defer func() { _, e := db.Exec("DROP TABLE IF EXISTS " + tableName(prefix, suffix)); require.NoError(t, e) }()
	}
	// Simulate the deployed metadata column. Startup must accept its original
	// definition and backfill the new fields without replacing it.
	_, err = db.Exec("CREATE TABLE " + tableName(prefix, "trace_projections") + " (id INT PRIMARY KEY,row_json LONGTEXT NOT NULL," + TraceProjectionMetadataColumn + " LONGTEXT GENERATED ALWAYS AS (" + TraceProjectionMetadataExpression + ") STORED) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	require.NoError(t, err)
	_, err = db.Exec("CREATE TABLE " + tableName(prefix, "trace_sources") + " (id INT PRIMARY KEY)")
	require.NoError(t, err)
	require.NoError(t, ensureProjectionMaintenanceControl(ctx, db, prefix))
	_, err = db.Exec("UPDATE " + tableName(prefix, "projection_maintenance") + " SET enabled=TRUE,suspended=FALSE,rebuild_required=FALSE,schema_version=1,generation=7 WHERE id=1")
	require.NoError(t, err)
	fullInput := strings.Repeat("canonical input ", 100000) + "INPUT_TAIL"
	operationPreview := map[string]any{"name": "operation", "latency": 1, "status": 1, "input": "selected input", "output": "selected output", "input_truncated": false, "output_truncated": true}
	body, err := json.Marshal(map[string]any{"trace_id": "01", "userId": nil, "usage": map[string]any{"total": json.Number("9007199254740993")}, "coverage": map[string]any{"billableCalls": 1}, "_contentComplete": false, "attributes.gen_ai.input.messages": fullInput, "attributes.gen_ai.output.messages": "answer", "attributes.unknown.io": strings.Repeat("raw ", 100000), "_statistics": strings.Repeat("removed ", 100000), "_metrics": map[string]any{"version": "private"}, "_operation_previews": map[string]any{"op": operationPreview}})
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO "+tableName(prefix, "trace_projections")+" (id,row_json) VALUES (1,?)", string(body))
	require.NoError(t, err)
	const evidence = `{"root_status":"unset","root_error_marked":false,"root_end_time_unix_nano":"1800000000049000000"}`
	const topicSources = `[{"topic":"pdf","direction":"output","spanId":"ad","spanStartNs":"9007199254740993","sourceRevision":"43"}]`
	const models = `["model-A","model-a","模型_100%"]`
	_, err = db.Exec("INSERT INTO "+tableName(prefix, "trace_projections")+" (id,row_json) VALUES (101,?),(100,?)", evidence, `{"_contentIndexV1":{"mask":65536,"sources":`+topicSources+`,"models":`+models+`}}`)
	require.NoError(t, err)
	require.NoError(t, InitializeTraceProjectionSummaries(ctx, db, prefix))
	require.NoError(t, InitializeTraceProjectionSummaries(ctx, db, prefix))
	readRoot := func(id int) string {
		t.Helper()
		var root string
		require.NoError(t, db.QueryRow("SELECT "+TraceProjectionRootColumn+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=?", id).Scan(&root))
		return root
	}
	require.JSONEq(t, `{"root_status":null,"root_error_marked":null,"root_end_time_unix_nano":null}`, readRoot(1))
	require.JSONEq(t, evidence, readRoot(101))
	_, err = db.Exec("UPDATE " + tableName(prefix, "trace_projections") + " SET row_json=JSON_SET(row_json,'$.root_end_time_unix_nano',NULL) WHERE id=101")
	require.NoError(t, err)
	require.JSONEq(t, `{"root_status":"unset","root_error_marked":false,"root_end_time_unix_nano":null}`, readRoot(101))
	ready, err := TraceProjectionSummaryColumnsReady(ctx, db, prefix)
	require.NoError(t, err)
	require.True(t, ready)
	ready, err = TraceProjectionMetricsWindowColumnsReady(ctx, db, prefix)
	require.NoError(t, err)
	require.True(t, ready)
	ready, err = TraceProjectionTopicsReady(ctx, db, prefix)
	require.NoError(t, err)
	require.True(t, ready)
	ready, err = TraceProjectionModelsReady(ctx, db, prefix)
	require.NoError(t, err)
	require.True(t, ready)
	readModels := func(id int) sql.NullString {
		t.Helper()
		var stored sql.NullString
		require.NoError(t, db.QueryRow("SELECT "+TraceProjectionModelsColumn+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=?", id).Scan(&stored))
		return stored
	}
	require.False(t, readModels(1).Valid)
	require.JSONEq(t, models, readModels(100).String)
	// A single observation needs no auxiliary model names.
	_, err = db.Exec("UPDATE "+tableName(prefix, "trace_projections")+" SET row_json=? WHERE id=100", `{"_contentIndexV1":{"mask":65536,"sources":`+topicSources+`,"models":[]}}`)
	require.NoError(t, err)
	require.JSONEq(t, "[]", readModels(100).String)
	// Missing classifications require source inspection. A complete miss and
	// an unclassifiable source must remain distinct across publisher upgrades.
	readTopics := func(id int) (sql.NullInt64, sql.NullString) {
		t.Helper()
		var mask sql.NullInt64
		var sources sql.NullString
		require.NoError(t, db.QueryRow("SELECT "+TraceProjectionTopicsMaskColumn+","+TraceProjectionTopicsSourcesColumn+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=?", id).Scan(&mask, &sources))
		return mask, sources
	}
	mask, sources := readTopics(1)
	require.False(t, mask.Valid)
	require.False(t, sources.Valid)
	mask, sources = readTopics(100)
	require.Equal(t, sql.NullInt64{Int64: 65536, Valid: true}, mask)
	require.JSONEq(t, topicSources, sources.String)
	for _, value := range []int64{0, -1} {
		_, err = db.Exec("UPDATE "+tableName(prefix, "trace_projections")+" SET row_json=? WHERE id=100", fmt.Sprintf(`{"_contentIndexV1":{"mask":%d,"sources":[]}}`, value))
		require.NoError(t, err)
		mask, sources = readTopics(100)
		require.Equal(t, sql.NullInt64{Int64: value, Valid: true}, mask)
		require.JSONEq(t, "[]", sources.String)
		require.False(t, readModels(100).Valid, "an older publisher omitting models cannot prove an exclusion")
	}
	_, err = db.Exec("UPDATE " + tableName(prefix, "trace_projections") + " SET row_json='{}' WHERE id=100")
	require.NoError(t, err)
	mask, sources = readTopics(100)
	require.False(t, mask.Valid)
	require.False(t, sources.Valid)
	var storedMetrics, storedKeys string
	require.NoError(t, db.QueryRow("SELECT metrics_json_v1,row_keys_json_v1 FROM "+tableName(prefix, "trace_projections")+" WHERE id=1").Scan(&storedMetrics, &storedKeys))
	require.JSONEq(t, `{"version":"private"}`, storedMetrics)
	var originalKeys []string
	require.NoError(t, json.Unmarshal([]byte(storedKeys), &originalKeys))
	require.Contains(t, originalKeys, "_metrics")
	require.Contains(t, originalKeys, "userId")
	require.NotContains(t, originalKeys, "environment")
	var backfilledVersion string
	require.NoError(t, db.QueryRow("SELECT "+TraceProjectionMetricsVersionColumn+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=1").Scan(&backfilledVersion))
	require.Equal(t, "private", backfilledVersion)
	var backfilledPreviews, oldPreviews string
	require.NoError(t, db.QueryRow("SELECT "+TraceProjectionOperationPreviewsColumn+","+TraceProjectionOperationPreviewsExpression+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=1").Scan(&backfilledPreviews, &oldPreviews))
	require.Equal(t, oldPreviews, backfilledPreviews)
	require.Contains(t, backfilledPreviews, "selected input")
	var metadata, content, oldMetadata, oldContent string
	require.NoError(t, db.QueryRow("SELECT "+TraceProjectionMetadataColumn+","+TraceProjectionContentColumn+","+TraceProjectionMetadataExpression+","+TraceProjectionContentExpression+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=1").Scan(&metadata, &content, &oldMetadata, &oldContent))
	require.Equal(t, oldMetadata, metadata)
	require.Equal(t, oldContent, content)
	require.Less(t, len(metadata), 10000)
	require.NotContains(t, metadata, "INPUT_TAIL")
	require.Contains(t, content, "INPUT_TAIL")
	require.NotContains(t, content, "removed ")
	decoder := json.NewDecoder(strings.NewReader(metadata))
	decoder.UseNumber()
	var compact map[string]any
	require.NoError(t, decoder.Decode(&compact))
	require.Equal(t, json.Number("9007199254740993"), compact["usage"].(map[string]any)["total"])
	require.Equal(t, json.Number("1"), compact["coverage"].(map[string]any)["billableCalls"])
	require.Equal(t, false, compact["_contentComplete"])
	for _, key := range []string{"userId", "attributes.gen_ai.input.messages", "attributes.gen_ai.output.messages", "attributes.gen_ai.tool.call.arguments", "attributes.gen_ai.tool.call.result"} {
		require.Contains(t, compact, key)
		require.Nil(t, compact[key])
	}
	// An old publisher only knows row_json; generated storage must update itself.
	_, err = db.Exec("UPDATE "+tableName(prefix, "trace_projections")+" SET row_json=? WHERE id=1", `{"trace_id":"01","usage":{"total":null},"coverage":{"billableCalls":0},"attributes.gen_ai.input.messages":"new tail"}`)
	require.NoError(t, err)
	require.NoError(t, db.QueryRow("SELECT "+TraceProjectionMetadataColumn+","+TraceProjectionContentColumn+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=1").Scan(&metadata, &content))
	require.Contains(t, content, "new tail")
	require.NotContains(t, metadata, "9007199254740993")
	var removedMetrics sql.NullString
	require.NoError(t, db.QueryRow("SELECT metrics_json_v1,row_keys_json_v1 FROM "+tableName(prefix, "trace_projections")+" WHERE id=1").Scan(&removedMetrics, &storedKeys))
	require.False(t, removedMetrics.Valid)
	require.NoError(t, json.Unmarshal([]byte(storedKeys), &originalKeys))
	require.NotContains(t, originalKeys, "_metrics")
	require.NotContains(t, originalKeys, "userId")
	var removedVersion sql.NullString
	require.NoError(t, db.QueryRow("SELECT "+TraceProjectionMetricsVersionColumn+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=1").Scan(&removedVersion))
	require.False(t, removedVersion.Valid)
	var removedPreviews sql.NullString
	require.NoError(t, db.QueryRow("SELECT "+TraceProjectionOperationPreviewsColumn+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=1").Scan(&removedPreviews))
	require.False(t, removedPreviews.Valid)
	// Missing, null, boolean and literal-string completeness flags retain the
	// legacy fallback decision after the metadata projection inserts null keys.
	flags := []struct {
		document string
		want     int
	}{
		{`{}`, 1}, {`{"_contentComplete":false}`, 0}, {`{"_contentComplete":"false"}`, 0}, {`{"_contentComplete":true}`, 1}, {`{"_contentComplete":"False"}`, 1}, {`{"_contentComplete":"false "}`, 1}, {`{"_contentComplete":null}`, 1},
	}
	for i, fixture := range flags {
		_, err = db.Exec("INSERT INTO "+tableName(prefix, "trace_projections")+" (id,row_json) VALUES (?,?)", i+2, fixture.document)
		require.NoError(t, err)
		proof := func(column string) string {
			return "CASE WHEN BINARY COALESCE(JSON_UNQUOTE(JSON_EXTRACT(" + column + ",'$._contentComplete')),'true')=BINARY 'false' THEN 0 ELSE 1 END"
		}
		var compactFlag, rawFlag int
		require.NoError(t, db.QueryRow("SELECT "+proof(TraceProjectionMetadataColumn)+","+proof("row_json")+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=?", i+2).Scan(&compactFlag, &rawFlag))
		require.Equal(t, fixture.want, compactFlag)
		require.Equal(t, rawFlag, compactFlag)
	}
	versions := []string{`{}`, `{"_metrics":null}`, `{"_metrics":{"version":null}}`, `{"_metrics":{"version":"native-trace-metrics-v1"}}`, `{"_metrics":{"version":"NATIVE-TRACE-METRICS-V1"}}`, `{"_metrics":{"version":"native-trace-metrics-v1 "}}`, `{"_metrics":{"version":["native-trace-metrics-v1"]}}`, `{"_metrics":{"version":7}}`}
	for i, document := range versions {
		_, err = db.Exec("INSERT INTO "+tableName(prefix, "trace_projections")+" (id,row_json) VALUES (?,?)", i+20, document)
		require.NoError(t, err)
		var persisted, legacy sql.NullString
		var persistedMismatch, legacyMismatch bool
		predicate := func(expression string) string {
			return "BINARY COALESCE(" + expression + ",'')<>BINARY 'native-trace-metrics-v1'"
		}
		require.NoError(t, db.QueryRow("SELECT "+TraceProjectionMetricsVersionColumn+","+TraceProjectionMetricsVersionExpression+","+predicate(TraceProjectionMetricsVersionColumn)+","+predicate(TraceProjectionMetricsVersionExpression)+" FROM "+tableName(prefix, "trace_projections")+" WHERE id=?", i+20).Scan(&persisted, &legacy, &persistedMismatch, &legacyMismatch))
		require.Equal(t, legacy, persisted)
		require.Equal(t, legacyMismatch, persistedMismatch)
		require.Equal(t, i != 3, persistedMismatch)
	}
	var enabled bool
	var generation int64
	require.NoError(t, db.QueryRow("SELECT enabled,generation FROM "+tableName(prefix, "projection_maintenance")+" WHERE id=1").Scan(&enabled, &generation))
	require.True(t, enabled)
	require.EqualValues(t, 7, generation)
	require.NoError(t, InitializeTraceProjectionSummaries(ctx, db, prefix))
}

func TestMetricsWindowCapabilityRequiresEveryExactStoredColumn(t *testing.T) {
	columns := [][2]string{{TraceProjectionMetadataColumn, TraceProjectionMetadataExpression}, {TraceProjectionMetricsColumn, TraceProjectionMetricsExpression}, {TraceProjectionRowKeysColumn, TraceProjectionRowKeysExpression}, {TraceProjectionOperationPreviewsColumn, TraceProjectionOperationPreviewsExpression}}
	for rejected := range columns {
		for _, kind := range []string{"missing", "ordinary", "virtual", "changed", "exact"} {
			t.Run(fmt.Sprintf("%d_%s", rejected, kind), func(t *testing.T) {
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				defer db.Close()
				for i, column := range columns {
					rows := projectionSummaryColumnRows("longtext", "STORED GENERATED", column[1])
					if i == rejected {
						switch kind {
						case "missing":
							rows = sqlmock.NewRows([]string{"kind", "extra", "expression"})
						case "ordinary":
							rows = projectionSummaryColumnRows("longtext", "", column[1])
						case "virtual":
							rows = projectionSummaryColumnRows("longtext", "VIRTUAL GENERATED", column[1])
						case "changed":
							rows = projectionSummaryColumnRows("longtext", "STORED GENERATED", "'{}'")
						}
					}
					mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", column[0]).WillReturnRows(rows)
					if i == rejected && kind != "exact" {
						break
					}
				}
				ready, err := TraceProjectionMetricsWindowColumnsReady(context.Background(), db, "test")
				require.NoError(t, err)
				require.Equal(t, kind == "exact", ready)
				require.NoError(t, mock.ExpectationsWereMet())
			})
		}
	}
}

func TestProjectionSummaryCancelledDDLRetainsLeaseUntilSafeExpiry(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	for _, column := range traceProjectionSummaryColumns() {
		mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", column[0]).WillReturnError(sql.ErrNoRows)
	}
	expectTraceSummaryLimitDefinition(mock, true)
	expectProjectionSummaryMigrationLease(mock)
	for _, column := range traceProjectionSummaryColumns() {
		mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", column[0]).WillReturnError(sql.ErrNoRows)
	}
	expectTraceSummaryLimitDefinition(mock, true)
	mock.ExpectExec("ALTER TABLE").WillDelayFor(time.Second).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("SET SESSION ob_query_timeout=10000000").WillReturnResult(sqlmock.NewResult(0, 0))
	// A cancelled client cannot prove remote DDL has stopped. Do not release
	// ownership early and permit another migrator while that DDL may still run.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.Error(t, InitializeTraceProjectionSummaries(ctx, db, "test"))
	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	require.NoError(t, mock.ExpectationsWereMet())
}

// Observe the external lease mutation: a network failure cannot establish
// whether the server stopped its ALTER even while the caller context is live.
type projectionSummaryReleaseObserver struct{ called *bool }

func (a projectionSummaryReleaseObserver) Match(driver.Value) bool { *a.called = true; return true }

func TestProjectionSummaryNetworkFailureDoesNotReleaseUnconfirmedDDL(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	for _, column := range traceProjectionSummaryColumns() {
		mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", column[0]).WillReturnError(sql.ErrNoRows)
	}
	expectTraceSummaryLimitDefinition(mock, true)
	expectProjectionSummaryMigrationLease(mock)
	for _, column := range traceProjectionSummaryColumns() {
		mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", column[0]).WillReturnError(sql.ErrNoRows)
	}
	expectTraceSummaryLimitDefinition(mock, true)
	failure := errors.New("connection lost while waiting for ALTER")
	mock.ExpectExec("ALTER TABLE").WillReturnError(failure)
	mock.ExpectExec("SET SESSION ob_query_timeout=10000000").WillReturnResult(sqlmock.NewResult(0, 0))
	released := false
	// Intentionally optional expectation: observe an unsafe mutation if sent.
	mock.ExpectExec("UPDATE .*SET migration_owner='',migration_until=0 WHERE").WithArgs(projectionSummaryReleaseObserver{&released}, int64(7)).WillReturnResult(sqlmock.NewResult(0, 1))
	require.ErrorIs(t, InitializeTraceProjectionSummaries(context.Background(), db, "test"), failure)
	require.False(t, released, "an unconfirmed remote ALTER must retain its bounded lease")
}

func TestTraceProjectorWindowProofIsCompleteAndTransactional(t *testing.T) {
	for _, variant := range []string{"exact", "missing", "duplicate", "virtual", "expression", "type", "null", "error"} {
		t.Run(variant, func(t *testing.T) {
			db, mock, e := sqlmock.New()
			require.NoError(t, e)
			defer db.Close()
			mock.ExpectBegin()
			tx, e := db.Begin()
			require.NoError(t, e)
			rows := sqlmock.NewRows([]string{"COLUMN_NAME", "COLUMN_TYPE", "EXTRA", "GENERATION_EXPRESSION"})
			rows.AddRow(TraceProjectionRowKeysColumn, "longtext", "STORED GENERATED", TraceProjectionRowKeysExpression)
			rows.AddRow(TraceProjectionMetadataColumn, "longtext", "STORED GENERATED", TraceProjectionMetadataExpression)
			rows.AddRow(TraceProjectionOperationPreviewsColumn, "longtext", "STORED GENERATED", TraceProjectionOperationPreviewsExpression)
			name, kind, extra := TraceProjectionMetricsColumn, "longtext", "STORED GENERATED"
			var expr any = TraceProjectionMetricsExpression
			switch variant {
			case "virtual":
				extra = "VIRTUAL GENERATED"
			case "expression":
				expr = TraceProjectionOperationPreviewsExpression
			case "type":
				kind = "text"
			case "null":
				expr = nil
			case "duplicate":
				name = TraceProjectionRowKeysColumn
				expr = TraceProjectionRowKeysExpression
			case "error":
				rows.RowError(1, errors.New("interrupted"))
			}
			if variant != "missing" {
				rows.AddRow(name, kind, extra, expr)
			}
			mock.ExpectQuery("SELECT COLUMN_NAME,COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION FROM information_schema.COLUMNS").WithArgs("test_trace_projections", TraceProjectionMetadataColumn, TraceProjectionMetricsColumn, TraceProjectionRowKeysColumn, TraceProjectionOperationPreviewsColumn).WillReturnRows(rows).RowsWillBeClosed()
			mock.ExpectRollback()
			ready, err := TraceProjectorWindowReady(t.Context(), tx, "test")
			if variant == "error" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, variant == "exact", ready)
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestTracePageSummaryColumnsReady(t *testing.T) {
	for _, variant := range []string{"exact", "missing", "virtual", "duplicate", "truncated"} {
		t.Run(variant, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			rows := sqlmock.NewRows([]string{"COLUMN_NAME", "COLUMN_TYPE", "EXTRA", "GENERATION_EXPRESSION"}).
				AddRow(TraceProjectionContentColumn, "longtext", "STORED GENERATED", TraceProjectionContentExpression)
			name, extra, expr := TraceProjectionMetadataColumn, "STORED GENERATED", TraceProjectionMetadataExpression
			switch variant {
			case "virtual":
				extra = "VIRTUAL GENERATED"
			case "duplicate":
				name, expr = TraceProjectionContentColumn, TraceProjectionContentExpression
			case "truncated":
				expr = expr[:len(expr)-8]
			}
			if variant != "missing" {
				rows.AddRow(name, "longtext", extra, expr)
			}
			mock.ExpectQuery("SELECT COLUMN_NAME,COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION FROM information_schema.COLUMNS").
				WithArgs("test_trace_projections", TraceProjectionMetadataColumn, TraceProjectionContentColumn).
				WillReturnRows(rows).RowsWillBeClosed()
			mock.ExpectRollback()
			ready, err := TracePageSummaryColumnsReady(t.Context(), tx, "test")
			require.NoError(t, err)
			require.Equal(t, variant == "exact", ready)
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
