package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Stored columns may rebuild historical multi-GB projection tables. This is
// maintenance-only work: API/query deadlines and source/wire budgets do not
// inherit it. Ownership outlives the DDL deadline by a cleanup margin.
const TraceProjectionSummaryMigrationTimeout = 15 * time.Minute
const traceProjectionSummaryLeaseDuration = TraceProjectionSummaryMigrationTimeout + 5*time.Minute

const TraceProjectionMetadataColumn = "metadata_json_v1"

// Keep metadata_json_v1 unchanged for upgrades and rollback. This small
// supplement is backfilled under the same lease as the other stored columns.
// It avoids duplicating the full metadata or parsing row_json during a read.
const TraceProjectionRootColumn = "root_evidence_json_v1"
const TraceProjectionRootExpression = "JSON_OBJECT('root_status',JSON_EXTRACT(row_json,'$.root_status'),'root_end_time_unix_nano',JSON_EXTRACT(row_json,'$.root_end_time_unix_nano'),'root_error_marked',JSON_EXTRACT(row_json,'$.root_error_marked'))"

const TraceProjectionMetricsColumn = "metrics_json_v1"
const TraceProjectionMetricsExpression = "JSON_EXTRACT(row_json,'$._metrics')"
const TraceProjectionRowKeysColumn = "row_keys_json_v1"
const TraceProjectionRowKeysExpression = "JSON_KEYS(row_json)"
const TraceProjectionTopicsMaskColumn = "topics_mask_v1"
const TraceProjectionTopicsMaskExpression = "JSON_UNQUOTE(JSON_EXTRACT(row_json,'$._contentIndexV1.mask'))"
const TraceProjectionTopicsSourcesColumn = "topics_sources_v1"
const TraceProjectionTopicsSourcesExpression = "JSON_EXTRACT(row_json,'$._contentIndexV1.sources')"
const TraceProjectionModelsColumn = "observation_models_v1"
const TraceProjectionModelsExpression = "JSON_EXTRACT(row_json,'$._contentIndexV1.models')"
const TraceProjectionContentColumn = "content_json_v1"
const TraceProjectionOperationPreviewsColumn = "operation_previews_json_v1"
const TraceProjectionOperationPreviewsExpression = "JSON_EXTRACT(row_json,'$._operation_previews')"
const TraceProjectionMetricsVersionColumn = "metrics_version_v1"
const TraceProjectionMetricsVersionExpression = "JSON_UNQUOTE(JSON_EXTRACT(row_json,'$._metrics.version'))"
const TraceProjectionContentExpression = "JSON_REMOVE(row_json,'$._operation_previews','$._statistics','$._metrics')"

// These are the canonical list projections. Persist the exact former query
// expressions so JSON parsing happens on publication/backfill, never before a
// list's byte preflight. Generated columns also cover older publisher binaries.
var TraceProjectionMetadataExpression = func() string {
	fields := []string{
		"trace_id", "name", "userId", "session_id", "environment", "environmentSource",
		"start_time_unix_nano", "end_time_unix_nano", "duration_ms", "status_code", "span_count",
		"usage", "coverage", "costCoverage", "reportedUsage", "rootObservationId", "rootSelectionReason", "missingParentIds",
		"input_tokens", "output_tokens", "total_tokens",
		"attributes.gen_ai.span.kind", "attributes.gen_ai.request.model",
		"attributes.gen_ai.usage.input_tokens", "attributes.gen_ai.usage.output_tokens", "attributes.gen_ai.usage.total_tokens",
		"attributes.langfuse.trace.tags", "resource.attributes.ant.agent.env", "resource.attributes.ant.agent.scene",
		"resource.attributes.aivision.agent.id", "resource.attributes.aivision.space.id", "resource.attributes.ant.agent.product",
		"attributes.ant.username", "attributes.gen_ai.tool.call.name", "attributes.gen_ai.operation.name", "attributes.gen_ai.provider.name",
		"_traceTags", "_sceneValues", "_contentComplete",
	}
	values := make([]string, 0, (len(fields)+4)*2)
	for _, field := range fields {
		// Quoted JSON path members address literal dotted keys, rather than
		// interpreting native aliases as nested objects. All keys are constants.
		path, _ := json.Marshal(field)
		values = append(values, "'"+field+"'", "JSON_EXTRACT(row_json,'$."+string(path)+"')")
	}
	// Legacy validators require these canonical keys. Explicit null preserves
	// their shape without selecting a full body; ioPreview is a separate column.
	for _, field := range []string{"attributes.gen_ai.input.messages", "attributes.gen_ai.output.messages", "attributes.gen_ai.tool.call.arguments", "attributes.gen_ai.tool.call.result"} {
		values = append(values, "'"+field+"'", "NULL")
	}
	return "JSON_OBJECT(" + strings.Join(values, ",") + ")"
}()

// Keep NULL for projections written before classification was available.
// A zero mask proves no match. A signed -1 requires source inspection.
func traceProjectionTopicsColumns() [][3]string {
	return [][3]string{
		{TraceProjectionTopicsMaskColumn, "BIGINT", TraceProjectionTopicsMaskExpression},
		{TraceProjectionTopicsSourcesColumn, "LONGTEXT", TraceProjectionTopicsSourcesExpression},
	}
}

func traceProjectionModelsColumn() [3]string {
	return [3]string{TraceProjectionModelsColumn, "LONGTEXT", TraceProjectionModelsExpression}
}

func traceProjectionPageColumns() [][3]string {
	return [][3]string{
		{TraceProjectionMetadataColumn, "LONGTEXT", TraceProjectionMetadataExpression},
		{TraceProjectionContentColumn, "LONGTEXT", TraceProjectionContentExpression},
		{TraceProjectionRootColumn, "LONGTEXT", TraceProjectionRootExpression},
	}
}

func traceProjectionSummaryColumns() [][3]string {
	columns := append(traceProjectionPageColumns(),
		[3]string{TraceProjectionMetricsVersionColumn, "LONGTEXT", TraceProjectionMetricsVersionExpression},
		[3]string{TraceProjectionOperationPreviewsColumn, "LONGTEXT", TraceProjectionOperationPreviewsExpression},
		[3]string{TraceProjectionMetricsColumn, "LONGTEXT", TraceProjectionMetricsExpression},
		[3]string{TraceProjectionRowKeysColumn, "LONGTEXT", TraceProjectionRowKeysExpression},
	)
	columns = append(columns, traceProjectionTopicsColumns()...)
	return append(columns, traceProjectionModelsColumn())
}

func traceProjectionSummaryDefinition(ctx context.Context, db statisticsSchemaReader, prefix string, column [3]string) (bool, bool, error) {
	if !tablePrefixPattern.MatchString(prefix) {
		return false, false, fmt.Errorf("invalid table prefix")
	}
	var kind, extra string
	var expression sql.NullString
	err := db.QueryRowContext(ctx, "SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME=?", prefix+"_trace_projections", column[0]).Scan(&kind, &extra, &expression)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	return projectionDefinitionMatches(kind, extra, expression, column), true, nil
}

func projectionDefinitionMatches(kind, extra string, expression sql.NullString, column [3]string) bool {
	exact := expression.Valid && (SessionTokenGeneratedExpressionMatches(expression.String, column[2]) || SessionTokenGeneratedExpressionMatches(expression.String, strings.ReplaceAll(column[2], `"`, `\"`)))
	kindOK := strings.EqualFold(kind, column[1]) || (column[1] == "BIGINT" && strings.EqualFold(kind, "bigint(20)"))
	return kindOK && strings.ToUpper(strings.Join(strings.Fields(extra), " ")) == "STORED GENERATED" && exact
}

// Query handlers inspect capability inside their snapshot and never run DDL.
// Ordinary/virtual/conflicting columns cannot establish a persisted-size proof.
func TraceProjectionSummaryColumnsReady(ctx context.Context, db statisticsSchemaReader, prefix string) (bool, error) {
	for _, column := range traceProjectionPageColumns() {
		ready, _, err := traceProjectionSummaryDefinition(ctx, db, prefix, column)
		if err != nil || !ready {
			return false, err
		}
	}
	return true, nil
}

// TraceProjectionTopicsReady checks only the topic predicate and its witnesses.
func TraceProjectionTopicsReady(ctx context.Context, db statisticsSchemaReader, prefix string) (bool, error) {
	for _, column := range traceProjectionTopicsColumns() {
		ready, _, err := traceProjectionSummaryDefinition(ctx, db, prefix, column)
		if err != nil || !ready {
			return false, err
		}
	}
	return true, nil
}

// TraceProjectionModelsReady is independent of topic classification. Missing
// model lists stay SQL NULL so older projections cannot prove an exclusion.
func TraceProjectionModelsReady(ctx context.Context, db statisticsSchemaReader, prefix string) (bool, error) {
	ready, _, err := traceProjectionSummaryDefinition(ctx, db, prefix, traceProjectionModelsColumn())
	return ready, err
}

// Supplement enrollment only needs the exact persisted version. It must not
// parse every full canonical document while looking for the next dirty page.
func TraceProjectionMetricsVersionReady(ctx context.Context, db statisticsSchemaReader, prefix string) (bool, error) {
	ready, _, err := traceProjectionSummaryDefinition(ctx, db, prefix, [3]string{TraceProjectionMetricsVersionColumn, "LONGTEXT", TraceProjectionMetricsVersionExpression})
	return ready, err
}

func TraceProjectionOperationPreviewsReady(ctx context.Context, db statisticsSchemaReader, prefix string) (bool, error) {
	ready, _, err := traceProjectionSummaryDefinition(ctx, db, prefix, [3]string{TraceProjectionOperationPreviewsColumn, "LONGTEXT", TraceProjectionOperationPreviewsExpression})
	return ready, err
}

// TraceProjectionRowKeysReady verifies the presence proof for metadata-only
// keyword matching without requiring the unrelated metrics columns.
func TraceProjectionRowKeysReady(ctx context.Context, db statisticsSchemaReader, prefix string) (bool, error) {
	ready, _, err := traceProjectionSummaryDefinition(ctx, db, prefix, [3]string{TraceProjectionRowKeysColumn, "LONGTEXT", TraceProjectionRowKeysExpression})
	return ready, err
}

// Metrics recovery needs both complete observations and a presence proof: the
// existing metadata object intentionally supplies null for absent fields.
func TraceProjectionMetricsWindowColumnsReady(ctx context.Context, db statisticsSchemaReader, prefix string) (bool, error) {
	for _, column := range metricsWindowDefinitions() {
		ready, _, err := traceProjectionSummaryDefinition(ctx, db, prefix, column)
		if err != nil || !ready {
			return false, err
		}
	}
	return true, nil
}

// The shared lease coordinates additive DDL with maintenance/statistics work
// while unexpired. Expiry does not prove a remote ALTER has stopped.
// ALTER backfills existing projections without invalidating their revisions,
// coverage, or the durable operator OFF state. Conflicting columns are retained.
func InitializeTraceProjectionSummaries(ctx context.Context, db *sql.DB, prefix string) error {
	ctx, cancel := context.WithTimeout(ctx, TraceProjectionSummaryMigrationTimeout)
	defer cancel()
	missing := false
	for _, column := range traceProjectionSummaryColumns() {
		ready, exists, err := traceProjectionSummaryDefinition(ctx, db, prefix, column)
		if err != nil {
			return err
		}
		if exists && !ready {
			return fmt.Errorf("incompatible projection summary column %s", column[0])
		}
		missing = missing || !ready
	}
	limitMissing, err := traceSummaryLimitMissing(ctx, db, prefix)
	if err != nil {
		return err
	}
	if !missing && !limitMissing {
		return nil
	}
	table, err := projectionMaintenanceTable(prefix)
	if err != nil {
		return err
	}
	var generation int64
	err = db.QueryRowContext(ctx, "SELECT generation FROM "+table+" WHERE id=1 AND enabled=TRUE AND suspended=FALSE AND rebuild_required=FALSE AND schema_version=?", ProjectionSchemaVersion).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	owner, err := newProjectionCleanupOwner()
	if err != nil {
		return err
	}
	result, err := db.ExecContext(ctx, "UPDATE "+table+fmt.Sprintf(" SET migration_owner=?,migration_until=UNIX_TIMESTAMP()+%d WHERE", int64(traceProjectionSummaryLeaseDuration/time.Second))+" id=1 AND enabled=TRUE AND suspended=FALSE AND rebuild_required=FALSE AND schema_version=? AND generation=? AND migration_until<UNIX_TIMESTAMP()", owner, ProjectionSchemaVersion, generation)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("projection summary additive migration lease unavailable")
	}
	ddlStarted, ddlCompleted := false, false
	defer func() {
		// Cancellation or a connection error does not prove the server has
		// stopped an ALTER. Retain the lease instead of releasing it early
		// unless the server acknowledged completion. Its TTL is coordination,
		// not a server-side DDL deadline or proof of termination.
		if ddlStarted && !ddlCompleted {
			return
		}
		releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer releaseCancel()
		_, _ = db.ExecContext(releaseCtx, "UPDATE "+table+" SET migration_owner='',migration_until=0 WHERE id=1 AND migration_owner=? AND generation=?", owner, generation)
	}()
	return withProjectionMigrationTimeout(ctx, db, TraceProjectionSummaryMigrationTimeout, func(conn *sql.Conn) error {
		additions := []string{}
		for _, column := range traceProjectionSummaryColumns() {
			ready, exists, err := traceProjectionSummaryDefinition(ctx, conn, prefix, column)
			if err != nil {
				return err
			}
			if ready {
				continue
			}
			if exists {
				return fmt.Errorf("incompatible projection summary column %s", column[0])
			}
			additions = append(additions, "ADD COLUMN "+column[0]+" "+column[1]+" GENERATED ALWAYS AS ("+column[2]+") STORED")
		}
		limitMissing, err := traceSummaryLimitMissing(ctx, conn, prefix)
		if err != nil {
			return err
		}
		if len(additions) > 0 {
			// These expressions depend only on row_json. Add all missing columns
			// together so an upgrade backfills the existing table once, after
			// every existing definition has been rechecked under the lease.
			ddlStarted = true
			if _, err := conn.ExecContext(ctx, "ALTER TABLE "+tableName(prefix, "trace_projections")+" "+strings.Join(additions, ",")); err != nil {
				return err
			}
			ddlCompleted = true
		}
		if limitMissing {
			// Use the same lease as the projection columns, including when an
			// existing table needs only the nullable source marker. An uncertain
			// second ALTER must retain ownership even after a successful first.
			ddlStarted, ddlCompleted = true, false
			if _, err := conn.ExecContext(ctx, "ALTER TABLE "+tableName(prefix, "trace_sources")+" ADD COLUMN summary_limit_v1 VARCHAR(96) DEFAULT NULL"); err != nil {
				return err
			}
			ddlCompleted = true
			missing, err := traceSummaryLimitMissing(ctx, conn, prefix)
			if err != nil {
				return err
			}
			if missing {
				return fmt.Errorf("trace source column read-back failed: %s", traceSummaryLimitColumn)
			}
		}
		for _, column := range traceProjectionSummaryColumns() {
			ready, _, err := traceProjectionSummaryDefinition(ctx, conn, prefix, column)
			if err != nil {
				return err
			}
			if !ready {
				return fmt.Errorf("projection summary column read-back failed: %s", column[0])
			}
		}
		return nil
	})
}

func metricsWindowDefinitions() [][3]string {
	return [][3]string{
		{TraceProjectionMetadataColumn, "LONGTEXT", TraceProjectionMetadataExpression},
		{TraceProjectionMetricsColumn, "LONGTEXT", TraceProjectionMetricsExpression},
		{TraceProjectionRowKeysColumn, "LONGTEXT", TraceProjectionRowKeysExpression},
		{TraceProjectionOperationPreviewsColumn, "LONGTEXT", TraceProjectionOperationPreviewsExpression},
	}
}

// TraceProjectorWindowReady checks exactly the same stored column definitions
// as TraceProjectionMetricsWindowColumnsReady. One lookup inside this dirty
// scan's snapshot avoids three metadata round trips per projector batch.
// Never reuse this proof in a later transaction or across table prefixes.
func TraceProjectorWindowReady(ctx context.Context, tx *sql.Tx, prefix string) (bool, error) {
	return projectionDefinitionsReady(ctx, tx, prefix, metricsWindowDefinitions())
}

// TracePageSummaryColumnsReady verifies the same two stored definitions as
// TraceProjectionSummaryColumnsReady in one lookup in the page's snapshot.
func TracePageSummaryColumnsReady(ctx context.Context, tx *sql.Tx, prefix string) (bool, error) {
	return projectionDefinitionsReady(ctx, tx, prefix, traceProjectionSummaryColumns()[:2])
}

func projectionDefinitionsReady(ctx context.Context, tx *sql.Tx, prefix string, required [][3]string) (bool, error) {
	if !tablePrefixPattern.MatchString(prefix) {
		return false, fmt.Errorf("invalid table prefix")
	}
	missing := make(map[string][3]string, len(required))
	args := []any{prefix + "_trace_projections"}
	for _, col := range required {
		missing[col[0]] = col
		args = append(args, col[0])
	}
	query := "SELECT COLUMN_NAME,COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME IN (" + strings.TrimSuffix(strings.Repeat("?,", len(required)), ",") + ")"
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	valid := true
	for rows.Next() {
		var name, kind, extra string
		var expression sql.NullString
		if err := rows.Scan(&name, &kind, &extra, &expression); err != nil {
			return false, err
		}
		key := strings.ToLower(name)
		col, found := missing[key]
		if !found || !projectionDefinitionMatches(kind, extra, expression, col) {
			valid = false
		}
		delete(missing, key)
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	return valid && len(missing) == 0, nil
}
