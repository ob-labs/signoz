package ingest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// A non-NULL value proves a deterministic refusal by the v1 compact source
// budget, only when it exactly equals "<maintenance generation>:<source revision>"
// on a dirty, valid source. Raw-body limits and transient errors are not proofs.
// A policy change that invalidates these decisions needs a new column version.
const traceSummaryLimitColumn = "summary_limit_v1"

func traceSummaryLimitDefinition(ctx context.Context, db statisticsSchemaReader, prefix string) (ready, exists bool, err error) {
	if !tablePrefixPattern.MatchString(prefix) {
		return false, false, fmt.Errorf("invalid table prefix")
	}
	var kind, nullable, extra string
	var defaultValue, expression sql.NullString
	err = db.QueryRowContext(ctx, "SELECT COLUMN_TYPE,IS_NULLABLE,COLUMN_DEFAULT,EXTRA,GENERATION_EXPRESSION FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME=?", prefix+"_trace_sources", traceSummaryLimitColumn).Scan(&kind, &nullable, &defaultValue, &extra, &expression)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	return strings.EqualFold(kind, "varchar(96)") && nullable == "YES" && !defaultValue.Valid && extra == "" && expression.String == "", true, nil
}

// TraceSummaryLimitReady checks optional storage without changing older tables.
func TraceSummaryLimitReady(ctx context.Context, tx *sql.Tx, prefix string) (bool, error) {
	ready, _, err := traceSummaryLimitDefinition(ctx, tx, prefix)
	return ready, err
}

func traceSummaryLimitMissing(ctx context.Context, db statisticsSchemaReader, prefix string) (bool, error) {
	ready, exists, err := traceSummaryLimitDefinition(ctx, db, prefix)
	if exists && !ready {
		return false, fmt.Errorf("incompatible trace source column %s", traceSummaryLimitColumn)
	}
	return !ready, err
}

// RecordTraceSummaryLimit stores a refusal computed in a completed read snapshot.
// Never enroll a missing source, publish a projection, or change the dirty bit.
// A stale observation, suspended maintenance or absent storage returns false.
func RecordTraceSummaryLimit(ctx context.Context, db *sql.DB, prefix, org, space, trace string, generation, revision int64) (bool, error) {
	if generation < 1 || revision < 1 || org == "" || space == "" || trace == "" {
		return false, fmt.Errorf("invalid trace summary limit scope or version")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if ready, err := TraceSummaryLimitReady(ctx, tx, prefix); err != nil || !ready {
		return false, err
	}
	enabled, current, err := LockProjectionMaintenance(ctx, tx, prefix)
	if err != nil || !enabled || current != generation {
		return false, err
	}
	// Use the same maintenance -> source lock order as ingestion. Exact comparisons
	// disambiguate keys with trailing spaces even under utf8mb4_bin.
	table := tableName(prefix, "trace_sources")
	const where = "org_id=? AND space_id=? AND trace_id=? AND BINARY org_id=BINARY ? AND BINARY space_id=BINARY ? AND BINARY trace_id=BINARY ? AND source_revision=? AND scope_valid=TRUE AND dirty=TRUE"
	args := []any{org, space, trace, org, space, trace, revision}
	var existing sql.NullString
	err = tx.QueryRowContext(ctx, "SELECT summary_limit_v1 FROM "+table+" WHERE "+where+" FOR UPDATE", args...).Scan(&existing)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	value := fmt.Sprintf("%d:%d", generation, revision)
	if existing.String != value {
		result, err := tx.ExecContext(ctx, "UPDATE "+table+" SET summary_limit_v1=? WHERE "+where, append([]any{value}, args...)...)
		if err != nil {
			return false, err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return false, err
		}
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
