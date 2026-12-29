package ingest

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

const (
	w1TraceTable = "trace_ingest_w1"
	w1SpanTable  = "span_ingest_w1"
)

func ensureW1WriteSchema(ctx context.Context, db *sql.DB, prefix string) error {
	if !tablePrefixPattern.MatchString(prefix) {
		return fmt.Errorf("invalid table prefix")
	}
	for _, statement := range []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
 org_id VARCHAR(255) NOT NULL, space_id VARCHAR(255) NOT NULL, trace_id VARCHAR(32) NOT NULL,
 write_revision BIGINT UNSIGNED NOT NULL, min_timestamp BIGINT UNSIGNED NOT NULL, max_timestamp BIGINT UNSIGNED NOT NULL,
 normalized_bytes BIGINT UNSIGNED NOT NULL, accepted_spans BIGINT UNSIGNED NOT NULL,
 rejected_spans BIGINT UNSIGNED NOT NULL,
 agent_uuid VARCHAR(255) NOT NULL, user_id VARCHAR(255) NOT NULL, agent_product VARCHAR(255) NOT NULL,
 PRIMARY KEY (org_id,space_id,trace_id)
 ) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`, tableName(prefix, w1TraceTable)),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
 org_id VARCHAR(255) NOT NULL, space_id VARCHAR(255) NOT NULL, trace_id VARCHAR(32) NOT NULL,
 span_id VARCHAR(16) NOT NULL, timestamp BIGINT UNSIGNED NOT NULL, normalized_bytes BIGINT UNSIGNED NOT NULL, input_sha256 CHAR(64) NOT NULL,
 PRIMARY KEY (org_id,space_id,trace_id,span_id), KEY idx_span_time (org_id,space_id,trace_id,timestamp)
 ) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`, tableName(prefix, w1SpanTable)),
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("ensure W1 write schema: %w", err)
		}
	}
	return verifyW1WriteSchema(ctx, db, prefix)
}

func verifyW1WriteSchema(ctx context.Context, db *sql.DB, prefix string) error {
	varchar := func(name string, size int64) w1ColumnSpec {
		return w1ColumnSpec{name: name, kind: "varchar", size: size}
	}
	uint64Column := func(name string) w1ColumnSpec {
		return w1ColumnSpec{name: name, kind: "bigint", unsigned: true}
	}
	keys := []w1ColumnSpec{varchar("org_id", 255), varchar("space_id", 255), varchar("trace_id", 32)}
	columns := map[string][]w1ColumnSpec{
		w1TraceTable: append(append([]w1ColumnSpec{}, keys...),
			uint64Column("write_revision"), uint64Column("min_timestamp"), uint64Column("max_timestamp"), uint64Column("normalized_bytes"),
			uint64Column("accepted_spans"), uint64Column("rejected_spans"),
			varchar("agent_uuid", 255), varchar("user_id", 255), varchar("agent_product", 255)),
		w1SpanTable: append(append([]w1ColumnSpec{}, keys...), varchar("span_id", 16), uint64Column("timestamp"),
			uint64Column("normalized_bytes"), w1ColumnSpec{name: "input_sha256", kind: "char", size: 64}),
	}
	indexes := map[string]map[string]string{
		w1TraceTable: {"PRIMARY": "org_id,space_id,trace_id"},
		w1SpanTable:  {"PRIMARY": "org_id,space_id,trace_id,span_id", "idx_span_time": "org_id,space_id,trace_id,timestamp"},
	}
	ready, err := verifyW1Tables(ctx, db, prefix, columns, indexes)
	if err != nil {
		return err
	}
	if !ready {
		return fmt.Errorf("W1 write schema fingerprint mismatch")
	}
	return nil
}

type w1ColumnSpec struct {
	name, kind string
	size       int64
	unsigned   bool
}

func verifyW1Tables(ctx context.Context, db *sql.DB, prefix string, specs map[string][]w1ColumnSpec, indexes map[string]map[string]string) (bool, error) {
	for suffix, expected := range specs {
		table := prefix + "_" + suffix
		var coll string
		err := db.QueryRowContext(ctx, "SELECT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?", table).Scan(&coll)
		if err == sql.ErrNoRows {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !strings.EqualFold(coll, "utf8mb4_bin") {
			return false, nil
		}
		rows, err := db.QueryContext(ctx, "SELECT COLUMN_NAME,DATA_TYPE,CHARACTER_MAXIMUM_LENGTH,IS_NULLABLE,COLUMN_TYPE,COLLATION_NAME,EXTRA FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?", table)
		if err != nil {
			return false, err
		}
		found := map[string]w1ColumnSpec{}
		nullable := map[string]string{}
		collations := map[string]sql.NullString{}
		extras := map[string]string{}
		for rows.Next() {
			var name, kind, nullability, columnType string
			var size sql.NullInt64
			var collation sql.NullString
			var extra string
			if err = rows.Scan(&name, &kind, &size, &nullability, &columnType, &collation, &extra); err != nil {
				rows.Close()
				return false, err
			}
			found[name] = w1ColumnSpec{name, strings.ToLower(kind), size.Int64, strings.Contains(strings.ToLower(columnType), "unsigned")}
			nullable[name] = nullability
			collations[name] = collation
			extras[name] = extra
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return false, err
		}
		if len(found) != len(expected) {
			return false, nil
		}
		for _, want := range expected {
			got, ok := found[want.name]
			if !ok || got.kind != want.kind || got.size != want.size || got.unsigned != want.unsigned || nullable[want.name] != "NO" || extras[want.name] != "" || ((want.kind == "varchar" || want.kind == "char") && (!collations[want.name].Valid || !strings.EqualFold(collations[want.name].String, "utf8mb4_bin"))) {
				return false, nil
			}
		}
		rows, err = db.QueryContext(ctx, "SELECT INDEX_NAME,SEQ_IN_INDEX,COLUMN_NAME,NON_UNIQUE,SUB_PART FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? ORDER BY INDEX_NAME,SEQ_IN_INDEX", table)
		if err != nil {
			return false, err
		}
		gotIdx := map[string][]string{}
		unique := map[string]bool{}
		for rows.Next() {
			var name, col string
			var seq, nonunique int
			var subpart sql.NullInt64
			if err = rows.Scan(&name, &seq, &col, &nonunique, &subpart); err != nil {
				rows.Close()
				return false, err
			}
			if seq != len(gotIdx[name])+1 || subpart.Valid {
				rows.Close()
				return false, nil
			}
			gotIdx[name] = append(gotIdx[name], col)
			unique[name] = nonunique == 0
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return false, err
		}
		// Additional non-unique access paths are harmless, but an unrecognized
		// UNIQUE constraint changes INSERT conflict semantics and is incompatible.
		for name, isUnique := range unique {
			if isUnique && name != "PRIMARY" {
				return false, nil
			}
		}
		for name, cols := range indexes[suffix] {
			if strings.Join(gotIdx[name], ",") != cols || unique[name] != (name == "PRIMARY") {
				return false, nil
			}
		}
	}
	return true, nil
}

// Probe once at startup. Enabling/disabling the profile requires a coordinated
// writer cutover. An older binary cannot participate in this fence.
func hasW1Ledger(ctx context.Context, db *sql.DB, prefix string) (bool, error) {
	var n int
	err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (?,?)", prefix+"_"+w1TraceTable, prefix+"_"+w1SpanTable).Scan(&n)
	if err == nil && n == 1 {
		return false, fmt.Errorf("incomplete trace write ledger")
	}
	return n == 2, err
}
func invalidateW1Ledger(ctx context.Context, tx *sql.Tx, prefix string, key traceSourceKey) error {
	for _, suffix := range []string{w1TraceTable, w1SpanTable} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+tableName(prefix, suffix)+" WHERE "+deletionTraceWhere, key.OrgID, key.SpaceID, key.TraceID); err != nil {
			return err
		}
	}
	return nil
}
