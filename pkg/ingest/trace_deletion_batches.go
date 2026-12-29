package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

const traceCoordinationBatchSize = 200

func traceKeysSQL(keys []traceSourceKey) (string, []any) {
	args := make([]any, 0, len(keys)*3)
	for _, key := range keys {
		args = append(args, key.OrgID, key.SpaceID, key.TraceID)
	}
	placeholders := strings.TrimSuffix(strings.Repeat("(?,?,?),", len(keys)), ",")
	return "(org_id,space_id,trace_id) IN (" + placeholders + ")", args
}

func storedTraceKeysSQL(keys []traceSourceKey) (string, []any) {
	candidates, args := traceKeysSQL(keys)
	return candidates + " AND " + exactTraceKeysSQL(len(keys)), append(args, args...)
}

func exactTraceKeysSQL(count int) string {
	placeholders := strings.TrimSuffix(strings.Repeat("(BINARY ?,BINARY ?,BINARY ?),", count), ",")
	return "(BINARY org_id,BINARY space_id,BINARY trace_id) IN (" + placeholders + ")"
}

func (s traceDeletionStore) lockTraceKeys(ctx context.Context, tx *sql.Tx, keys []traceSourceKey) (map[traceSourceKey]traceOwnership, error) {
	return s.lockTraceKeysWithFloors(ctx, tx, keys, nil)
}

// A projection publisher needs revision_floor from the same locked rows.
// Keep the ingest path's original select and wire shape.
func (s traceDeletionStore) lockTraceKeysWithFloors(ctx context.Context, tx *sql.Tx, keys []traceSourceKey, floors map[traceSourceKey]int64) (map[traceSourceKey]traceOwnership, error) {
	columns := "org_id,space_id,trace_id,provenance"
	if floors != nil {
		columns += ",revision_floor"
	}
	states := make(map[traceSourceKey]traceOwnership, len(keys))
	for start := 0; start < len(keys); start += traceCoordinationBatchSize {
		batch := keys[start:min(start+traceCoordinationBatchSize, len(keys))]
		predicate, args := traceKeysSQL(batch)
		// Multi-value upsert visits these sorted keys in the same order as
		// independent writes. Locks remain held across chunk boundaries.
		rowsSQL := strings.TrimSuffix(strings.Repeat("(?,?,?,'')"+",", len(batch)), ",")
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+s.table(ownershipDeletionTable)+" (org_id,space_id,trace_id,provenance) VALUES "+rowsSQL+" ON DUPLICATE KEY UPDATE trace_id=VALUES(trace_id)", args...); err != nil {
			return nil, err
		}
		rows, err := tx.QueryContext(ctx, "SELECT "+columns+" FROM "+s.table(ownershipDeletionTable)+" WHERE "+predicate+" ORDER BY org_id,space_id,trace_id FOR UPDATE", args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var key traceSourceKey
			var encoded string
			var owner traceOwnership
			if floors == nil {
				err = rows.Scan(&key.OrgID, &key.SpaceID, &key.TraceID, &encoded)
			} else {
				var floor int64
				err = rows.Scan(&key.OrgID, &key.SpaceID, &key.TraceID, &encoded, &floor)
				if err == nil {
					if _, exists := floors[key]; exists || floor < 0 {
						rows.Close()
						return nil, errTraceDeletionInvalid
					}
					floors[key] = floor
				}
			}
			if err == nil && encoded != "" {
				err = json.Unmarshal([]byte(encoded), &owner)
			}
			if err != nil {
				rows.Close()
				return nil, err
			}
			states[key] = owner
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return states, nil
}

func (s traceDeletionStore) readTraceMarkers(ctx context.Context, tx *sql.Tx, keys []traceSourceKey) (map[traceSourceKey]map[string]bool, error) {
	result := map[traceSourceKey]map[string]bool{}
	for start := 0; start < len(keys); start += traceCoordinationBatchSize {
		batch := keys[start:min(start+traceCoordinationBatchSize, len(keys))]
		predicate, args := traceKeysSQL(batch)
		rows, err := tx.QueryContext(ctx, "SELECT org_id,space_id,trace_id,agent_id FROM "+s.table(markerDeletionTable)+" WHERE "+predicate+" FOR UPDATE", args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var key traceSourceKey
			var agent string
			if err = rows.Scan(&key.OrgID, &key.SpaceID, &key.TraceID, &agent); err != nil {
				rows.Close()
				return nil, err
			}
			if result[key] == nil {
				result[key] = map[string]bool{}
			}
			result[key][agent] = true
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (s traceDeletionStore) retainedTraceTables(ctx context.Context, tx *sql.Tx) ([]string, error) {
	tables := []string{"traces", "logs", "trace_media", "trace_media_original", evidenceDeletionTable}
	// Pre-epoch projections may remain readable after a raw-only cleanup.
	// Discover the content-bearing table without enrolling or rebuilding it.
	var projectionColumns int
	err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME IN ('org_id','space_id','trace_id','row_json','preview_json')", s.prefix+"_trace_projections").Scan(&projectionColumns)
	if err != nil {
		return nil, err
	}
	if projectionColumns == 5 {
		tables = append(tables, "trace_projections")
	}
	return tables, nil
}

func (s traceDeletionStore) retainedTraceKeys(ctx context.Context, tx *sql.Tx, keys []traceSourceKey, w1 bool) (map[traceSourceKey]bool, error) {
	if !w1 || len(keys) != 1 || !w1BatchedProbesEnabled() {
		return s.findRetainedTraceKeys(ctx, tx, keys, false)
	}
	// The writer only needs to know whether the unseen key has any retained
	// content. Keep discovery in this transaction and let each table compare
	// the bound key under its own collation. A physical alias must also mark
	// the requested key incomplete. Exact evidence and purge scans stay separate.
	tables, err := s.retainedTraceTables(ctx, tx)
	if err != nil {
		return nil, err
	}
	key := keys[0]
	checks := make([]string, 0, len(tables))
	args := make([]any, 0, 3*len(tables))
	for _, table := range tables {
		checks = append(checks, "EXISTS(SELECT 1 FROM "+s.table(table)+" WHERE "+deletionTraceWhere+")")
		args = append(args, key.OrgID, key.SpaceID, key.TraceID)
	}
	var hit int
	if err := tx.QueryRowContext(ctx, "SELECT "+strings.Join(checks, " OR "), args...).Scan(&hit); err != nil {
		return nil, err
	}
	retained := map[traceSourceKey]bool{}
	if hit != 0 {
		retained[key] = true
	}
	return retained, nil
}

func (s traceDeletionStore) findRetainedTraceKeys(ctx context.Context, tx *sql.Tx, keys []traceSourceKey, exact bool, extraTables ...string) (map[traceSourceKey]bool, error) {
	result := map[traceSourceKey]bool{}
	if len(keys) == 0 {
		return result, nil
	}
	tables, err := s.retainedTraceTables(ctx, tx)
	if err != nil {
		return nil, err
	}
	tables = append(tables, extraTables...)
	for start := 0; start < len(keys); start += traceCoordinationBatchSize {
		batch := keys[start:min(start+traceCoordinationBatchSize, len(keys))]
		predicate, args := traceKeysSQL(batch)
		if exact {
			predicate, args = storedTraceKeysSQL(batch)
		}
		// Trace coordination locks already cover all supported writers. A
		// currently retained compatibility row is only evidence of incomplete
		// history, never affirmative ownership.
		//
		// Every compatibility table is read in one statement. The maintenance
		// fence stays held until this transaction commits, so one round trip
		// per table would extend the lock by the whole compatibility scan.
		retained := make([]map[traceSourceKey]bool, len(tables))
		var rows *sql.Rows
		if len(tables) > 0 {
			branches := make([]string, 0, len(tables))
			branchArgs := make([]any, 0, len(tables)*len(args))
			for index, table := range tables {
				branches = append(branches, "SELECT DISTINCT "+strconv.Itoa(index)+" AS source, BINARY org_id,BINARY space_id,BINARY trace_id FROM "+s.table(table)+" WHERE "+predicate)
				branchArgs = append(branchArgs, args...)
			}
			rows, err = tx.QueryContext(ctx, strings.Join(branches, " UNION ALL "), branchArgs...)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var source int
				var key traceSourceKey
				if err = rows.Scan(&source, &key.OrgID, &key.SpaceID, &key.TraceID); err != nil {
					rows.Close()
					return nil, err
				}
				if source < 0 || source >= len(retained) {
					rows.Close()
					return nil, fmt.Errorf("unexpected retained key source %d", source)
				}
				if retained[source] == nil {
					retained[source] = map[traceSourceKey]bool{}
				}
				retained[source][key] = true
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return nil, err
			}
		}
		// Tables keep their order: the collation attribution below must see
		// exactly the keys that earlier tables already established.
		for index, table := range tables {
			found := len(retained[index]) > 0
			for key := range retained[index] {
				result[key] = true
			}
			if !found || exact {
				continue
			}
			// The index comparison may match stored bytes different from the
			// requested key. Ask this table's collation to attribute those
			// matches. Batches of entirely new keys need no extra lookups.
			checks := make([]string, 0, len(batch))
			checkArgs := make([]any, 0, 4*len(batch))
			for i, key := range batch {
				if !result[key] {
					checks = append(checks, "SELECT CAST(? AS SIGNED) WHERE EXISTS(SELECT 1 FROM "+s.table(table)+" WHERE "+deletionTraceWhere+")")
					checkArgs = append(checkArgs, i, key.OrgID, key.SpaceID, key.TraceID)
				}
			}
			if len(checks) == 0 {
				continue
			}
			rows, err = tx.QueryContext(ctx, strings.Join(checks, " UNION ALL "), checkArgs...)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var index int
				if err = rows.Scan(&index); err != nil {
					rows.Close()
					return nil, err
				}
				result[batch[index]] = true
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return nil, err
			}
		}
	}
	return result, nil
}

func (s traceDeletionStore) saveTraceOwnershipBatch(ctx context.Context, tx *sql.Tx, keys []traceSourceKey, states map[traceSourceKey]traceOwnership) error {
	for start := 0; start < len(keys); start += traceCoordinationBatchSize {
		batch := keys[start:min(start+traceCoordinationBatchSize, len(keys))]
		args := make([]any, 0, 4*len(batch))
		for _, key := range batch {
			meta, err := json.Marshal(states[key])
			if err != nil {
				return err
			}
			args = append(args, key.OrgID, key.SpaceID, key.TraceID, string(meta))
		}
		rowsSQL := strings.TrimSuffix(strings.Repeat("(?,?,?,?),", len(batch)), ",")
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+s.table(ownershipDeletionTable)+" (org_id,space_id,trace_id,provenance) VALUES "+rowsSQL+" ON DUPLICATE KEY UPDATE provenance=VALUES(provenance)", args...); err != nil {
			return err
		}
	}
	return nil
}
