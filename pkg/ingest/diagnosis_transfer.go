package ingest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// A transfer only ever mutates one complete, scoped group at a time. The
// transaction contains the checkpoint as well as any changes to raw rows,
// location metadata, projection eligibility and statistics for the group.
func (m *storageMigration) forward(ctx context.Context, r *migrationReport, v *inventory) error {
	if r.Stage == "reserved" {
		if err := m.prepare(ctx, r); err != nil {
			return err
		}
	}
	if r.Stage == "copying" {
		if err := m.transfer(ctx, r, v.groups); err != nil {
			return err
		}
		if err := m.reconcile(ctx, v, false); err != nil {
			return err
		}
		if err := m.advance(ctx, r, "cleaning"); err != nil {
			return err
		}
	}
	if r.Stage != "cleaning" {
		return errors.New("unexpected forward stage")
	}
	if err := m.transfer(ctx, r, v.groups); err != nil {
		return err
	}
	if err := m.reconcile(ctx, v, true); err != nil {
		return err
	}
	if err := m.clearPrepared(ctx); err != nil {
		return err
	}
	if err := m.checkLock(ctx); err != nil {
		return err
	}
	if err := m.stop("verified"); err != nil {
		return err
	}
	return m.publish(ctx, r, diagnosisSplit, "done", v.deletedLinks)
}

func (m *storageMigration) reconcile(ctx context.Context, v *inventory, clean bool) error {
	check, err := m.inventory(ctx, clean)
	if err != nil {
		return err
	}
	if check.blocked != 0 || check.plan != m.plan {
		return errors.New("frozen history changed")
	}
	// Compare the complete set, including all older feedback versions. Counts
	// alone would accept a missing version and an unrelated replacement.
	outputs, err := m.readOutputs(ctx, nil)
	if err != nil {
		return err
	}
	if len(outputs) != len(v.groups) {
		return errors.New("unexpected output groups")
	}
	// The legacy and result tables need not sort distinct keys the same way.
	expectedGroups := make(map[traceSourceKey][]historyEvent, len(v.groups))
	for _, g := range v.groups {
		expectedGroups[g.key] = g.events
	}
	for _, group := range outputs {
		expected, ok := expectedGroups[group.key]
		if !ok || len(group.events) != len(expected) {
			return errors.New("output key set mismatch")
		}
		delete(expectedGroups, group.key)
		for j, e := range group.events {
			if e.digest != expected[j].digest {
				return errors.New("output content mismatch")
			}
		}
	}
	expected := map[traceEvidenceArtifact]bool{}
	for _, g := range v.groups {
		if !g.mixed {
			expected[traceEvidenceArtifact{trace: g.key}] = true
			continue
		}
		for _, e := range g.events {
			expected[traceEvidenceArtifact{g.key, e.span}] = true
		}
	}
	loc, err := m.db.QueryContext(ctx, "SELECT org_id,space_id,trace_id,span_id FROM "+m.table("diagnosis_mixed"))
	if err != nil {
		return err
	}
	defer loc.Close()
	for loc.Next() {
		var key traceEvidenceArtifact
		if err := loc.Scan(&key.trace.OrgID, &key.trace.SpaceID, &key.trace.TraceID, &key.span); err != nil {
			return err
		}
		if !expected[key] {
			return errors.New("unexpected historical location")
		}
		delete(expected, key)
	}
	if err := loc.Err(); err != nil {
		return err
	}
	if len(expected) > 0 {
		return errors.New("missing historical location")
	}
	if clean {
		var retained int
		if err := m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+m.table("traces")+" b JOIN "+m.table("diagnosis_mixed")+" m ON b.org_id=m.org_id AND b.space_id=m.space_id AND b.trace_id=m.trace_id AND m.span_id=''").Scan(&retained); err != nil {
			return err
		}
		if retained != 0 {
			return errors.New("late write to retired trace")
		}
	}
	return m.verifyLocations(ctx, true)
}

func (m *storageMigration) verifyLocations(ctx context.Context, comparePayload bool) error {
	// Empty span IDs reserve output-only trace IDs. Nonempty IDs identify the
	// exact originals in genuine mixed traces, independently of ID collisions.
	invalid := "b.span_id IS NULL OR o.span_id IS NULL"
	if comparePayload {
		invalid += " OR BINARY b.payload<>BINARY o.payload OR BINARY b.attributes<>BINARY o.attributes OR BINARY b.resource_attributes<>BINARY o.resource_attributes"
	}
	var missing int64
	err := m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+m.table("diagnosis_mixed")+" m LEFT JOIN "+m.table("traces")+" b USING(org_id,space_id,trace_id,span_id) LEFT JOIN "+m.table("diagnosis_outputs")+" o USING(org_id,space_id,trace_id,span_id) WHERE m.span_id<>'' AND ("+invalid+")").Scan(&missing)
	if err != nil {
		return err
	}
	if missing != 0 {
		return errors.New("missing or conflicting mixed copy")
	}
	return nil
}

// Result keys use utf8mb4_bin. Match each business column's comparison
// rules when projecting them back into the legacy key space.
type businessCollations map[string]string

func (m *storageMigration) businessCollations(ctx context.Context) (businessCollations, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT COLUMN_NAME,COLLATION_NAME FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME IN ('org_id','space_id','trace_id','span_id')`, m.prefix+"_traces")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns := businessCollations{}
	for rows.Next() {
		var name, collation string
		if err := rows.Scan(&name, &collation); err != nil {
			return nil, err
		}
		if !tablePrefixPattern.MatchString(name) || !tablePrefixPattern.MatchString(collation) {
			return nil, errors.New("invalid destination key metadata")
		}
		columns[name] = collation
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, name := range []string{"org_id", "space_id", "trace_id", "span_id"} {
		if columns[name] == "" {
			return nil, errors.New("incomplete destination key metadata")
		}
	}
	return columns, nil
}

func (c businessCollations) spanJoin() string {
	var conditions []string
	for _, name := range []string{"org_id", "space_id", "trace_id", "span_id"} {
		conditions = append(conditions, "b."+name+"=o."+name+" COLLATE "+c[name])
	}
	return strings.Join(conditions, " AND ")
}

// readGroup locks all spans under one trace key. Find every spelling of a
// key that would make that read cross a byte-exact identity boundary, even
// when the span IDs differ. Only the key columns participate in this scan.
func (m *storageMigration) traceKeyAliases(ctx context.Context, c businessCollations) (map[traceSourceKey]bool, error) {
	keys := "SELECT org_id,space_id,trace_id FROM " + m.table("traces")
	if c != nil {
		// Once copying has finished, all results are in the split table.
		// Two outputs can collide on restore even with no business rows.
		keys = fmt.Sprintf(`SELECT org_id COLLATE %s AS org_id, space_id COLLATE %s AS space_id,
 trace_id COLLATE %s AS trace_id FROM %s`, c["org_id"], c["space_id"], c["trace_id"], m.table("diagnosis_outputs"))
	}
	const variants = "SELECT DISTINCT BINARY k.org_id,BINARY k.space_id,BINARY k.trace_id FROM trace_keys k"
	query := "WITH trace_keys AS (" + keys + ") " + variants + `
 JOIN (SELECT org_id,space_id,trace_id FROM trace_keys GROUP BY org_id,space_id,trace_id
 HAVING MIN(BINARY org_id)<>MAX(BINARY org_id) OR MIN(BINARY space_id)<>MAX(BINARY space_id)
 OR MIN(BINARY trace_id)<>MAX(BINARY trace_id)) a USING (org_id,space_id,trace_id)`
	if c != nil {
		query += " UNION ALL " + variants + " WHERE EXISTS (SELECT 1 FROM " + m.table("traces") + ` b
 WHERE b.org_id=k.org_id AND b.space_id=k.space_id AND b.trace_id=k.trace_id
 AND (BINARY b.org_id<>BINARY k.org_id OR BINARY b.space_id<>BINARY k.space_id OR BINARY b.trace_id<>BINARY k.trace_id))`
	}
	rows, err := m.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	aliases := make(map[traceSourceKey]bool)
	for rows.Next() {
		var k traceSourceKey
		if err := rows.Scan(&k.OrgID, &k.SpaceID, &k.TraceID); err != nil {
			return nil, err
		}
		aliases[k] = true
	}
	return aliases, rows.Err()
}

func (dest *historyRow) conflictsWith(e historyEvent) bool {
	if dest[0] == nil { // org_id is NOT NULL on a match.
		return false
	}
	digest, _ := dest.fingerprint()
	return digest != e.digest
}

func (m *storageMigration) readOutputs(ctx context.Context, rollback *inventory) ([]historyGroup, error) {
	var output, dest historyRow
	args := output.scanArgs()
	outputs := "SELECT " + migrationColumns + " FROM " + m.table("diagnosis_outputs")
	query := outputs + historyOrder
	var aliases map[traceSourceKey]bool
	if rollback != nil {
		c, err := m.businessCollations(ctx)
		if err != nil {
			return nil, err
		}
		aliases, err = m.traceKeyAliases(ctx, c)
		if err != nil {
			return nil, err
		}
		// A live business span can share a key with an output without any
		// mixed locator. Compare the same columns as transferGroup in one
		// read, excluding generated business projection columns.
		query = "SELECT o.*,b.* FROM (" + outputs + ") o LEFT JOIN (SELECT " + migrationColumns +
			" FROM " + m.table("traces") + ") b ON " + c.spanJoin() +
			" ORDER BY o.org_id,o.space_id,o.trace_id,o.span_id"
		args = append(args, dest.scanArgs()...)
	}
	rows, err := m.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var groups []historyGroup
	for rows.Next() {
		if err := rows.Scan(args...); err != nil {
			return nil, err
		}
		e := output.event()
		if rollback != nil {
			// Count a conflicting four-column key only once.
			action := ""
			if dest.conflictsWith(e) {
				action = "destination_conflict"
			} else if aliases[e.key] {
				action = "trace_key_conflict"
			}
			if action != "" {
				rollback.blocked++
				rollback.counts[action+"s"]++
				if err := m.eventReport(e, action); err != nil {
					return nil, err
				}
			}
		}
		if len(groups) == 0 || groups[len(groups)-1].key != e.key {
			groups = append(groups, historyGroup{key: e.key})
		}
		g := &groups[len(groups)-1]
		g.events = append(g.events, e)
	}
	return groups, rows.Err()
}

func (m *storageMigration) transfer(ctx context.Context, r *migrationReport, groups []historyGroup) error {
	if r.Completed < 0 || r.Completed > int64(len(groups)) {
		return errors.New("invalid group checkpoint")
	}
	for i := int(r.Completed); i < len(groups); i++ {
		if err := m.checkLock(ctx); err != nil {
			return err
		}
		tx, err := m.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		err = m.transferGroup(ctx, tx, groups[i], r.Stage)
		if err == nil {
			var result sql.Result
			result, err = tx.ExecContext(ctx, "UPDATE "+m.journal()+" SET completed=completed+1 WHERE id=1 AND run_id=? AND stage=? AND completed=?", m.run, r.Stage, i)
			if err == nil {
				if n, e := result.RowsAffected(); e != nil || n != 1 {
					err = errors.New("group checkpoint changed")
				}
			}
		}
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		r.Completed++
		if err = m.stop(r.Stage + "-group"); err != nil {
			return err
		}
	}
	return nil
}

func readGroup(ctx context.Context, tx *sql.Tx, table string, key traceSourceKey) (map[string][32]byte, error) {
	rows, err := tx.QueryContext(ctx, "SELECT "+migrationColumns+" FROM "+table+" WHERE "+deletionTraceWhere+" ORDER BY span_id FOR UPDATE", key.OrgID, key.SpaceID, key.TraceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	entries := map[string][32]byte{}
	for rows.Next() {
		e, err := readHistoryEvent(rows)
		if err != nil {
			return nil, err
		}
		if e.key != key {
			return nil, errors.New("inexact physical key")
		}
		entries[e.span] = e.digest
	}
	return entries, rows.Err()
}

func (m *storageMigration) transferGroup(ctx context.Context, tx *sql.Tx, g historyGroup, stage string) error {
	business, result := m.table("traces"), m.table("diagnosis_outputs")
	if stage == "reversing" {
		business, result = result, business
	}
	from, err := readGroup(ctx, tx, business, g.key)
	if err != nil {
		return err
	}
	dest, err := readGroup(ctx, tx, result, g.key)
	if err != nil {
		return err
	}
	if stage == "cleaning" && !g.mixed && len(from) != len(g.events) {
		return errors.New("late span detected")
	}
	args := []any{g.key.OrgID, g.key.SpaceID, g.key.TraceID}
	for _, e := range g.events {
		if from[e.span] != e.digest {
			return errors.New("source span changed")
		}
		if current, ok := dest[e.span]; ok {
			if current != e.digest {
				return errors.New("conflicting destination span")
			}
		} else {
			if stage == "cleaning" {
				return errors.New("verified copy missing")
			}
			res, err := tx.ExecContext(ctx, "INSERT INTO "+result+" ("+migrationColumns+") SELECT "+migrationColumns+" FROM "+business+" WHERE "+deletionTraceWhere+" AND span_id=?", append(args, e.span)...)
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil || n != 1 {
				return errors.New("copy did not move one span")
			}
		}
		if stage == "copying" && g.mixed {
			if err := m.recordLocation(ctx, tx, g.key, e.span); err != nil {
				return err
			}
		}
	}
	if stage == "copying" && !g.mixed {
		if err := m.recordLocation(ctx, tx, g.key, ""); err != nil {
			return err
		}
	}
	if stage == "cleaning" && !g.mixed {
		result, err := tx.ExecContext(ctx, "DELETE FROM "+business+" WHERE "+storedDeletionTraceWhere, append(args, args...)...)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != int64(len(g.events)) {
			return errors.New("unexpected removal count")
		}
	}
	if stage == "reversing" || stage == "cleaning" && !g.mixed {
		return m.refresh(ctx, tx, g.key, stage == "reversing")
	}
	return nil
}

func (m *storageMigration) recordLocation(ctx context.Context, tx *sql.Tx, key traceSourceKey, span string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO "+m.table("diagnosis_mixed")+" (org_id,space_id,trace_id,span_id) VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE span_id=VALUES(span_id)", key.OrgID, key.SpaceID, key.TraceID, span)
	return err
}

func (m *storageMigration) refresh(ctx context.Context, tx *sql.Tx, key traceSourceKey, restoring bool) error {
	store := traceDeletionStore{prefix: m.prefix}
	optional, err := store.optionalPurgeTables(ctx, tx)
	if err != nil {
		return err
	}
	for _, suffix := range []string{"trace_projections", "trace_statistics", "call_statistics"} {
		if optional[suffix] {
			if _, err := tx.ExecContext(ctx, "DELETE FROM "+m.table(suffix)+" WHERE "+deletionTraceWhere, key.OrgID, key.SpaceID, key.TraceID); err != nil {
				return err
			}
		}
	}
	if !optional["trace_sources"] {
		return nil
	}
	if !restoring {
		return store.refreshDeletedTraceSource(ctx, tx, key, false)
	}
	ep := endpoint{cfg: Config{TablePrefix: m.prefix}, tracesTable: m.table("traces")}
	rows := [][]any{{key.OrgID, key.SpaceID, nil, key.TraceID}}
	if err := ep.dirtyTraceSources(ctx, tx, rows); err != nil {
		return err
	}
	return store.applyRevisionFloors(ctx, tx, rows)
}

func (m *storageMigration) clearPrepared(ctx context.Context) error {
	for _, suffix := range []string{"trace_list_rows", "trace_list_jobs"} {
		ok, err := m.exists(ctx, suffix)
		if err != nil {
			return err
		}
		if ok {
			if _, err := m.db.ExecContext(ctx, "DELETE FROM "+m.table(suffix)); err != nil {
				return err
			}
		}
	}
	return nil
}

// Run before the managed driver stops services and again under the rollback
// lock. A fresh split installation has no migration to reverse, so only its
// active writers, deletions and tasks are relevant.
func (m *storageMigration) checkRollback(ctx context.Context, r *migrationReport) error {
	v := &inventory{counts: map[string]int64{}}
	if r.Stage == "done" {
		// Check for missing copies here. The output scan compares every
		// transferred field and reports conflicts by physical key.
		if err := m.verifyLocations(ctx, false); err != nil {
			return err
		}
		outputs, err := m.readOutputs(ctx, v)
		if err != nil {
			return err
		}
		v.groups = outputs
	}
	if err := m.checkReferences(ctx, v, nil); err != nil {
		return err
	}
	r.Blocked, r.Counts = v.blocked, v.counts
	return nil
}

// Recovery operates on the current live set. A backup from before cutover
// cannot account for feedback, deletions and new business traces.
func (m *storageMigration) rollback(ctx context.Context, r *migrationReport) error {
	if r.Stage == "done" {
		profile := *m
		profile.managed = r.managed
		if err := profile.checkRollback(ctx, r); err != nil {
			return err
		}
		if r.Blocked != 0 {
			r.Reason = "rollback requires idle writers and verified source links"
			if r.Counts["destination_conflicts"] != 0 {
				r.Reason = "conflicting destination span detected before rollback"
			} else if r.Counts["trace_key_conflicts"] != 0 {
				r.Reason = "ambiguous trace key detected before rollback"
			}
			return errors.New(r.Reason)
		}
		if err := m.checkLock(ctx); err != nil {
			return err
		}
	}
	if r.Stage == "reserved" {
		// Either no DDL ran yet, or preparation stopped between implicit commits.
		if err := m.prepare(ctx, r); err != nil {
			return err
		}
	}
	if r.Stage != "reversing" && r.Stage != "reverting" {
		if err := m.beginRollback(ctx, r); err != nil {
			return err
		}
	}
	if r.Stage == "reversing" {
		groups, err := m.readOutputs(ctx, nil)
		if err != nil {
			return err
		}
		if err = m.transfer(ctx, r, groups); err != nil {
			return err
		}
		if err = m.clearPrepared(ctx); err != nil {
			return err
		}
		if err = m.advance(ctx, r, "reverting"); err != nil {
			return err
		}
	}
	// A process may stop just before the implicit DDL commit. Re-read both
	// sides on every attempt, including a resume from the reverting stage.
	present, err := m.exists(ctx, "diagnosis_outputs")
	if err != nil {
		return err
	}
	if present {
		groups, err := m.readOutputs(ctx, nil)
		if err != nil {
			return err
		}
		for _, g := range groups {
			tx, err := m.db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			restored, err := readGroup(ctx, tx, m.table("traces"), g.key)
			_ = tx.Rollback()
			if err != nil {
				return err
			}
			for _, e := range g.events {
				if restored[e.span] != e.digest {
					return errors.New("reverse reconciliation failed")
				}
			}
		}
	}
	for _, suffix := range []string{"diagnosis_outputs", "diagnosis_mixed"} {
		if err := m.checkLock(ctx); err != nil {
			return err
		}
		if _, err := m.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+m.table(suffix)); err != nil {
			return fmt.Errorf("remove reconciled result schema: %w", err)
		}
		if err := m.stop("drop-" + suffix); err != nil {
			return err
		}
	}
	return m.publish(ctx, r, diagnosisLegacy, "reverted", nil)
}

// On a live installation both updates must commit together. A ready marker
// with a reversing journal, or its inverse, has no safe automatic recovery.
func (m *storageMigration) beginRollback(ctx context.Context, r *migrationReport) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current string
	if err = tx.QueryRowContext(ctx, "SELECT storage_mode FROM "+m.control()+" WHERE id=1 AND installation_id=? AND schema_version=? AND ready=? FOR UPDATE", r.ID, diagnosisSchemaVersion, r.Stage == "done").Scan(&current); err != nil {
		return err
	}
	if r.Stage == "done" && current != diagnosisSplit || r.Stage != "done" && current != diagnosisLegacy {
		return errors.New("rollback installation changed")
	}
	if _, err = tx.ExecContext(ctx, "UPDATE "+m.control()+" SET ready=FALSE WHERE id=1"); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, "UPDATE "+m.journal()+" SET stage='reversing',completed=0 WHERE id=1 AND run_id=? AND stage=? AND installation_id=?", m.run, r.Stage, r.ID)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.New("rollback journal changed")
	}
	if err = m.stop("before-rollback-commit"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	r.State, r.Stage, r.Completed = "interrupted", "reversing", 0
	return m.stop(r.Stage)
}
