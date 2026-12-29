package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
)

// NULL is deliberately fail-closed: pre-upgrade admissions and writers still
// using the old protocol hold an Agent-wide reservation until released.
func ensureWriterScopeColumn(ctx context.Context, db *sql.DB, prefix string) error {
	hasScope := func() (bool, error) {
		var n int
		err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME='trace_ids' AND DATA_TYPE='text' AND IS_NULLABLE='YES'", prefix+"_"+writerDeletionTable).Scan(&n)
		return n == 1, err
	}
	if ok, err := hasScope(); err != nil || ok {
		return err
	}
	_, err := db.ExecContext(ctx, "ALTER TABLE "+tableName(prefix, writerDeletionTable)+" ADD COLUMN trace_ids TEXT NULL")
	if err != nil {
		// Another replica may have added the same column concurrently.
		if ok, checkErr := hasScope(); checkErr != nil || !ok {
			return err
		}
	}
	return nil
}

// The authenticated producer supplies the entire work unit, including
// comparisons. Never infer a narrower set from a partial ownership match.
func (s traceDeletionStore) verifiedWriterScope(ctx context.Context, tx *sql.Tx, in traceDeletionInput) (bool, error) {
	if s.epoch == "" || len(in.TraceIDs) == 0 {
		return false, nil
	}
	// IDs are canonical, unique and capped at 1,000 by the control endpoint.
	// The ownership primary key is binary, so a complete count proves a match.
	args := []any{in.Org, in.Space}
	for _, id := range in.TraceIDs {
		args = append(args, id)
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(in.TraceIDs)), ",")
	rows, err := tx.QueryContext(ctx, "SELECT provenance FROM "+s.table(ownershipDeletionTable)+" WHERE org_id=? AND space_id=? AND trace_id IN ("+placeholders+")", args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return false, err
		}
		var owner traceOwnership
		if json.Unmarshal(raw, &owner) != nil || owner.Epoch != s.epoch || owner.SourceID == "" || !owner.exclusivelyOwnedBy(in.Agent) {
			return false, nil
		}
		n++
	}
	return n == len(in.TraceIDs), rows.Err()
}

// Both admission and begin run under the same Agent row lock. Never narrow
// an in-flight reservation or revive a released writer on a delayed retry.
func (s traceDeletionStore) admitWriter(ctx context.Context, tx *sql.Tx, in traceDeletionInput, gate string) error {
	fence, err := s.fenceForCommand(ctx, tx, in.deletionAgent, gate, true)
	if err != nil {
		return err
	}
	if fence.conflicts(in.TraceIDs) {
		return errTraceDeletionBusy
	}
	verified, err := s.verifiedWriterScope(ctx, tx, in)
	if err != nil {
		return err
	}
	if gate != "" && !verified {
		return errTraceDeletionBusy
	}
	var scope sql.NullString
	if verified {
		ids, err := json.Marshal(in.TraceIDs)
		if err != nil {
			return err
		}
		scope = sql.NullString{String: string(ids), Valid: true}
	}
	table := s.table(writerDeletionTable)
	key := append(in.args(), in.WriterID)
	var released bool
	var existing sql.NullString
	err = tx.QueryRowContext(ctx, "SELECT released,LEFT(CAST(trace_ids AS BINARY),35002) FROM "+table+" WHERE "+deletionAgentWhere+" AND writer_id=? FOR UPDATE", key...).Scan(&released, &existing)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, "INSERT INTO "+table+" (org_id,space_id,agent_id,writer_id,trace_ids) VALUES (?,?,?,?,?)", append(key, scope)...)
		return err
	}
	if err == nil && (released || existing != scope) {
		return errTraceDeletionBusy
	}
	return err
}

func (s traceDeletionStore) writerConflict(ctx context.Context, tx *sql.Tx, in traceDeletionInput) (bool, error) {
	// The Agent lock serializes admit/release. At READ COMMITTED this sees all
	// active writers, including those admitted while begin waited for the lock.
	rows, err := tx.QueryContext(ctx, "SELECT LEFT(CAST(trace_ids AS BINARY),35002) FROM "+s.table(writerDeletionTable)+" WHERE "+deletionAgentWhere+" AND released=FALSE", in.args()...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	fence := traceFence{ids: in.TraceIDs}
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return false, err
		}
		var ids []string
		if len(raw) > maxTraceScopeBytes || json.Unmarshal(raw, &ids) != nil || !canonicalStoredTraceIDs(ids) || fence.conflicts(ids) {
			return true, nil
		}
	}
	return false, rows.Err()
}
