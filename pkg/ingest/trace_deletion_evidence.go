package ingest

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
)

type traceEvidenceArtifact struct {
	trace traceSourceKey
	span  string
}

const storedEvidenceSpanWhere = storedDeletionTraceWhere + " AND BINARY span_id=BINARY ?"

func evidenceSourceKeysSQL(sources []traceDeletionSource) (string, []any) {
	args := make([]any, 0, len(sources)*4)
	for _, source := range sources {
		args = append(args, source.Org, source.Space, source.Trace, source.Source)
	}
	placeholders := strings.TrimSuffix(strings.Repeat("(?,?,?,?),", len(sources)), ",")
	return "(org_id,space_id,trace_id,source_id) IN (" + placeholders + ")", args
}

func (s traceDeletionStore) linkedTraceArtifacts(ctx context.Context, tx *sql.Tx, sources []traceDeletionSource) ([]traceEvidenceArtifact, error) {
	var artifacts []traceEvidenceArtifact
	for start := 0; start < len(sources); start += traceCoordinationBatchSize {
		predicate, args := evidenceSourceKeysSQL(sources[start:min(start+traceCoordinationBatchSize, len(sources))])
		rows, err := tx.QueryContext(ctx, "SELECT DISTINCT org_id,space_id,artifact_trace_id,artifact_span_id FROM "+s.table(evidenceDeletionTable)+" WHERE "+predicate, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var item traceEvidenceArtifact
			if err = rows.Scan(&item.trace.OrgID, &item.trace.SpaceID, &item.trace.TraceID, &item.span); err != nil {
				rows.Close()
				return nil, err
			}
			artifacts = append(artifacts, item)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	slices.SortFunc(artifacts, func(a, b traceEvidenceArtifact) int {
		if order := compareSourceKeys(a.trace, b.trace); order != 0 {
			return order
		}
		return strings.Compare(a.span, b.span)
	})
	return slices.Compact(artifacts), nil
}

func (s traceDeletionStore) purgeEvidence(ctx context.Context, tx *sql.Tx, artifacts []traceEvidenceArtifact, sources []traceDeletionSource, optional map[string]bool) error {
	targets := make(map[traceDeletionSource]bool, len(sources))
	for _, source := range sources {
		targets[source] = true
	}
	var changed []traceSourceKey
	for _, artifact := range artifacts {
		purged, err := s.purgeEvidenceSpan(ctx, tx, artifact, targets)
		if err != nil {
			return err
		}
		if purged {
			changed = append(changed, artifact.trace)
		}
	}
	for start := 0; start < len(sources); start += traceCoordinationBatchSize {
		predicate, args := evidenceSourceKeysSQL(sources[start:min(start+traceCoordinationBatchSize, len(sources))])
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.table(evidenceDeletionTable)+" WHERE "+predicate, args...); err != nil {
			return err
		}
	}
	changed = slices.Compact(changed)
	for _, key := range changed {
		values := []any{key.OrgID, key.SpaceID, key.TraceID, key.OrgID, key.SpaceID, key.TraceID}
		for _, table := range []string{"trace_projections", "trace_statistics", "call_statistics"} {
			if optional[table] {
				if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.table(table)+" WHERE "+storedDeletionTraceWhere, values...); err != nil {
					return err
				}
			}
		}
		if optional["trace_sources"] {
			if err := s.refreshDeletedTraceSource(ctx, tx, key, true); err != nil {
				return err
			}
		}
	}
	retained, err := s.findRetainedTraceKeys(ctx, tx, changed, true)
	if err != nil {
		return err
	}
	for _, key := range changed {
		if !retained[key] {
			if err := s.saveOwnership(ctx, tx, key, traceOwnership{}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s traceDeletionStore) purgeEvidenceSpan(ctx context.Context, tx *sql.Tx, artifact traceEvidenceArtifact, targets map[traceDeletionSource]bool) (bool, error) {
	key := artifact.trace
	values := []any{key.OrgID, key.SpaceID, key.TraceID, key.OrgID, key.SpaceID, key.TraceID, artifact.span}
	table := diagnosisOutputsTable(s.prefix)
	var attrs, resource, payload string
	err := tx.QueryRowContext(ctx, "SELECT attributes,resource_attributes,payload FROM "+table+" WHERE "+storedEvidenceSpanWhere+" FOR UPDATE", values...).Scan(&attrs, &resource, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return false, errTraceNotDeletable
	}
	if err != nil {
		return false, err
	}
	res, err := decodeMediaObject(resource)
	if err != nil {
		return false, err
	}
	refs, err := parseDeletionEvidence(res, attrs)
	if err != nil {
		return false, err
	}
	if !slices.ContainsFunc(refs, func(ref traceDeletionSource) bool { return targets[ref] }) {
		return false, errTraceNotDeletable
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE "+storedEvidenceSpanWhere, values...); err != nil {
		return false, err
	}
	mixed, err := s.mixedLocation(ctx, tx, artifact)
	if err != nil {
		return false, err
	}
	if mixed {
		// An unrelated business row can share the physical key. Only a
		// migrated and still identical copy is eligible for linked deletion.
		result, err := tx.ExecContext(ctx, "DELETE FROM "+s.table("traces")+" WHERE "+storedEvidenceSpanWhere+" AND BINARY payload=BINARY ? AND BINARY attributes=BINARY ? AND BINARY resource_attributes=BINARY ?", append(values, payload, attrs, resource)...)
		if err != nil {
			return false, err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return false, errTraceNotDeletable
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.table("diagnosis_mixed")+" WHERE "+storedEvidenceSpanWhere, values...); err != nil {
			return false, err
		}
	}
	if emitter, ok := res[trustedDeletionAgent].(string); mixed && ok && emitter != "" {
		mediaArgs := []any{key.OrgID, key.SpaceID, key.TraceID, artifact.span, emitter}
		if _, err = tx.ExecContext(ctx, "INSERT INTO "+s.table(evidenceMediaDeletionTable)+" (org_id,space_id,trace_id,span_id,agent_id) VALUES (?,?,?,?,?) ON DUPLICATE KEY UPDATE agent_id=VALUES(agent_id)", mediaArgs...); err != nil {
			return false, err
		}
		for _, table := range []string{"trace_media", "trace_media_original"} {
			if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.table(table)+" WHERE "+storedEvidenceSpanWhere+" AND BINARY agent_id=BINARY ?", append(values, emitter)...); err != nil {
				return false, err
			}
		}
	}
	_, err = tx.ExecContext(ctx, "DELETE FROM "+s.table(evidenceDeletionTable)+" WHERE org_id=? AND space_id=? AND artifact_trace_id=? AND artifact_span_id=?", key.OrgID, key.SpaceID, key.TraceID, artifact.span)
	return mixed, err
}

func (s traceDeletionStore) hasEvidenceMediaMarker(ctx context.Context, tx *sql.Tx, scope mediaScope) (bool, error) {
	var one int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+s.table(evidenceMediaDeletionTable)+" WHERE "+deletionTraceWhere+" AND span_id=? AND agent_id=? LIMIT 1 FOR UPDATE", scope.org, scope.space, scope.trace, scope.span, scope.agent).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s traceDeletionStore) refreshDeletedTraceSource(ctx context.Context, tx *sql.Tx, key traceSourceKey, recompute bool) error {
	values := []any{key.OrgID, key.SpaceID, key.TraceID, key.OrgID, key.SpaceID, key.TraceID}
	src := s.table("trace_sources")
	if _, err := tx.ExecContext(ctx, "UPDATE "+s.table(ownershipDeletionTable)+" SET revision_floor=GREATEST(revision_floor,COALESCE((SELECT source_revision+1 FROM "+src+" WHERE "+storedDeletionTraceWhere+"),1)) WHERE "+deletionTraceWhere, append(slices.Clone(values), values[:3]...)...); err != nil {
		return err
	}
	if recompute {
		aggregate := "SELECT COUNT(*) AS span_count,MIN(timestamp) AS first_ns,MAX(timestamp) AS last_ns,MIN(user_id) AS user_id,MIN(agent_product) AS agent_product,(COUNT(DISTINCT BINARY user_id)=1 AND MIN(user_id)<>'' AND COUNT(DISTINCT BINARY agent_product)=1 AND MIN(agent_product)<>'') AS scope_valid FROM " + s.table("traces") + " WHERE " + storedDeletionTraceWhere
		where := "src.org_id=? AND src.space_id=? AND src.trace_id=? AND BINARY src.org_id=BINARY ? AND BINARY src.space_id=BINARY ? AND BINARY src.trace_id=BINARY ?"
		result, err := tx.ExecContext(ctx, "UPDATE "+src+" AS src CROSS JOIN ("+aggregate+") AS remaining SET src.source_revision=src.source_revision+1,src.min_timestamp=remaining.first_ns,src.max_timestamp=remaining.last_ns,src.user_id=remaining.user_id,src.agent_product=remaining.agent_product,src.scope_valid=remaining.scope_valid,src.dirty=TRUE WHERE "+where+" AND remaining.span_count>0", append(slices.Clone(values), values...)...)
		if err != nil {
			return err
		}
		updated, err := result.RowsAffected()
		if err != nil || updated > 0 {
			return err
		}
	}
	// The revision floor persists on the separately locked ownership row.
	// Erased sources must leave the projector queue and all coverage windows.
	_, err := tx.ExecContext(ctx, "DELETE FROM "+src+" WHERE "+storedDeletionTraceWhere, values...)
	return err
}

func (s traceDeletionStore) mixedLocation(ctx context.Context, tx *sql.Tx, a traceEvidenceArtifact) (bool, error) {
	var n int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+s.table("diagnosis_mixed")+" WHERE "+deletionTraceWhere+" AND span_id=? FOR UPDATE", a.trace.OrgID, a.trace.SpaceID, a.trace.TraceID, a.span).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return n == 1, err
}
