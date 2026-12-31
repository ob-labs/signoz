package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"hash"
	"slices"
)

// Deleting an output as a native trace on the old provider removed its
// spans and outgoing links, but left incoming links from business traces.
type legacyEvidenceLink struct {
	output             traceEvidenceArtifact
	source, generation string
	deleted            traceDeletionSource
}

// checkReferences verifies every surviving output. Check the other direction
// against the same reconstructed inventory, including already moved outputs
// when resuming cleanup.
func (m *storageMigration) checkDeletedLinks(ctx context.Context, v *inventory, h hash.Hash, partial bool) error {
	live := make(map[traceEvidenceArtifact][]traceDeletionSource)
	for _, g := range v.groups {
		for _, e := range g.events {
			if len(e.refs) > 0 {
				live[traceEvidenceArtifact{g.key, e.span}] = e.refs
			}
		}
	}
	const columns = "org_id,space_id,trace_id,source_id,artifact_trace_id,artifact_span_id"
	rows, err := m.db.QueryContext(ctx, "SELECT "+columns+" FROM "+m.table(evidenceDeletionTable)+" ORDER BY "+columns)
	if err != nil {
		return err
	}
	defer rows.Close()
	var missing []legacyEvidenceLink
	for rows.Next() {
		var link legacyEvidenceLink
		k := &link.output.trace
		if err := rows.Scan(&k.OrgID, &k.SpaceID, &link.source, &link.generation, &k.TraceID, &link.output.span); err != nil {
			return err
		}
		if !slices.ContainsFunc(live[link.output], func(ref traceDeletionSource) bool {
			return ref.Trace == link.source && ref.Source == link.generation
		}) {
			missing = append(missing, link)
		}
	}
	if err := rows.Err(); err != nil || len(missing) == 0 {
		return err
	}

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	proofs, err := m.deletedOutputProofs(ctx, tx, missing, partial)
	if err != nil {
		return err
	}
	for _, link := range missing {
		k := link.output.trace
		action := "unverified_link"
		if proof, ok := proofs[k]; ok && proof.valid() {
			link.deleted = proof
			v.deletedLinks = append(v.deletedLinks, link)
			v.counts["deleted_output_links"]++
			action = "remove_deleted_output_link"
			digestFields(h, []byte(action), []byte(k.OrgID), []byte(k.SpaceID), []byte(k.TraceID), []byte(link.output.span),
				[]byte(link.source), []byte(link.generation), []byte(proof.Agent), []byte(proof.Source))
		} else {
			v.blocked++
			v.counts["unverified_links"]++
		}
		if m.manifest != nil {
			if err := m.manifest.Encode(map[string]any{
				"action": action, "org_id": k.OrgID, "space_id": k.SpaceID, "trace_id": k.TraceID,
				"span_id": link.output.span, "source_trace_id": link.source, "source_id": link.generation,
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

// Only inspect the deletion journal when an incoming link has no matching
// output. The publisher can differ from the Agent that owns the source.
func (m *storageMigration) deletedOutputProofs(ctx context.Context, tx *sql.Tx, links []legacyEvidenceLink, split bool) (map[traceSourceKey]traceDeletionSource, error) {
	store := traceDeletionStore{prefix: m.prefix}
	keys := make([]traceSourceKey, 0, len(links))
	proofs := make(map[traceSourceKey]traceDeletionSource)
	for _, link := range links {
		k := link.output.trace
		if _, seen := proofs[k]; !seen {
			keys = append(keys, k)
			proofs[k] = traceDeletionSource{}
		}
	}
	var extra []string
	if split {
		extra = append(extra, "diagnosis_outputs")
	}
	retained, err := store.findRetainedTraceKeys(ctx, tx, keys, false, extra...)
	if err != nil {
		return nil, err
	}
	// trace_ids also lists requested IDs that were absent or foreign. Only
	// sources records the exact generation actually deleted by the command.
	rows, err := tx.QueryContext(ctx, "SELECT org_id,space_id,agent_id,sources FROM "+m.table(commandDeletionTable)+" WHERE phase='complete'")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var agent deletionAgent
		var raw string
		if err := rows.Scan(&agent.Org, &agent.Space, &agent.Agent, &raw); err != nil {
			return nil, err
		}
		var sources []traceDeletionSource
		if err := json.Unmarshal([]byte(raw), &sources); err != nil {
			return nil, err
		}
		for _, src := range sources {
			k := traceSourceKey{agent.Org, agent.Space, src.Trace}
			if prev, wanted := proofs[k]; wanted {
				if prev.valid() || retained[k] || src.deletionAgent != agent || !src.valid() || !acceptsTraceDeletionID(src.Source) {
					// An incoming link does not record the output generation.
					// Multiple generations cannot be disambiguated.
					delete(proofs, k)
				} else {
					proofs[k] = src
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Multiple markers also indicate reuse, even if an older command is
	// missing. Require the exact empty ownership written by native deletion.
	for _, k := range keys {
		proof := proofs[k]
		if !proof.valid() {
			continue
		}
		var n int
		var agent sql.NullString
		err := tx.QueryRowContext(ctx, "SELECT COUNT(*),MAX(d.agent_id) FROM "+m.table(markerDeletionTable)+" d JOIN "+m.table(ownershipDeletionTable)+
			" o USING (org_id,space_id,trace_id) WHERE d.org_id=? AND d.space_id=? AND d.trace_id=? AND BINARY o.provenance='{}'",
			k.OrgID, k.SpaceID, k.TraceID).Scan(&n, &agent)
		if err != nil {
			return nil, err
		}
		if n != 1 || agent.String != proof.Agent || !acceptsTraceDeletionID(k.TraceID) {
			delete(proofs, k)
		}
	}
	for _, link := range links {
		k := link.output.trace
		if !proofs[k].valid() {
			continue
		}
		owner, err := store.readOwnership(ctx, tx, traceSourceKey{k.OrgID, k.SpaceID, link.source}, false)
		if err != nil {
			return nil, err
		}
		if !acceptsTraceDeletionID(link.source) || !acceptsTraceDeletionID(link.generation) ||
			!mediaSpanID.MatchString(link.output.span) || link.output.span == "0000000000000000" || owner.SourceID != link.generation {
			delete(proofs, k)
		}
	}
	return proofs, nil
}

func (m *storageMigration) removeDeletedLinks(ctx context.Context, tx *sql.Tx, links []legacyEvidenceLink) error {
	proofs, err := m.deletedOutputProofs(ctx, tx, links, true)
	if err != nil {
		return err
	}
	for _, link := range links {
		k := link.output.trace
		if proofs[k] != link.deleted {
			return errors.New("deleted output proof changed before cutover")
		}
		result, err := tx.ExecContext(ctx, "DELETE FROM "+m.table(evidenceDeletionTable)+" WHERE "+deletionTraceWhere+
			" AND source_id=? AND artifact_trace_id=? AND artifact_span_id=?", k.OrgID, k.SpaceID, link.source, link.generation, k.TraceID, link.output.span)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return errors.New("deleted output link changed before cutover")
		}
	}
	return nil
}
