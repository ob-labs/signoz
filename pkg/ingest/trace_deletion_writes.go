package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
)

const traceDeletionEvidencePublisher = "aivision.internal.evidence_publisher"
const traceDeletionSourceRefs = "aivision.internal.source_refs"
const trustedDeletionAgent = "aivision.agent.id"

type traceDeletionWrite struct {
	agent          deletionAgent
	trace          traceSourceKey
	span           string
	row            []any
	refs           []traceDeletionSource
	unprovenTarget string
}

func parseDeletionEvidence(resource map[string]any, attr any) ([]traceDeletionSource, error) {
	if resource[traceDeletionEvidencePublisher] != true {
		return nil, nil
	}
	attrs, err := decodeMediaObject(attr)
	if err != nil {
		return nil, err
	}
	raw, ok := attrs[traceDeletionSourceRefs].(string)
	if !ok || raw == "" {
		return nil, nil
	}
	return decodeDeletionSourceRefs(raw)
}

func decodeDeletionSourceRefs(raw string) ([]traceDeletionSource, error) {
	var refs []traceDeletionSource
	if err := json.Unmarshal([]byte(raw), &refs); err != nil {
		return nil, errTraceDeletionInvalid
	}
	if len(refs) > 1000 {
		return nil, errTraceDeletionInvalid
	}
	for _, ref := range refs {
		if !ref.valid() || !acceptsTraceDeletionID(ref.Trace) || !acceptsTraceDeletionID(ref.Source) {
			return nil, errTraceDeletionInvalid
		}
	}
	return refs, nil
}

func parseTraceDeletionWrites(rows [][]any, native bool, configuredOrg string) ([]traceDeletionWrite, error) {
	traceIndex, resourceIndex := 6, 22
	if native {
		traceIndex, resourceIndex = 3, 21
	}
	writes := make([]traceDeletionWrite, 0, len(rows))
	for _, row := range rows {
		if len(row) <= resourceIndex {
			return nil, errTraceDeletionInvalid
		}
		key := traceSourceKey{fmt.Sprint(row[0]), fmt.Sprint(row[1]), fmt.Sprint(row[traceIndex])}
		write := traceDeletionWrite{row: row, trace: key}
		// Even unlinked logs must respect the authenticated emitter's gate.
		resource, err := decodeMediaObject(row[resourceIndex])
		if err != nil {
			return nil, err
		}
		agent, _ := resource[trustedDeletionAgent].(string)
		space, _ := resource[trustedSpaceIDKey].(string)
		org, _ := resource[trustedOrgIDKey].(string)
		if key.SpaceID == space && space != "" && (configuredOrg == key.OrgID && configuredOrg != "" || configuredOrg == "" && org == key.OrgID && org != "") {
			write.agent = deletionAgent{key.OrgID, key.SpaceID, agent}
		}
		if native {
			write.span = fmt.Sprint(row[4])
			write.refs, err = parseDeletionEvidence(resource, row[22])
			if err != nil {
				return nil, err
			}
			for _, ref := range write.refs {
				if ref.Org != key.OrgID || ref.Space != key.SpaceID {
					return nil, errTraceDeletionInvalid
				}
			}
			if len(write.refs) == 0 && resource[traceDeletionEvidencePublisher] == true && row[8] == "diagnosis_record" {
				attrs, err := decodeMediaObject(row[22])
				if err != nil {
					return nil, err
				}
				target, _ := attrs["target_id"].(string)
				if t, _ := attrs["target_type"].(string); strings.EqualFold(t, "trace") && acceptsTraceDeletionID(target) {
					write.unprovenTarget = target
				}
			}
		}
		writes = append(writes, write)
	}
	return writes, nil
}

func compareSourceKeys(a, b traceSourceKey) int {
	if c := strings.Compare(a.OrgID, b.OrgID); c != 0 {
		return c
	}
	if c := strings.Compare(a.SpaceID, b.SpaceID); c != 0 {
		return c
	}
	return strings.Compare(a.TraceID, b.TraceID)
}
func compareDeletionAgents(a, b deletionAgent) int {
	if c := strings.Compare(a.Org, b.Org); c != 0 {
		return c
	}
	if c := strings.Compare(a.Space, b.Space); c != 0 {
		return c
	}
	return strings.Compare(a.Agent, b.Agent)
}

func (s traceDeletionStore) prepareWrites(ctx context.Context, tx *sql.Tx, batch writeBatch, native bool, configuredOrg string) (writeBatch, error) {
	writes, err := parseTraceDeletionWrites(append(batch.rows, batch.outputs...), native, configuredOrg)
	if err != nil {
		return writeBatch{}, err
	}
	var agents []deletionAgent
	var keys []traceSourceKey
	for i, write := range writes {
		if write.agent.valid() {
			agents = append(agents, write.agent)
		}
		if i < len(batch.rows) && acceptsTraceDeletionID(write.trace.TraceID) {
			keys = append(keys, write.trace)
		}
		if write.unprovenTarget != "" {
			keys = append(keys, traceSourceKey{write.trace.OrgID, write.trace.SpaceID, write.unprovenTarget})
		}
		for _, ref := range write.refs {
			agents = append(agents, ref.deletionAgent)
			keys = append(keys, traceSourceKey{ref.Org, ref.Space, ref.Trace})
		}
	}
	slices.SortFunc(agents, compareDeletionAgents)
	for _, agent := range slices.Compact(agents) {
		gate, err := s.lockGate(ctx, tx, agent)
		if err != nil {
			return writeBatch{}, err
		}
		if gate != "" {
			return writeBatch{}, errTraceDeletionBusy
		}
	}
	slices.SortFunc(keys, compareSourceKeys)
	keys = slices.Compact(keys)
	state, err := s.lockTraceKeys(ctx, tx, keys)
	if err != nil {
		return writeBatch{}, err
	}
	if native && len(batch.rows) > 0 {
		if err := s.guardMigratedKeys(ctx, tx, keys, writes[:len(batch.rows)]); err != nil {
			return writeBatch{}, err
		}
	}
	markers, err := s.readTraceMarkers(ctx, tx, keys)
	if err != nil {
		return writeBatch{}, err
	}
	var unseen []traceSourceKey
	for _, key := range keys {
		if state[key].SourceID == "" {
			unseen = append(unseen, key)
		}
	}
	retained, err := s.retainedTraceKeys(ctx, tx, unseen)
	if err != nil {
		return writeBatch{}, err
	}
	touched := map[traceSourceKey]bool{}
	live := writeBatch{rows: make([][]any, 0, len(batch.rows)), outputs: make([][]any, 0, len(batch.outputs))}
	accepted := make([]traceDeletionWrite, 0, len(writes))
	for i, write := range writes {
		owner, linked := state[write.trace]
		output := i >= len(batch.rows)
		if !output {
			if !linked {
				live.rows = append(live.rows, write.row)
				continue
			}
			marked := markers[write.trace]
			if marked[write.agent.Agent] || write.agent.Agent == "" && len(marked) > 0 {
				continue
			}
		}
		if write.unprovenTarget != "" {
			key := traceSourceKey{write.trace.OrgID, write.trace.SpaceID, write.unprovenTarget}
			if len(markers[key]) > 0 {
				continue
			}
			for _, agent := range state[key].Owners {
				gate, err := s.readGate(ctx, tx, deletionAgent{key.OrgID, key.SpaceID, agent})
				if err != nil {
					return writeBatch{}, err
				}
				if gate != "" {
					return writeBatch{}, errTraceDeletionBusy
				}
			}
		}
		stale := false
		for _, ref := range write.refs {
			src := state[traceSourceKey{ref.Org, ref.Space, ref.Trace}]
			if src.SourceID != ref.Source || !slices.Contains(src.Owners, ref.Agent) {
				stale = true
				break
			}
		}
		if stale {
			continue
		}
		// Output IDs are independent of business trace IDs, even on a
		// collision. They carry evidence links, never source ownership.
		if output {
			accepted = append(accepted, write)
			live.outputs = append(live.outputs, write.row)
			continue
		}
		changes := owner.SourceID == "" || native && !owner.Native || write.agent.Agent != "" && !slices.Contains(owner.Owners, write.agent.Agent) || !owner.Incomplete && (write.agent.Agent == "" || owner.Epoch != s.epoch || s.epoch == "")
		if changes {
			if owner.SourceID == "" {
				owner.SourceID, err = newDeletionSourceID()
				if err != nil {
					return writeBatch{}, err
				}
				owner.Epoch = s.epoch
				owner.Incomplete = retained[write.trace]
			}
			if owner.Epoch != s.epoch || s.epoch == "" {
				owner.Incomplete = true
			}
			owner.observe(write.agent.Agent, native)
			state[write.trace] = owner
			touched[write.trace] = true
		}
		accepted = append(accepted, write)
		live.rows = append(live.rows, write.row)
	}
	updated := make([]traceSourceKey, 0, len(touched))
	for _, key := range keys {
		if touched[key] {
			updated = append(updated, key)
		}
	}
	if err = s.saveTraceOwnershipBatch(ctx, tx, updated, state); err != nil {
		return writeBatch{}, err
	}
	for _, write := range accepted {
		if len(write.refs) > 0 {
			if err = s.linkEvidence(ctx, tx, write); err != nil {
				return writeBatch{}, err
			}
		}
	}
	return live, nil
}

func (s traceDeletionStore) newObservedSource(ctx context.Context, tx *sql.Tx, key traceSourceKey) (traceOwnership, error) {
	legacy, err := s.hasRetainedData(ctx, tx, key)
	if err != nil {
		return traceOwnership{}, err
	}
	id, err := newDeletionSourceID()
	return traceOwnership{SourceID: id, Epoch: s.epoch, Incomplete: legacy || s.epoch == ""}, err
}

func (s traceDeletionStore) applyRevisionFloors(ctx context.Context, tx *sql.Tx, rows [][]any) error {
	keys := traceSourceKeys(rows)
	for begin := 0; begin < len(keys); {
		first := keys[begin]
		end := begin
		ids := make([]string, 0, traceCoordinationBatchSize)
		for end < len(keys) && len(ids) < traceCoordinationBatchSize && keys[end].OrgID == first.OrgID && keys[end].SpaceID == first.SpaceID {
			ids = append(ids, keys[end].TraceID)
			end++
		}
		if err := RepairTraceProjectionRevisionFloors(ctx, tx, s.prefix, first.OrgID, first.SpaceID, ids); err != nil {
			return err
		}
		begin = end
	}
	return nil
}

func (s traceDeletionStore) linkEvidence(ctx context.Context, tx *sql.Tx, write traceDeletionWrite) error {
	query := "INSERT INTO " + s.table(evidenceDeletionTable) + " (org_id,space_id,trace_id,source_id,artifact_trace_id,artifact_span_id) VALUES (?,?,?,?,?,?) ON DUPLICATE KEY UPDATE source_id=VALUES(source_id)"
	for _, ref := range write.refs {
		if _, err := tx.ExecContext(ctx, query, ref.Org, ref.Space, ref.Trace, ref.Source, write.trace.TraceID, write.span); err != nil {
			return err
		}
	}
	return nil
}

// TraceProjectionWriteAllowed runs under the existing projection maintenance
// latch, before locking or publishing a source revision.
func TraceProjectionWriteAllowed(ctx context.Context, tx *sql.Tx, prefix, org, space, agent, trace string, revision int64) (bool, error) {
	s := traceDeletionStore{prefix: prefix}
	scope := deletionAgent{org, space, agent}
	gate, err := s.lockGate(ctx, tx, scope)
	if err != nil || gate != "" {
		return false, err
	}
	key := traceSourceKey{org, space, trace}
	if _, err = s.lockTrace(ctx, tx, key); err != nil {
		return false, err
	}
	marked, err := s.marked(ctx, tx, key, agent)
	if err != nil || marked {
		return false, err
	}
	var revisionFloor int64
	err = tx.QueryRowContext(ctx, "SELECT revision_floor FROM "+s.table(ownershipDeletionTable)+" WHERE "+deletionTraceWhere, key.OrgID, key.SpaceID, key.TraceID).Scan(&revisionFloor)
	return revision >= revisionFloor, err
}

func RepairTraceProjectionRevisionFloors(ctx context.Context, tx *sql.Tx, prefix, org, space string, traceIDs []string) error {
	if len(traceIDs) == 0 {
		return nil
	}
	s := traceDeletionStore{prefix: prefix}
	query := "UPDATE " + s.table("trace_sources") + " AS src JOIN " + s.table(ownershipDeletionTable) + " AS provenance ON BINARY src.org_id=provenance.org_id AND BINARY src.space_id=provenance.space_id AND BINARY src.trace_id=provenance.trace_id SET src.source_revision=GREATEST(src.source_revision,provenance.revision_floor) WHERE src.org_id=? AND src.space_id=? AND BINARY src.org_id=BINARY ? AND BINARY src.space_id=BINARY ? AND provenance.revision_floor>0 AND src.trace_id IN (" + strings.TrimSuffix(strings.Repeat("?,", len(traceIDs)), ",") + ") AND BINARY src.trace_id IN (" + strings.TrimSuffix(strings.Repeat("BINARY ?,", len(traceIDs)), ",") + ")"
	args := []any{org, space, org, space}
	for _, trace := range traceIDs {
		args = append(args, trace)
	}
	args = append(args, args[4:]...)
	_, err := tx.ExecContext(ctx, query, args...)
	return err
}

func IsTraceDeletionBusy(err error) bool  { return errors.Is(err, errTraceDeletionBusy) }
func IsDeletedTraceReplay(err error) bool { return errors.Is(err, errDeletedTraceReplay) }

// A fixed selection that once targeted a diagnostic trace must never acquire
// a different meaning because an incoming span reused that trace ID. Mixed
// traces reserve only the original evidence keys.
func (s traceDeletionStore) guardMigratedKeys(ctx context.Context, tx *sql.Tx, keys []traceSourceKey, writes []traceDeletionWrite) error {
	if s.history == noMigrationHistory {
		return nil
	}
	reserved, err := s.migratedLocations(ctx, tx, keys, false)
	if err != nil {
		return err
	}
	for _, w := range writes {
		if reserved[traceEvidenceArtifact{w.trace, ""}] || reserved[traceEvidenceArtifact{w.trace, w.span}] {
			return errDiagnosisConflict
		}
	}
	return nil
}

func (s traceDeletionStore) migratedLocations(ctx context.Context, tx *sql.Tx, keys []traceSourceKey, retiredOnly bool) (map[traceEvidenceArtifact]bool, error) {
	reserved := map[traceEvidenceArtifact]bool{}
	for start := 0; start < len(keys); start += traceCoordinationBatchSize {
		batch := keys[start:min(len(keys), start+traceCoordinationBatchSize)]
		var predicate string
		var args []any
		if retiredOnly {
			// Resolve does not hold the ownership locks used by ingest and
			// deletion. Preserve the locking read, scoped to retired IDs.
			predicate, args = storedTraceKeysSQL(batch)
			predicate += " AND span_id='' ORDER BY org_id,space_id,trace_id,span_id FOR UPDATE"
		} else {
			predicate, args = traceKeysSQL(batch)
		}
		rows, err := tx.QueryContext(ctx, "SELECT org_id,space_id,trace_id,span_id FROM "+s.table("diagnosis_mixed")+" WHERE "+predicate, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var a traceEvidenceArtifact
			if err := rows.Scan(&a.trace.OrgID, &a.trace.SpaceID, &a.trace.TraceID, &a.span); err != nil {
				rows.Close()
				return nil, err
			}
			reserved[a] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return reserved, nil
}
