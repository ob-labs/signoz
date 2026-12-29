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
	var refs []traceDeletionSource
	if err = json.Unmarshal([]byte(raw), &refs); err != nil {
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

func (s traceDeletionStore) prepareWrites(ctx context.Context, tx *sql.Tx, rows [][]any, native bool, configuredOrg string, w1 bool, versions *deliveryVersions, optimistic bool) ([][]any, error) {
	writes, err := parseTraceDeletionWrites(rows, native, configuredOrg)
	if err != nil {
		return nil, err
	}
	var agents []deletionAgent
	for _, write := range writes {
		if optimistic && (!w1 || !native || !write.agent.valid() || !acceptsTraceDeletionID(write.trace.TraceID) || len(write.refs) != 0 || write.unprovenTarget != "" || write.agent != writes[0].agent || write.trace != writes[0].trace) {
			return nil, errTraceDeletionUnavailable
		}
		if write.agent.valid() {
			agents = append(agents, write.agent)
		}
		for _, ref := range write.refs {
			agents = append(agents, ref.deletionAgent)
		}
	}
	slices.SortFunc(agents, compareDeletionAgents)
	fences := map[deletionAgent]traceFence{}
	for _, agent := range slices.Compact(agents) {
		fence, err := s.traceFence(ctx, tx, agent, !optimistic)
		if err != nil {
			return nil, err
		}
		fences[agent] = fence
	}
	// Preserve the original Agent-before-Trace lock order. Never create
	// ownership or evidence for a row that will be retried.
	var busy bool
	// Logs can share a primary key across Trace IDs. Legacy Spans with the
	// same key may also carry different evidence. Defer every version of
	// a blocked key together so a replay cannot reverse their wire order.
	var deferred map[deliveryKey]bool
	deferKey := func(w traceDeletionWrite) {
		if versions == nil {
			return
		}
		if deferred == nil {
			deferred = make(map[deliveryKey]bool)
		}
		deferred[w.deliveryKey(native)] = true
	}
	withoutDeferred := func(batch []traceDeletionWrite) []traceDeletionWrite {
		if len(deferred) == 0 {
			return batch
		}
		return slices.DeleteFunc(batch, func(w traceDeletionWrite) bool { return deferred[w.deliveryKey(native)] })
	}
	var keys []traceSourceKey
	open := writes[:0]
	for _, write := range writes {
		blocked := fences[write.agent].blocks(write.trace.TraceID)
		if write.unprovenTarget != "" && fences[write.agent].blocks(write.unprovenTarget) {
			blocked = true
		}
		for _, ref := range write.refs {
			blocked = blocked || fences[ref.deletionAgent].blocks(ref.Trace)
		}
		if blocked {
			busy = true
			deferKey(write)
			continue
		}
		open = append(open, write)
	}
	writes = withoutDeferred(open)
	if busy && len(writes) == 0 {
		return nil, errTraceDeletionBusy
	}
	for _, write := range writes {
		if acceptsTraceDeletionID(write.trace.TraceID) {
			keys = append(keys, write.trace)
		}
		if write.unprovenTarget != "" {
			keys = append(keys, traceSourceKey{write.trace.OrgID, write.trace.SpaceID, write.unprovenTarget})
		}
		for _, ref := range write.refs {
			keys = append(keys, traceSourceKey{ref.Org, ref.Space, ref.Trace})
		}
	}
	slices.SortFunc(keys, compareSourceKeys)
	keys = slices.Compact(keys)
	state, err := s.lockTraceKeys(ctx, tx, keys)
	if err != nil {
		return nil, err
	}
	// begin and commit reserve even absent requested IDs through selectOwned.
	// Under READ COMMITTED an active deletion that raced the initial filter
	// is now visible. A later begin must wait for this Trace to commit. No
	// Agent row lock may be taken after the ordered Trace locks.
	if optimistic && len(writes) > 0 {
		gate, err := s.traceFence(ctx, tx, writes[0].agent, false)
		if err != nil {
			return nil, err
		}
		if gate.blocks(writes[0].trace.TraceID) {
			return nil, errTraceDeletionBusy
		}
	}
	markers, err := s.readTraceMarkers(ctx, tx, keys)
	if err != nil {
		return nil, err
	}
	// An unverified evidence target can introduce additional owners. Resolve
	// their fences before creating any receipts or recording ownership.
	open = writes[:0]
rowsLoop:
	for _, write := range writes {
		marked := markers[write.trace]
		if marked[write.agent.Agent] || write.agent.Agent == "" && len(marked) > 0 {
			continue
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

		if write.unprovenTarget != "" {
			key := traceSourceKey{write.trace.OrgID, write.trace.SpaceID, write.unprovenTarget}
			if len(markers[key]) > 0 {
				continue
			}
			for _, agent := range state[key].Owners {
				scope := deletionAgent{key.OrgID, key.SpaceID, agent}
				gate, ok := fences[scope]
				if !ok {
					gate, err = s.traceFence(ctx, tx, scope, false)
					if err != nil {
						return nil, err
					}
					fences[scope] = gate
				}
				if gate.blocks(key.TraceID) {
					busy = true
					deferKey(write)
					continue rowsLoop
				}
			}
		}

		open = append(open, write)
	}
	writes, err = versions.pending(ctx, tx, withoutDeferred(open))
	if err != nil {
		return nil, err
	}
	if len(writes) == 0 {
		if busy {
			return nil, errTraceDeletionBusy
		}
		return nil, nil
	}
	var unseen []traceSourceKey
	for _, key := range keys {
		if state[key].SourceID == "" {
			unseen = append(unseen, key)
		}
	}
	retained, err := s.retainedTraceKeys(ctx, tx, unseen, w1)
	if err != nil {
		return nil, err
	}
	touched := map[traceSourceKey]bool{}
	live := make([][]any, 0, len(rows))
	accepted := make([]traceDeletionWrite, 0, len(rows))
	for _, write := range writes {
		owner, linked := state[write.trace]
		if !linked {
			live = append(live, write.row)
			continue
		}
		changes := owner.SourceID == "" || native && !owner.Native || write.agent.Agent != "" && !slices.Contains(owner.Owners, write.agent.Agent) || !owner.Incomplete && (write.agent.Agent == "" || owner.Epoch != s.epoch || s.epoch == "")
		if changes {
			if owner.SourceID == "" {
				owner.SourceID, err = newDeletionSourceID()
				if err != nil {
					return nil, err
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
		live = append(live, write.row)
	}
	updated := make([]traceSourceKey, 0, len(touched))
	for _, key := range keys {
		if touched[key] {
			updated = append(updated, key)
		}
	}
	if err = s.saveTraceOwnershipBatch(ctx, tx, updated, state); err != nil {
		return nil, err
	}
	for _, write := range accepted {
		if len(write.refs) > 0 {
			if err = s.linkEvidence(ctx, tx, write); err != nil {
				return nil, err
			}
		}
	}
	// Legacy OTLP has one retry status per request. Allow the caller to
	// commit the disjoint upserts first. W1 already splits by Trace.
	if busy {
		return live, errTraceDeletionBusy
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
	gate, err := s.traceFence(ctx, tx, scope, true)
	if err != nil || gate.blocks(trace) {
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
