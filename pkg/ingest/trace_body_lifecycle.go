package ingest

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

// Record the reverse key on both tables. A missing view must not strand
// blocks, and a corrupt object_id must never direct a delete at another Span.
// Only attributes and payload within one Span can share an object.
const bodyLineageDDL = "org_id VARBINARY(255) NOT NULL,space_id VARBINARY(255) NOT NULL,trace_id VARBINARY(32) NOT NULL,span_id VARBINARY(16) NOT NULL," +
	"agent_id VARBINARY(255) NOT NULL,source_id VARBINARY(32) NOT NULL,source_epoch VARBINARY(255) NOT NULL,write_revision BIGINT UNSIGNED NOT NULL," +
	"KEY idx_body_source(org_id,space_id,trace_id,span_id)"
const bodyLineageColumns = "org_id,space_id,trace_id,span_id,agent_id,source_id,source_epoch,write_revision"
const bodyLineageValues = "?,?,?,?,?,?,?,?"
const bodyLineageMatch = deletionTraceWhere + " AND span_id=? AND agent_id=? AND source_id=? AND source_epoch=? AND write_revision=?"

type bodyLineage struct {
	span          BodySpan
	source, epoch string
	revision      uint64
}

func (b bodyLineage) args() []any {
	s := b.span
	return []any{s.Org, s.Space, s.Trace, s.Span, s.Agent, b.source, b.epoch, b.revision}
}

func (b bodyLineage) current(store traceDeletionStore, owner traceOwnership) bool {
	return b.epoch != "" && b.epoch == store.epoch && b.epoch == owner.Epoch && acceptsTraceDeletionID(b.source) &&
		b.source == owner.SourceID && owner.exclusivelyOwnedBy(b.span.Agent) && b.revision > 0
}

// BodyTrialPublication pins a single offline job. Queue the returned job,
// never a bare Span ID. A retry must retain the original source and revision.
type BodyTrialPublication struct {
	lineage             bodyLineage
	agents              []deletionAgent
	layout              bodyLayout
	timestamp           uint64
	attributes, payload [sha256.Size]byte
}

// PrepareBodyTrial takes no write locks. Publication rechecks the selection
// after acquiring the same Agent and Trace locks as ingest and deletion.
func PrepareBodyTrial(ctx context.Context, db *sql.DB, s BodySpan, dated bool) (BodyTrialPublication, error) {
	var job BodyTrialPublication
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return job, err
	}
	defer tx.Rollback()
	o, err := s.scope(ctx, tx)
	if err != nil {
		return job, err
	}
	item := o.Items[0]
	src, err := o.source(ctx, tx, item)
	if err != nil {
		return job, bodySourceError(err)
	}
	agents, err := s.checkOrigin(ctx, tx, src.owner, src.stamp)
	if err != nil {
		return job, err
	}
	b := bodyLineage{s, src.owner.SourceID, src.owner.Epoch, item.Revision}
	if !b.current(newTraceDeletionStore(nil, s.Prefix, ""), src.owner) {
		return job, ErrBodyUnavailable
	}
	// A legacy writer can invalidate the ledger and a later rebuild can
	// reuse revision 1. Pin both original digests and the physical row.
	if src.bytes < 1 || src.bytes > shadowComponentMax {
		return job, errBodyLimit
	}
	var a, p []byte
	q := "SELECT UNHEX(SHA2(attributes,256)),UNHEX(SHA2(payload,256))" + src.sql + " AND OCTET_LENGTH(payload) BETWEEN 1 AND ?"
	if err = tx.QueryRowContext(ctx, q, append(src.args, shadowComponentMax)...).Scan(&a, &p); err != nil {
		return job, bodySourceError(err)
	}
	if len(a) != sha256.Size || len(p) != sha256.Size {
		return job, ErrBodyUnavailable
	}
	return BodyTrialPublication{agents: agents, lineage: b, layout: bodyLayout{dated: dated}, timestamp: src.timestamp, attributes: [32]byte(a), payload: [32]byte(p)}, nil
}

// Publish inserts a complete pair or rolls back. A duplicate key is a
// refusal. Never overwrite an existing revision or publish an old selection
// as a new one. The originating binding is fixed by the caller.
func (j BodyTrialPublication) Publish(ctx context.Context, db *sql.DB) error {
	b, l := j.lineage, j.layout
	s := b.span
	if !tablePrefixPattern.MatchString(s.Prefix) || b.source == "" || b.epoch == "" || b.revision == 0 {
		return ErrBodyUnavailable
	}
	bodyTrialWriters.Add(1)
	defer bodyTrialWriters.Add(-1)
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	store := newTraceDeletionStore(nil, s.Prefix, "")
	// Keep sorted Agent locks until commit. scope/source and checkOrigin
	// below revalidate each exact key under those locks, including references
	// whose emitter and source share an Agent but have different Trace IDs.
	for _, agent := range j.agents {
		if _, err := store.lockGate(ctx, tx, agent); err != nil {
			return err
		}
	}
	key := traceSourceKey{s.Org, s.Space, s.Trace}
	owner, err := store.lockTrace(ctx, tx, key)
	if err != nil {
		return err
	}
	if !b.current(store, owner) {
		return ErrBodyUnavailable
	}
	o, err := s.scope(ctx, tx)
	if err != nil {
		return err
	}
	if o.Items[0].Revision != b.revision {
		return ErrBodyUnavailable
	}
	// publishBodyPairTo checks the marker, owner, stored row and W1 facts
	// again inside this transaction before transferring any payload bytes.
	if _, err = publishBodyPairTo(ctx, tx, o, o.Items[0], l.blocks(s.Prefix), l.views(s.Prefix), 0, l.dated, &j); err != nil {
		return bodySourceError(err)
	}
	return tx.Commit()
}

var bodyTrialTables = []string{bodyBlocks, bodyViews, bodyBlocks + "_day", bodyViews + "_day"}

func (s traceDeletionStore) purgeBodyCopies(ctx context.Context, tx *sql.Tx, optional map[string]bool, key traceSourceKey, span string, source *traceDeletionSource) error {
	// Delete by origin across all revisions and partitions. Fail closed if a
	// distinct incarnation remains. Evidence may already have been replaced,
	// in which case only its rebuildable cache is invalidated.
	where := deletionTraceWhere
	args := []any{key.OrgID, key.SpaceID, key.TraceID}
	if span != "" {
		where += " AND span_id=?"
		args = append(args, span)
	}
	remove, values := where, args
	if source != nil {
		remove += " AND agent_id=? AND source_id=? AND source_epoch=?"
		values = append(values, source.Agent, source.Source, s.epoch)
	}
	for _, name := range bodyTrialTables {
		if !optional[name] {
			continue
		}
		table := s.table(name)
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE "+remove, values...); err != nil {
			return err
		}
		var one int
		err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+table+" WHERE "+where+" LIMIT 1", args...).Scan(&one)
		if err == nil {
			return errTraceNotDeletable
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	return nil
}

// Historical rows with no epoch may still have a separately authorized
// original. An explicit conflicting epoch cannot authorize a raw retry.
func (s BodySpan) checkOrigin(ctx context.Context, tx *sql.Tx, owner traceOwnership, stamp string) ([]deletionAgent, error) {
	store := newTraceDeletionStore(nil, s.Prefix, "")
	if owner.Epoch != "" && (owner.Epoch != store.epoch || !owner.exclusivelyOwnedBy(s.Agent) || !acceptsTraceDeletionID(owner.SourceID)) {
		return nil, ErrBodyUnavailable
	}
	agents := []deletionAgent{{s.Org, s.Space, s.Agent}}
	var resource struct {
		Evidence bool `json:"aivision.internal.evidence_publisher"`
	}
	if json.Unmarshal([]byte(stamp), &resource) != nil {
		return nil, ErrBodyUnavailable
	}
	if !resource.Evidence {
		return agents, nil
	}

	// The evidence emitter may be a different Agent. Check each referenced
	// source against both its inverse link and its current ownership. Bound
	// the reference list independently of the rest of the Span.
	const maxRefsBytes = 2 << 20
	var raw []byte
	q := "SELECT LEFT(CAST(JSON_UNQUOTE(JSON_EXTRACT(attributes,'$.\"" + traceDeletionSourceRefs + "\"')) AS BINARY),?) FROM " + spansTable(s.Prefix) + " WHERE " + storedEvidenceSpanWhere
	if err := tx.QueryRowContext(ctx, q, maxRefsBytes+1, s.Org, s.Space, s.Trace, s.Org, s.Space, s.Trace, s.Span).Scan(&raw); err != nil {
		return nil, bodySourceError(err)
	}
	var refs []traceDeletionSource
	if len(raw) > maxRefsBytes || json.Unmarshal(raw, &refs) != nil || len(refs) == 0 || len(refs) > 1000 {
		return nil, ErrBodyUnavailable
	}
	pending := make(map[traceDeletionSource]bool, len(refs))
	for _, ref := range refs {
		if ref.Org != s.Org || ref.Space != s.Space || !ref.valid() || !acceptsTraceDeletionID(ref.Trace) || !acceptsTraceDeletionID(ref.Source) {
			return nil, ErrBodyUnavailable
		}
		pending[ref] = true
		agents = append(agents, ref.deletionAgent)
	}
	q = "SELECT e.trace_id,e.source_id,o.provenance FROM " + store.table(evidenceDeletionTable) + " e JOIN " + store.table(ownershipDeletionTable) +
		" o ON o.org_id=e.org_id AND o.space_id=e.space_id AND o.trace_id=e.trace_id WHERE e.org_id=? AND e.space_id=? AND e.artifact_trace_id=? AND e.artifact_span_id=?" +
		" AND NOT EXISTS (SELECT 1 FROM " + store.table(markerDeletionTable) + " m WHERE m.org_id=e.org_id AND m.space_id=e.space_id AND m.trace_id=e.trace_id) LIMIT 1001"
	rows, err := tx.QueryContext(ctx, q, s.Org, s.Space, s.Trace, s.Span)
	if err != nil {
		return nil, bodySourceError(err)
	}
	defer rows.Close()
	for rows.Next() {
		var ref traceDeletionSource
		var encoded []byte
		var prior traceOwnership
		if err = rows.Scan(&ref.Trace, &ref.Source, &encoded); err != nil {
			return nil, err
		}
		if json.Unmarshal(encoded, &prior) != nil || len(prior.Owners) != 1 || !prior.exclusivelyOwnedBy(prior.Owners[0]) || prior.SourceID != ref.Source || prior.Epoch == "" || prior.Epoch != store.epoch {
			continue
		}
		ref.deletionAgent = deletionAgent{s.Org, s.Space, prior.Owners[0]}
		delete(pending, ref)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(pending) > 0 {
		return nil, ErrBodyUnavailable
	}
	slices.SortFunc(agents, compareDeletionAgents)
	agents = slices.Compact(agents)
	args := []any{s.Org, s.Space}
	for _, agent := range agents {
		args = append(args, agent.Agent)
	}
	// Read all active requests in one pass and close the result set
	// before fetching commands on this transaction's connection.
	active, err := tx.QueryContext(ctx, "SELECT agent_id,gate_request FROM "+store.table(agentDeletionTable)+" WHERE org_id=? AND space_id=? AND gate_request<>'' AND agent_id IN ("+strings.TrimSuffix(strings.Repeat("?,", len(agents)), ",")+")", args...)
	if err != nil {
		return nil, err
	}
	defer active.Close()
	commands := map[string]string{}
	for active.Next() {
		var a, request string
		if err := active.Scan(&a, &request); err != nil {
			return nil, err
		}
		commands[a] = request
	}
	if err := active.Err(); err != nil {
		return nil, err
	}
	fences := map[string]traceFence{}
	for agent, command := range commands {
		fence, err := store.fenceForCommand(ctx, tx, deletionAgent{s.Org, s.Space, agent}, command, false)
		if err != nil {
			return nil, err
		}
		fences[agent] = fence
	}
	if fences[s.Agent].blocks(s.Trace) {
		return nil, ErrBodyUnavailable
	}
	for _, ref := range refs {
		if fences[ref.Agent].blocks(ref.Trace) {
			return nil, ErrBodyUnavailable
		}
	}
	return agents, nil
}
