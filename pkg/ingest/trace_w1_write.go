package ingest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

const w1Deleted w1Rejection = "deleted_or_stale_evidence"

func w1BatchedProbesEnabled() bool {
	mode := os.Getenv("SIGNOZ_AIVISION_TRACE_ADMISSION_TRIAL")
	return mode == "3" || mode == "4"
}

type w1TraceState struct {
	revision, bytes, spans uint64
	emptyProven            bool
}
type w1SpanFact struct {
	bytes uint64
	input string
}
type w1ChunkOutcome struct {
	w1Receipt
	committed bool
}

type w1ChunkRow struct {
	candidate *w1SpanCandidate
	values    []any
	stored    uint64
	replace   bool
}

func w1MaterializeChunk(items []*w1SpanCandidate) ([]w1ChunkRow, error) {
	rows := make([]w1ChunkRow, 0, len(items))
	var lastScope *w1SpanContext
	var rowContext spanRowContext
	for _, item := range items {
		if item.scope != lastScope {
			resource := item.scope.resource.Resource().Attributes()
			resourceJSON, err := jsonString(resource.AsRaw())
			if err != nil {
				return nil, err
			}
			rowContext, err = item.scope.rowContext(resourceJSON, attributeString(resource, "service.name"))
			if err != nil {
				return nil, err
			}
			lastScope = item.scope
		}
		rowContext.correlation = item.correlation
		values, err := mapSpanRow(item.span, 0, rowContext)
		if err != nil {
			return nil, err
		}
		rows = append(rows, w1ChunkRow{candidate: item, values: values})
	}
	return rows, nil
}

var errMediaNeedsTransaction = errors.New("media requires storage")

// Media projection and evidence linking can write side tables before the
// final size is known. Give those Spans their own rollback boundary.
func (item *w1SpanCandidate) requiresOwnTransaction() bool {
	if _, ok := item.scope.resource.Resource().Attributes().Get(traceDeletionEvidencePublisher); ok {
		return true
	}
	attrs := item.span.Attributes()
	for key := range mediaDirections {
		v, ok := attrs.Get(key)
		if !ok || v.Type() != pcommon.ValueTypeStr {
			continue
		}
		// A plain text prompt or JSON conversation with no media stays in
		// the ordinary chunk. Reuse exactly the media projector's grammar.
		raw := v.Str()
		projected, err := projectTraceMedia(raw, 16<<20, func(traceMedia) (string, error) { return "", errMediaNeedsTransaction })
		if err != nil || projected != raw {
			return true
		}
	}
	return false
}

func w1ChunkLength(items []*w1SpanCandidate) int {
	var bytes uint64
	for i, item := range items {
		if i == w1ChunkSpanLimit || item.bytes > w1ChunkByteLimit-bytes {
			return i
		}
		if item.isolated {
			return max(1, i)
		}
		bytes += item.bytes
	}
	return len(items)
}

func (ep *endpoint) writeW1Plan(ctx context.Context, plan *w1TracePlan) error {
	var firstErr error
	for _, group := range plan.groups {
		if group.mixedOwners {
			continue
		}
		rejected := group.rejected
		for items := group.items; len(items) > 0; {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			n := w1ChunkLength(items)
			if n == 0 {
				return fmt.Errorf("invalid W1 chunk size")
			}
			rows, err := w1MaterializeChunk(items[:n])
			if err != nil {
				return err
			}
			result, err := ep.writeW1Chunk(ctx, group, rows, rejected)
			if err != nil {
				// The native response is retryable. Still attempt unrelated
				// Traces before returning, without retrying a failed chunk here.
				if firstErr == nil {
					firstErr = err
				}
				break
			}
			for reason, count := range result.reasons {
				plan.receipt.reject(reason, count)
				if reason == w1TraceCapacityExceeded || reason == w1NormalizedRowTooLarge {
					rejected += count
				}
			}
			if result.committed {
				rejected = 0
			}
			items = items[n:]
		}
		if rejected > 0 {
			if err := ep.recordW1Rejections(ctx, group, rejected); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// This is an attempt counter, not a revision or a count of distinct Spans.
// Known rejections commit with the next accepted write for that Trace.
// Only a remainder with no changed rows uses this owner-scoped UPDATE.
// No new directory is created for a rejected-only Trace.
func (ep *endpoint) recordW1Rejections(ctx context.Context, group *w1TraceGroup, n int) error {
	key, owner := group.key, group.owner
	// A fully rejected group may never enter writeW1Chunk. Its counter
	// must respect the same fence. Skipping the attempt does not change
	// the permanent rejection receipt or create a directory for a bad ID.
	if owner.agent == "" {
		return nil
	}
	tx, err := ep.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	fence, err := ep.traceDeletion.traceFence(ctx, tx, deletionAgent{key.OrgID, key.SpaceID, owner.agent}, true)
	if err != nil || fence.blocks(key.TraceID) {
		return err
	}
	_, err = tx.ExecContext(ctx, "UPDATE "+tableName(ep.cfg.TablePrefix, w1TraceTable)+
		" SET rejected_spans=LEAST(rejected_spans,18446744073709551615-?)+? WHERE "+storedDeletionTraceWhere+
		" AND BINARY agent_uuid=BINARY ? AND BINARY user_id=BINARY ? AND BINARY agent_product=BINARY ?",
		n, n, key.OrgID, key.SpaceID, key.TraceID, key.OrgID, key.SpaceID, key.TraceID, owner.agent, owner.user, owner.product)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// The write revision survives projection cleanup and rebuild. Its authority
// comes from the same deletion/maintenance locks as the raw write, never from
// equality with an independently repaired projection revision.
func (ep *endpoint) readW1TraceState(ctx context.Context, tx *sql.Tx, group *w1TraceGroup) (w1TraceState, w1Rejection, error) {
	key := group.key
	args := []any{key.OrgID, key.SpaceID, key.TraceID}
	var state w1TraceState
	var stored traceSourceKey
	var owner w1Owner
	err := tx.QueryRowContext(ctx, "SELECT org_id,space_id,trace_id,write_revision,normalized_bytes,accepted_spans,agent_uuid,user_id,agent_product FROM "+tableName(ep.cfg.TablePrefix, w1TraceTable)+" WHERE "+deletionTraceWhere+" FOR UPDATE", args...).
		Scan(&stored.OrgID, &stored.SpaceID, &stored.TraceID, &state.revision, &state.bytes, &state.spans, &owner.agent, &owner.user, &owner.product)
	if err == nil {
		if stored != key || state.revision == 0 || state.spans == 0 {
			return state, w1LegacyCapacityUnproven, nil
		}
		if owner != group.owner {
			return state, w1ConflictingOwners, nil
		}
		return state, "", nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return state, "", err
	}
	// Never charge a legacy Trace as empty. This also catches physical
	// collation aliases and partially removed sidecars without reading LOBs.
	if w1BatchedProbesEnabled() {
		// One round trip, still two independent existence checks. Do not
		// join on the raw and sidecar keys: their collations may differ.
		query := "SELECT EXISTS(SELECT 1 FROM " + ep.tracesTable + " WHERE " + deletionTraceWhere + "), EXISTS(SELECT 1 FROM " + tableName(ep.cfg.TablePrefix, w1SpanTable) + " WHERE " + deletionTraceWhere + ")"
		var raw, sidecar int
		if err := tx.QueryRowContext(ctx, query, key.OrgID, key.SpaceID, key.TraceID, key.OrgID, key.SpaceID, key.TraceID).Scan(&raw, &sidecar); err != nil {
			return state, "", err
		}
		if raw != 0 || sidecar != 0 {
			return state, w1LegacyCapacityUnproven, nil
		}
		state.emptyProven = true
		return state, "", nil
	}
	for _, table := range []string{ep.tracesTable, tableName(ep.cfg.TablePrefix, w1SpanTable)} {
		var hit int
		err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+table+" WHERE "+deletionTraceWhere+" LIMIT 1", args...).Scan(&hit)
		if err == nil {
			return state, w1LegacyCapacityUnproven, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return state, "", err
		}
	}
	return state, "", nil
}

// Read only the candidate IDs, in two bounded index probes per chunk. The
// raw table may have a different collation, so compare returned keys exactly.
func (ep *endpoint) readW1SpanFacts(ctx context.Context, tx *sql.Tx, key traceSourceKey, chunk []w1ChunkRow) (map[string]w1SpanFact, w1Rejection, error) {
	args := []any{key.OrgID, key.SpaceID, key.TraceID}
	ids := map[string]bool{}
	for _, row := range chunk {
		args = append(args, row.candidate.id)
		ids[row.candidate.id] = true
	}
	where := " WHERE " + deletionTraceWhere + " AND span_id IN (" + strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",") + ")"
	facts := make(map[string]w1SpanFact)
	rawCount := 0
	for _, raw := range []bool{false, true} {
		suffix := ",normalized_bytes,input_sha256 FROM " + tableName(ep.cfg.TablePrefix, w1SpanTable)
		if raw {
			suffix = " FROM " + ep.tracesTable
		}
		rows, err := tx.QueryContext(ctx, "SELECT org_id,space_id,trace_id,span_id"+suffix+where, args...)
		if err != nil {
			return nil, "", err
		}
		defer rows.Close()
		for rows.Next() {
			var found traceSourceKey
			var id string
			var f w1SpanFact
			dest := []any{&found.OrgID, &found.SpaceID, &found.TraceID, &id}
			if !raw {
				dest = append(dest, &f.bytes, &f.input)
			}
			if err := rows.Scan(dest...); err != nil {
				return nil, "", err
			}
			if found != key || !ids[id] {
				return nil, w1LegacyCapacityUnproven, nil
			}
			if raw {
				if _, ok := facts[id]; !ok {
					return nil, w1LegacyCapacityUnproven, nil
				}
				rawCount++
			} else {
				if len(f.input) != 64 || f.bytes == 0 {
					return nil, w1LegacyCapacityUnproven, nil
				}
				facts[id] = f
			}
		}
		if err := rows.Err(); err != nil {
			return nil, "", err
		}
	}
	if rawCount != len(facts) {
		return nil, w1LegacyCapacityUnproven, nil
	}
	return facts, "", nil
}

func (s *w1TraceState) accept(old w1SpanFact, size uint64) w1Rejection {
	if old.bytes > s.bytes || s.bytes-old.bytes > math.MaxUint64-size {
		return w1LegacyCapacityUnproven
	}
	nextBytes := s.bytes - old.bytes + size
	nextCount := s.spans
	if old.input == "" {
		if nextCount == math.MaxUint64 {
			return w1LegacyCapacityUnproven
		}
		nextCount++
	}
	if (nextBytes > w1TraceByteLimit && nextBytes > s.bytes) || (nextCount > w1TraceSpanLimit && nextCount > s.spans) {
		return w1TraceCapacityExceeded
	}
	s.bytes, s.spans = nextBytes, nextCount
	return ""
}

func (ep *endpoint) writeW1Chunk(ctx context.Context, group *w1TraceGroup, chunk []w1ChunkRow, pending int) (w1ChunkOutcome, error) {
	var result w1ChunkOutcome
	rejectChunk := func(reason w1Rejection) (w1ChunkOutcome, error) {
		var rejected w1ChunkOutcome
		for _, row := range chunk {
			rejected.reject(reason, row.candidate.occurrences)
		}
		return rejected, nil
	}
	var opts *sql.TxOptions
	if traceConcurrencyTrial() {
		opts = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := ep.db.BeginTx(ctx, opts)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	fence, err := ep.beginW1Write(ctx, tx, chunk)
	if err != nil {
		return result, err
	}
	tracking, _ := fence.State()
	key, prefix := group.key, ep.cfg.TablePrefix
	versions := ep.deliveryVersions(true)
	// prepareWrites locks every valid destination before checking delivery.
	// This W1 chunk contains just one such Trace. Bind the shortcut to this
	// READ COMMITTED transaction, never a log, legacy writer or packer.
	if opts != nil && versions != nil && versions.packed && acceptsTraceDeletionID(key.TraceID) {
		versions.snapshotTx = tx
	}
	values := make([][]any, len(chunk))
	for i, row := range chunk {
		values[i] = row.values
		if versions != nil {
			versions.hashes[&row.values[0]] = row.candidate.signature
		}
	}
	// Before acquiring the source lock, honor deletion gates, markers,
	// evidence and revision floors in the same order as the legacy writer.
	live, err := ep.traceDeletion.prepareWrites(ctx, tx, values, true, ep.cfg.OrgID, true, versions, fence.optimistic)
	if errors.Is(err, errTraceDeletionInvalid) {
		return rejectChunk(w1InvalidField)
	}
	if err != nil {
		return result, err
	}
	if versions != nil {
		// The planner has already deduplicated W1 identities. Exclude only
		// versions known to have committed, never a rejected or deleted row.
		chunk = slices.DeleteFunc(chunk, func(row w1ChunkRow) bool { return versions.hashes[&row.values[0]] == "" })
	}
	if len(live) != len(chunk) {
		return rejectChunk(w1Deleted)
	}
	if len(chunk) == 0 {
		return result, nil
	}
	if tracking {
		if err := LockTraceSource(ctx, tx, prefix, key.OrgID, key.SpaceID, key.TraceID); err != nil {
			return result, err
		}
	}
	state, reason, err := ep.readW1TraceState(ctx, tx, group)
	if err != nil {
		return result, err
	}
	if reason != "" {
		return rejectChunk(reason)
	}
	var facts map[string]w1SpanFact
	if state.revision != 0 {
		facts, reason, err = ep.readW1SpanFacts(ctx, tx, key, chunk)
		if err != nil {
			return result, err
		}
		if reason != "" {
			return rejectChunk(reason)
		}
	}
	var applied [][]any
	changed := make([]w1ChunkRow, 0, len(chunk))
	for _, row := range chunk {
		item := row.candidate
		old := facts[item.id]
		if versions != nil {
			applied = append(applied, row.values)
		}
		if old.input == item.signature {
			continue
		}
		row.replace = old.input != ""
		row.stored = item.bytes
		if item.isolated {
			projected, err := prepareTraceMediaRows(ctx, tx, prefix, [][]any{row.values})
			if err != nil {
				return result, err
			}
			row.values = projected[0]
			_, row.stored, err = w1NormalizedFacts(row.values)
			if err != nil {
				return result, err
			}
			if row.stored > w1NormalizedRowLimit {
				return rejectChunk(w1NormalizedRowTooLarge)
			}
		}
		// A historical row has no pre-projection input digest. Check its
		// stored value only on a possible replay, after media projection.
		if old.input == w1HistoricalInput && old.bytes == row.stored {
			same, err := ep.matchesHistoricalRow(ctx, tx, row.values)
			if err != nil {
				return result, err
			}
			if same {
				continue
			}
		}
		reason = state.accept(old, row.stored)
		if reason == w1LegacyCapacityUnproven {
			return rejectChunk(reason)
		}
		if reason != "" {
			if versions != nil {
				applied = applied[:len(applied)-1]
			}
			result.reject(reason, item.occurrences)
			continue
		}
		changed = append(changed, row)
	}
	if err := versions.record(ctx, tx, applied); err != nil {
		return result, err
	}
	if len(changed) == 0 {
		// A row that predates receipt tracking may match the current value.
		// Remember that successful version even if no raw update was required.
		if len(applied) > 0 {
			return result, fence.Commit(ctx)
		}
		return result, nil
	}
	if err := ep.storeW1Rows(ctx, tx, group, state, changed, tracking, pending+result.rejected); err != nil {
		return result, err
	}
	if err := fence.Commit(ctx); err != nil {
		return result, err
	}
	result.committed = true
	return result, nil
}

// The empty proof belongs to this locked transaction only. After all
// inserts succeed, their bound timestamp values are the entire time index
// for a fresh Trace. Unrecognized row shapes fall back to the index.
func (s w1TraceState) freshBounds(rows []w1ChunkRow) (uint64, uint64, bool) {
	if !s.emptyProven || s.revision != 0 || s.spans != uint64(len(rows)) || len(rows) == 0 {
		return 0, 0, false
	}
	lo, hi := uint64(math.MaxUint64), uint64(0)
	for _, row := range rows {
		if row.replace || len(row.values) < 3 {
			return 0, 0, false
		}
		stamp, ok := row.values[2].(string)
		if !ok {
			return 0, 0, false
		}
		n, e := strconv.ParseUint(stamp, 10, 64)
		if e != nil {
			return 0, 0, false
		}
		lo, hi = min(lo, n), max(hi, n)
	}
	return lo, hi, true
}

const (
	w1InsertRows  = 64
	w1InsertBytes = 1 << 20
)

// Bound the combined argument payload for a pair of INSERTs, independently
// of the per-transaction W1 limits. A single admitted row can be larger.
func w1ArgumentBytes(args []any) int {
	n := 0
	for _, arg := range args {
		switch v := arg.(type) {
		case string:
			n += len(v)
		case []byte:
			n += len(v)
		default:
			n += 16
		}
	}
	return n
}

// Start at a new row and stop before any replacement. Both tables use the
// same boundaries and order. Neither statement is allowed to upsert.
func (ep *endpoint) insertW1Batch(ctx context.Context, tx *sql.Tx, spanTable string, key traceSourceKey, rows []w1ChunkRow) (int, error) {
	const factTuple = "(?,?,?,?,?,?,?)"
	_, tuple, ok := strings.Cut(spanInsertColumns, " VALUES ")
	if !ok {
		return 0, fmt.Errorf("invalid span insert template")
	}
	limit := min(len(rows), w1InsertRows)
	raw := make([]any, 0, 31*limit)
	facts := make([]any, 0, 7*limit)
	n, size := 0, 0
	for _, row := range rows[:limit] {
		if row.replace {
			break
		}
		fact := []any{key.OrgID, key.SpaceID, key.TraceID, row.candidate.id, row.values[2], row.stored, row.candidate.signature}
		next := w1ArgumentBytes(row.values) + w1ArgumentBytes(fact)
		if n != 0 && size+next > w1InsertBytes {
			break
		}
		raw = append(raw, row.values...)
		facts = append(facts, fact...)
		n++
		size += next
	}
	if n == 0 {
		return 0, fmt.Errorf("missing new W1 span")
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+ep.tracesTable+spanInsertColumns+strings.Repeat(","+tuple, n-1), raw...); err != nil {
		return 0, err
	}
	query := "INSERT INTO " + spanTable + " (org_id,space_id,trace_id,span_id,timestamp,normalized_bytes,input_sha256) VALUES " + factTuple + strings.Repeat(","+factTuple, n-1)
	if _, err := tx.ExecContext(ctx, query, facts...); err != nil {
		return 0, err
	}
	return n, nil
}

// Plain INSERT and exact UPDATE keep a collation alias or unrelated UNIQUE
// constraint from redirecting an upsert into somebody else's record.
func (ep *endpoint) storeW1Rows(ctx context.Context, tx *sql.Tx, group *w1TraceGroup, state w1TraceState, rows []w1ChunkRow, tracking bool, rejected int) error {
	key, owner := group.key, group.owner
	prefix := ep.cfg.TablePrefix
	spanTable := tableName(prefix, w1SpanTable)
	for pending := rows; len(pending) > 0; {
		row := pending[0]
		if !row.replace {
			n, err := ep.insertW1Batch(ctx, tx, spanTable, key, pending)
			if err != nil {
				return err
			}
			pending = pending[n:]
			continue
		}
		values, item := row.values, row.candidate
		result, err := tx.ExecContext(ctx, "UPDATE "+ep.tracesTable+spanExactUpdateColumns, spanExactUpdateArgs(values)...)
		if err := w1RequireOne(result, err); err != nil {
			return err
		}
		result, err = tx.ExecContext(ctx, "UPDATE "+spanTable+" SET timestamp=?,normalized_bytes=?,input_sha256=? WHERE "+deletionTraceWhere+" AND span_id=?",
			values[2], row.stored, item.signature, key.OrgID, key.SpaceID, key.TraceID, item.id)
		if err := w1RequireOne(result, err); err != nil {
			return err
		}
		pending = pending[1:]
	}
	// Replacements can move either endpoint inwards. Resolve both from the
	// narrow time index instead of aggregating attributes or full raw rows.
	start, end, fresh := state.freshBounds(rows)
	if !fresh {
		if err := tx.QueryRowContext(ctx, "SELECT MIN(timestamp),MAX(timestamp) FROM "+spanTable+" WHERE "+deletionTraceWhere,
			key.OrgID, key.SpaceID, key.TraceID).Scan(&start, &end); err != nil {
			return err
		}
	}
	ledger := tableName(prefix, w1TraceTable)
	if state.revision == 0 {
		_, err := tx.ExecContext(ctx, "INSERT INTO "+ledger+" (org_id,space_id,trace_id,write_revision,min_timestamp,max_timestamp,normalized_bytes,accepted_spans,rejected_spans,agent_uuid,user_id,agent_product) VALUES (?,?,?,1,?,?,?,?,?,?,?,?)",
			key.OrgID, key.SpaceID, key.TraceID, start, end, state.bytes, state.spans, rejected, owner.agent, owner.user, owner.product)
		if err != nil {
			return err
		}
	} else {
		result, err := tx.ExecContext(ctx, "UPDATE "+ledger+" SET write_revision=write_revision+1,min_timestamp=?,max_timestamp=?,normalized_bytes=?,accepted_spans=?,rejected_spans=LEAST(rejected_spans,18446744073709551615-?)+? WHERE "+deletionTraceWhere+" AND write_revision=?", start, end, state.bytes, state.spans, rejected, rejected, key.OrgID, key.SpaceID, key.TraceID, state.revision)
		if err := w1RequireOne(result, err); err != nil {
			return err
		}
	}
	if tracking {
		result, err := tx.ExecContext(ctx, "UPDATE "+tableName(prefix, "trace_sources")+" SET source_revision=source_revision+1,user_id=?,agent_product=?,scope_valid=TRUE,min_timestamp=?,max_timestamp=?,dirty=TRUE WHERE "+storedDeletionTraceWhere,
			owner.user, owner.product, start, end, key.OrgID, key.SpaceID, key.TraceID, key.OrgID, key.SpaceID, key.TraceID)
		if err := w1RequireOne(result, err); err != nil {
			return err
		}
		return ep.traceDeletion.applyRevisionFloors(ctx, tx, [][]any{rows[0].values})
	}
	return nil
}

func w1RequireOne(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return fmt.Errorf("W1 write lost its exact state row")
	}
	return nil
}
