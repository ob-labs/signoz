package ingest

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// Not a hash. A historical stored row cannot establish the incoming digest
// (in particular, media may already have been projected).
const w1HistoricalInput = "----------------------------------------------------------------"

var w1StoredBytesSQL, w1StoredEqualSQL = func() (string, string) {
	var sizes, equal []string
	for _, raw := range strings.Split(spanColumnNames, ",") {
		col := strings.TrimSpace(raw)
		switch col {
		case "timestamp", "flags", "start_time_unix_nano", "end_time_unix_nano", "duration_nano", "status_code":
			equal = append(equal, col+"=CAST(? AS DECIMAL(20,0))")
		default:
			sizes = append(sizes, "COALESCE(OCTET_LENGTH("+col+"),0)")
			equal = append(equal, "BINARY "+col+"=BINARY ?")
		}
	}
	return strings.Join(sizes, "+"), strings.Join(equal, " AND ")
}()

func (ep *endpoint) matchesHistoricalRow(ctx context.Context, tx *sql.Tx, values []any) (bool, error) {
	args := []any{values[0], values[1], values[3], values[4]}
	var one int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+ep.tracesTable+" WHERE "+deletionTraceWhere+" AND span_id=? AND "+w1StoredEqualSQL, append(args, values...)...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// W1ReconcileOptions selects one offline page. PinnedOrg may be set only
// when the original writer used the same deployment-pinned organization.
type W1ReconcileOptions struct {
	Prefix, Org, Space, After string
	Limit                     int
	PinnedOrg, Apply          bool
}

type W1ReconcileItem struct {
	TraceID string `json:"traceId"`
	State   string `json:"state"`
	Spans   int    `json:"spans,omitempty"`
	Bytes   uint64 `json:"normalizedBytes,omitempty"`
}

type W1ReconcilePage struct {
	Items []W1ReconcileItem `json:"items"`
	Next  string            `json:"nextAfter,omitempty"`
}

// ReconcileW1Page never changes raw data, deletion provenance or projection
// revisions. Run against a trusted, quiesced writer cohort. One rejected key
// cannot advance another key's balance or roll back its transaction.
func ReconcileW1Page(ctx context.Context, db *sql.DB, o W1ReconcileOptions) (W1ReconcilePage, error) {
	var page W1ReconcilePage
	if !tablePrefixPattern.MatchString(o.Prefix) || len(o.Org) == 0 || len(o.Org) > 255 || len(o.Space) == 0 || len(o.Space) > 255 ||
		strings.TrimSpace(o.Org) != o.Org || strings.TrimSpace(o.Space) != o.Space || !w1ValidText(o.After, 32) || o.Limit < 1 || o.Limit > 100 {
		return page, fmt.Errorf("invalid W1 reconciliation scope or page")
	}
	if err := verifyW1WriteSchema(ctx, db, o.Prefix); err != nil {
		return page, err
	}
	query := "SELECT DISTINCT trace_id FROM " + spansTable(o.Prefix) + " WHERE org_id=? AND space_id=? AND BINARY org_id=BINARY ? AND BINARY space_id=BINARY ? AND trace_id>? ORDER BY trace_id LIMIT ?"
	rows, err := db.QueryContext(ctx, query, o.Org, o.Space, o.Org, o.Space, o.After, o.Limit+1)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return page, err
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		return page, err
	}
	if err = rows.Close(); err != nil {
		return page, err
	}

	return reconcileW1Keys(ctx, ids, o.Limit, func(work context.Context, item *W1ReconcileItem) (string, error) {
		return o.reconcileOne(work, db, item)
	})
}

func reconcileW1Keys(ctx context.Context, ids []string, limit int, visit func(context.Context, *W1ReconcileItem) (string, error)) (W1ReconcilePage, error) {
	var page W1ReconcilePage
	var failures []error
	for i, id := range ids {
		if i == limit || ctx.Err() != nil {
			if i > 0 {
				page.Next = ids[i-1]
			}
			return page, errors.Join(ctx.Err(), errors.Join(failures...))
		}
		item := W1ReconcileItem{TraceID: id}
		work, cancel := context.WithTimeout(ctx, 10*time.Second)
		state, err := visit(work, &item)
		cancel()
		if err != nil {
			state = "failed"
			failures = append(failures, fmt.Errorf("reconcile item %d: %w", i, err))
		}
		item.State = state
		page.Items = append(page.Items, item)
	}
	return page, errors.Join(failures...)
}

const w1BoundedResource = "CASE WHEN OCTET_LENGTH(resource_attributes)<=65536 THEN resource_attributes ELSE '' END"

// Only trusted string stamps can establish a historical owner. Reject
// duplicate stamps even when the JSON decoder would normally use the last.
func resourceStamps(raw string, rejectNested bool) (map[string]string, bool) {
	if !utf8.ValidString(raw) || !json.Valid([]byte(raw)) {
		return nil, false
	}
	d := json.NewDecoder(strings.NewReader(raw))
	if first, err := d.Token(); err != nil || first != json.Delim('{') {
		return nil, false
	}
	stamps := map[string]string{}
	for d.More() {
		k, err := d.Token()
		if err != nil {
			return nil, false
		}
		name := k.(string)
		if rejectNested && name == "attributes" {
			// The canonical reader may prefer resource.attributes to the flat map.
			return nil, false
		}
		switch name {
		case trustedOrgIDKey, trustedSpaceIDKey, trustedUserIDKey, trustedDeletionAgent, w1TrustedProductKey:
			v, err := d.Token()
			value, ok := v.(string)
			if _, seen := stamps[name]; seen || err != nil || !ok || value == "" {
				return nil, false
			}
			stamps[name] = value
		default:
			var discard json.RawMessage
			if d.Decode(&discard) != nil {
				return nil, false
			}
		}
	}
	return stamps, true
}

// FlatResourceAgent requires an explicit Agent and Space on the physical
// Span. Optional stamps must agree with any requested physical filters.
func FlatResourceAgent(raw, org, space, user, product string) (string, bool) {
	stamps, ok := resourceStamps(raw, true)
	if !ok || stamps[trustedSpaceIDKey] != space {
		return "", false
	}
	for key, expected := range map[string]string{trustedOrgIDKey: org, trustedUserIDKey: user, w1TrustedProductKey: product} {
		if actual, present := stamps[key]; present && expected != "" && actual != expected {
			return "", false
		}
	}
	agent := stamps[trustedDeletionAgent]
	return agent, (deletionAgent{org, space, agent}).valid() && agent == strings.TrimSpace(agent)
}

func (o W1ReconcileOptions) owner(raw string) (w1Owner, bool) {
	stamps, ok := resourceStamps(raw, false)
	if !ok {
		return w1Owner{}, false
	}
	org := stamps[trustedOrgIDKey]
	owner := w1Owner{stamps[trustedDeletionAgent], stamps[trustedUserIDKey], stamps[w1TrustedProductKey]}
	return owner, (org == o.Org || org == "" && o.PinnedOrg) && stamps[trustedSpaceIDKey] == o.Space &&
		(deletionAgent{o.Org, o.Space, owner.agent}).valid() && strings.TrimSpace(owner.agent) == owner.agent &&
		owner.user != "" && owner.product != "" && w1ValidText(owner.user, 255) && w1ValidText(owner.product, 255)
}

func (o W1ReconcileOptions) reconcileOne(ctx context.Context, db *sql.DB, item *W1ReconcileItem) (string, error) {
	key := traceSourceKey{o.Org, o.Space, item.TraceID}
	if !acceptsTraceDeletionID(key.TraceID) {
		return "invalid_id", nil
	}
	args := []any{o.Org, o.Space, key.TraceID}
	raw := spansTable(o.Prefix)
	ledger := tableName(o.Prefix, w1TraceTable)
	facts := tableName(o.Prefix, w1SpanTable)
	var resource string
	if err := db.QueryRowContext(ctx, "SELECT "+w1BoundedResource+" FROM "+raw+" WHERE "+deletionTraceWhere+" LIMIT 1", args...).Scan(&resource); err != nil {
		return "", err
	}
	owner, ok := o.owner(resource)
	if !ok {
		return "unverified_owner", nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	s := newTraceDeletionStore(db, o.Prefix, "")
	agent := deletionAgent{o.Org, o.Space, owner.agent}
	gate, err := s.traceFence(ctx, tx, agent, o.Apply)
	if err != nil {
		return "", err
	}
	if gate.blocks(key.TraceID) {
		return "deletion_blocked", nil
	}
	var prior traceOwnership
	if o.Apply {
		prior, err = s.lockTrace(ctx, tx, key)
	} else {
		prior, err = s.readOwnership(ctx, tx, key, false)
	}
	if err != nil {
		return "", err
	}
	lock := ""
	if o.Apply {
		lock = " FOR UPDATE"
	}
	var marked int
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+s.table(markerDeletionTable)+" WHERE "+deletionTraceWhere+" LIMIT 1"+lock, args...).Scan(&marked)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	if err != nil {
		return "", err
	}
	if marked != 0 {
		return "deletion_blocked", nil
	}
	// Never upgrade incomplete deletion proof. A missing epoch alone does
	// not contradict consistent, current raw stamps.
	if prior.SourceID != "" && (!prior.Native || len(prior.Owners) != 1 || prior.Owners[0] != owner.agent) {
		return "unverified_owner", nil
	}
	for _, table := range []string{ledger, facts} {
		var one int
		err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+table+" WHERE "+deletionTraceWhere+" LIMIT 1"+lock, args...).Scan(&one)
		if err == nil {
			if table == ledger {
				return "existing", nil
			}
			return "orphan_facts", nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
	}

	// Bound the result before opening a streaming cursor. Even closing an
	// oversized result early can make SQL drivers drain the entire stream.
	var expected, transfer, maxResource uint64
	budgetSQL := "SELECT COUNT(*),COALESCE(SUM(n+width),0),COALESCE(MAX(n),0) FROM " +
		"(SELECT OCTET_LENGTH(resource_attributes) AS n, " +
		"OCTET_LENGTH(org_id)+OCTET_LENGTH(space_id)+OCTET_LENGTH(trace_id)+OCTET_LENGTH(span_id)+OCTET_LENGTH(user_id)+OCTET_LENGTH(agent_product)+64 AS width FROM " + raw + " WHERE " + deletionTraceWhere + " LIMIT ?) scoped"
	if err = tx.QueryRowContext(ctx, budgetSQL, append(args, w1TraceSpanLimit+1)...).Scan(&expected, &transfer, &maxResource); err != nil {
		return "", err
	}
	if expected > w1TraceSpanLimit || transfer > 64<<20 || maxResource > 64<<10 {
		return "metadata_limit", nil
	}

	// Scan only bounded metadata. A giant attributes or payload value never
	// crosses the SQL connection, even for a single legacy Span.
	rows, err := tx.QueryContext(ctx, "SELECT org_id,space_id,trace_id,span_id,timestamp,user_id,agent_product,"+w1BoundedResource+","+w1StoredBytesSQL+" FROM "+raw+" WHERE "+deletionTraceWhere+" LIMIT ?", append(args, w1TraceSpanLimit+1)...)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var start, end, total uint64
	var count int
	for rows.Next() {
		var found traceSourceKey
		var id, user, product, stamp string
		var ts, size uint64
		if err = rows.Scan(&found.OrgID, &found.SpaceID, &found.TraceID, &id, &ts, &user, &product, &stamp, &size); err != nil {
			return "", err
		}
		count++
		if count > w1TraceSpanLimit {
			return "metadata_limit", nil
		}
		if found != key || (stamp != resource && !o.sameOwner(stamp, owner)) || user != owner.user || product != owner.product {
			return "unverified_owner", nil
		}
		if _, err = hex.DecodeString(id); err != nil || len(id) != 16 || id == "0000000000000000" || id != strings.ToLower(id) {
			return "invalid_id", nil
		}
		if count == 1 || ts < start {
			start = ts
		}
		end = max(end, ts)
		total += size
	}
	if err = rows.Err(); err != nil {
		return "", err
	}
	if uint64(count) != expected {
		return "changed", nil
	}
	if count == 0 {
		return "missing", nil
	}
	item.Spans, item.Bytes = count, total
	if !o.Apply {
		return "eligible", nil
	}
	res, err := tx.ExecContext(ctx, "INSERT INTO "+facts+" (org_id,space_id,trace_id,span_id,timestamp,normalized_bytes,input_sha256) SELECT org_id,space_id,trace_id,span_id,timestamp,"+w1StoredBytesSQL+",? FROM "+raw+" WHERE "+deletionTraceWhere, w1HistoricalInput, o.Org, o.Space, key.TraceID)
	if err != nil {
		return "", err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return "", err
	}
	if n != int64(count) {
		return "changed", nil
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+ledger+" (org_id,space_id,trace_id,write_revision,min_timestamp,max_timestamp,normalized_bytes,accepted_spans,rejected_spans,agent_uuid,user_id,agent_product) VALUES (?,?,?,1,?,?,?,?,0,?,?,?)", o.Org, o.Space, key.TraceID, start, end, total, count, owner.agent, owner.user, owner.product)
	if err != nil {
		return "", err
	}
	return "applied", tx.Commit()
}

func (o W1ReconcileOptions) sameOwner(raw string, expected w1Owner) bool {
	got, ok := o.owner(raw)
	return ok && got == expected
}
