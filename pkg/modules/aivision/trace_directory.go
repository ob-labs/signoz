package aivision

import (
	"context"
	"database/sql"
	"strconv"
)

// Directory entries prove identity, not the contents of a Trace. They cannot
// participate in searches, facets, strict lists or other sort orders.
func (p nativeListParams) directoryAllowed() bool {
	_, filtered := readModelWindowParams(p)
	return p.AllowDirectoryRows && p.AllowPartialSummaries && p.MetadataOnly && !p.AllowPartialContent &&
		!filtered && p.AgentUUID != "" && p.AgentProduct != "" &&
		(p.SearchType == "" || p.SearchType == "traceId") &&
		(p.OrderBy == "" || p.OrderBy == "start_time_unix_nano.desc" || p.OrderBy == "start_time_unix_nano.asc")
}

func (r traceListPrepareRequest) directoryParams(page, limit int) (nativeListParams, bool) {
	p := nativeListParams{SpaceID: r.SpaceID, AgentUUID: r.AgentUUID, AgentProduct: r.AgentProduct, User: r.User,
		From: r.From, To: r.To, Page: page, Limit: limit, MetadataOnly: true,
		AllowDirectoryRows: r.AllowDirectoryRows, AllowPartialSummaries: r.QuerySpec["allow_partial_summaries"] == true}
	if !p.AllowDirectoryRows || r.TargetWindow {
		return p, false
	}
	// Only the normalized, unfiltered worker spec is eligible. Future
	// predicates fail closed even when a caller sets the opt-in flag.
	for name, value := range r.QuerySpec {
		switch name {
		case "fields", "allow_partial_summaries":
		case "filters":
			if filters, ok := value.([]any); !ok || len(filters) != 0 {
				return p, false
			}
		case "orderBy", "searchType":
			text, ok := value.(string)
			if !ok {
				return p, false
			}
			if name == "orderBy" {
				p.OrderBy = text
			} else {
				p.SearchType = text
			}
		default:
			return p, false
		}
	}
	return p, p.directoryAllowed()
}

type directoryKey struct {
	id    string
	start int64
}

type directoryEntry struct {
	directoryKey
	revision, spans, bytes int64
}

// limit and offset select only the remaining normal summaries. slots holds
// the positions of proven directory entries in the final mixed page.
type directoryPage struct {
	total, limit, offset int
	slots                map[int]map[string]any
}

func (d directoryPage) merge(rows []map[string]any) []map[string]any {
	if len(d.slots) == 0 {
		return rows
	}
	out := make([]map[string]any, len(rows)+len(d.slots))
	next := 0
	for i := range out {
		if entry := d.slots[i]; entry != nil {
			out[i] = entry
		} else {
			out[i] = rows[next]
			next++
		}
	}
	return out
}

func (s *oceanBaseStore) traceDirectoryPage(ctx context.Context, tx *sql.Tx, org string, p nativeListParams, generation int64, manifest, keys string, keyArgs []any) (directoryPage, error) {
	page := directoryPage{limit: p.Limit, offset: (p.Page - 1) * p.Limit}
	// W1 storage is optional. A deployment without its ownership ledger
	// keeps the same partial page, without probing raw spans.
	var columns int
	err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? "+
		"AND COLUMN_NAME IN ('org_id','space_id','trace_id','write_revision','agent_uuid','agent_product','user_id','min_timestamp','max_timestamp','normalized_bytes','accepted_spans')",
		s.cfg.TablePrefix+"_trace_ingest_w1").Scan(&columns)
	if err != nil || columns != 11 {
		return page, err
	}

	// W1 write_revision is independent of source_revision (a rebuild may
	// advance only the latter). Require source and ledger scope and bounds
	// to agree, and take the revision from the same frozen source as the list.
	query := "SELECT s.trace_id,s.min_timestamp,s.source_revision,w.accepted_spans,w.normalized_bytes FROM " +
		s.readModelTable("trace_sources") + " s JOIN " + s.readModelTable("trace_ingest_w1") + " w " +
		"ON w.org_id=s.org_id AND w.space_id=s.space_id AND w.trace_id=s.trace_id"
	if manifest != "" {
		query += " JOIN " + s.readModelTable("trace_list_rows") + " r ON r.org_id=s.org_id AND r.space_id=s.space_id AND r.trace_id=s.trace_id AND r.source_revision=s.source_revision"
	}
	query += " WHERE s.org_id=? AND s.space_id=? AND BINARY s.org_id=BINARY ? AND BINARY s.space_id=BINARY ?" +
		" AND BINARY w.org_id=BINARY s.org_id AND BINARY w.space_id=BINARY s.space_id AND BINARY w.trace_id=BINARY s.trace_id" +
		" AND s.scope_valid=TRUE AND s.source_revision>0 AND BINARY w.agent_uuid=BINARY ? AND BINARY w.agent_product=BINARY ?" +
		" AND BINARY w.user_id=BINARY s.user_id AND BINARY w.agent_product=BINARY s.agent_product" +
		" AND w.min_timestamp=s.min_timestamp AND w.max_timestamp=s.max_timestamp AND s.min_timestamp>=? AND s.max_timestamp<? AND s.max_timestamp>=s.min_timestamp" +
		" AND w.write_revision>0 AND w.accepted_spans BETWEEN 1 AND 9007199254740991 AND w.normalized_bytes BETWEEN 1 AND 9007199254740991"
	args := []any{org, p.SpaceID, org, p.SpaceID, p.AgentUUID, p.AgentProduct, p.From * 1000000, p.To * 1000000}
	if p.User != "" {
		query += " AND BINARY s.user_id=BINARY ?"
		args = append(args, p.User)
	}
	if manifest != "" {
		query += " AND r.query_id=? AND r.prepared=TRUE AND r.eligible=FALSE AND r.matches_query=FALSE AND JSON_UNQUOTE(JSON_EXTRACT(r.row_json,'$._summaryUnavailable'))='true'"
		args = append(args, manifest)
	} else {
		// The ready-list exclusion set also contains pending refreshes.
		// Only a current, generation-bound refusal proves a capacity gap.
		query += " AND s.dirty=TRUE AND " + matchingSummaryLimitSQL + " AND s.trace_id IN (" + placeholders(len(p.unavailableSummaries)) + ")"
		args = append(args, generation)
		for _, id := range p.unavailableSummaries {
			args = append(args, id)
		}
	}
	asc := p.OrderBy == "start_time_unix_nano.asc"
	if asc {
		query += " ORDER BY s.min_timestamp ASC,s.trace_id ASC"
	} else {
		query += " ORDER BY s.min_timestamp DESC,s.trace_id DESC"
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	// At most the bounded exclusion set or the prepared manifest. Retain
	// only directory keys that could appear before the end of this page.
	var entries []directoryEntry
	for rows.Next() {
		var entry directoryEntry
		if err = rows.Scan(&entry.id, &entry.start, &entry.revision, &entry.spans, &entry.bytes); err != nil {
			return page, err
		}
		if readModelTraceID.MatchString(entry.id) {
			if page.total < page.offset+p.Limit {
				entries = append(entries, entry)
			}
			page.total++
		}
	}
	if err = rows.Err(); err != nil || page.total == 0 {
		return page, err
	}

	// D directory entries can shift a page by at most D ordinary rows.
	// Skip the guaranteed prefix before fetching narrow keys. Read canonical
	// summaries (including byte preflight) only for the final healthy slice.
	skip := min(page.offset, page.total)
	page.offset -= skip
	values := append(append([]any{}, keyArgs...), skip+p.Limit, page.offset)
	normal, err := tx.QueryContext(ctx, keys+" LIMIT ? OFFSET ?", values...)
	if err != nil {
		return page, err
	}
	defer normal.Close()
	var healthy []directoryKey
	for normal.Next() {
		var k directoryKey
		if err := normal.Scan(&k.id, &k.start); err != nil {
			return page, err
		}
		healthy = append(healthy, k)
	}
	if err := normal.Err(); err != nil {
		return page, err
	}
	page.place(p, entries, healthy, skip, asc)
	return page, nil
}

func (d *directoryPage) place(p nativeListParams, entries []directoryEntry, healthy []directoryKey, skip int, asc bool) {
	d.slots = make(map[int]map[string]any)
	d.limit = 0
	for pos := -skip; pos < p.Limit && len(entries)+len(healthy) > 0; pos++ {
		first := len(entries) > 0
		if first && len(healthy) > 0 {
			a, b := entries[0], healthy[0]
			first = (a.start < b.start || a.start == b.start && a.id < b.id) == asc
		}
		if !first {
			healthy = healthy[1:]
			if pos < 0 {
				d.offset++
			} else {
				d.limit++
			}
			continue
		}
		e := entries[0]
		entries = entries[1:]
		if pos >= 0 {
			d.slots[pos] = map[string]any{
				"trace_id": e.id, "start_time_unix_nano": strconv.FormatInt(e.start, 10),
				"sourceRevision": e.revision, "span_count": e.spans, "normalizedBytes": e.bytes,
				"summaryState": "directory_only", "resource.attributes.aivision.agent.id": p.AgentUUID,
				"resource.attributes.aivision.space.id": p.SpaceID,
			}
		}
	}
}
