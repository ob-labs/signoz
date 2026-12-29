package aivision

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"

	"github.com/SigNoz/signoz/pkg/ingest"
)

// The opt-in is deliberately local to these two endpoints. A caller that
// cannot render partial coverage must retain strict all-window semantics.
func consumePartialStatistics(q url.Values) (bool, error) {
	if !q.Has("allow_partial") {
		return false, nil
	}
	value := q.Get("allow_partial")
	q.Del("allow_partial")
	if value != "true" && value != "false" {
		return false, fmt.Errorf("allow_partial must be true or false")
	}
	return value == "true", nil
}

type statisticsCoverage struct {
	Included int64  `json:"includedTraceCount"`
	Excluded int    `json:"excludedTraceCount"`
	Reason   string `json:"reason"`
}

func (c *statisticsCoverage) apply(result map[string]any) {
	if c == nil {
		return
	}
	meta := result["meta"].(map[string]any)
	result["complete"], meta["complete"], meta["coverage"] = false, false, c
}

// Aggregate and latest operations must make the same completeness decision,
// including the raw-candidate bounds before any Agent exclusions.
func (s *oceanBaseStore) statisticsWindowSummary(ctx context.Context, tx *sql.Tx, org string, p nativeListParams, generation int64) (map[string]any, *statisticsCoverage, string, error) {
	gate, gateArgs, e := s.statisticsGateSummarySQL(org, p)
	if e != nil {
		return nil, nil, "", e
	}
	gateRows, e := scanReadModelRows(ctx, tx, gate, gateArgs...)
	if e != nil {
		return nil, nil, "", e
	}
	if len(gateRows) != 1 {
		return nil, nil, "", fmt.Errorf("incomplete statistics gate/summary")
	}
	summary := gateRows[0]
	if e = normalizeStatisticsRow(summary); e != nil {
		return nil, nil, "", e
	}
	traceCount, e := asInt64(summary["candidateTraceCount"])
	if e != nil {
		return nil, nil, "", e
	}
	spanCount, e := asInt64(summary["candidateSpanCount"])
	if e != nil {
		return nil, nil, "", e
	}
	incomplete, e := asInt64(summary["incompleteCount"])
	if e != nil {
		return nil, nil, "", e
	}
	if traceCount > traceWindowTraceLimit || spanCount > traceWindowSpanLimit {
		return nil, nil, "statistics_window_bounds", nil
	}
	if incomplete != 0 {
		if p.AgentUUID == "" || incomplete < 1 || incomplete > ownerProbeTraces {
			return nil, nil, "statistics_window_incomplete", nil
		}
		join, args, err := s.statisticsCandidateJoin(org, p)
		if err != nil {
			return nil, nil, "", err
		}
		owners, err := s.windowOwners(ctx, tx, org, p, "SELECT r.trace_id,r.span_count"+join+" WHERE t.trace_id IS NULL", args, true)
		if err != nil {
			return nil, nil, "", err
		}
		if int64(len(owners)) != incomplete {
			return nil, nil, "statistics_window_incomplete", nil
		}
		target := map[string]int{}
		for id, owner := range owners {
			if owner.agent == p.AgentUUID {
				target[id] = owner.count
			}
		}
		if len(target) > 0 {
			included, err := asInt64(summary["traceCount"])
			if err != nil {
				return nil, nil, "", err
			}
			if !p.AllowPartialStatistics || generation < 1 || included < 1 || included > traceCount-incomplete || p.AgentProduct == "" {
				return nil, nil, "statistics_window_incomplete", nil
			}
			ok, err := s.confirmLimitedTraces(ctx, tx, org, p, generation, target)
			if err != nil {
				return nil, nil, "", err
			}
			if !ok {
				return nil, nil, "statistics_window_incomplete", nil
			}
			return summary, &statisticsCoverage{Included: included, Excluded: len(target), Reason: "summary_limit"}, "", nil
		}
	}
	return summary, nil, "", nil
}

// Check the receipt and the full physical count in the same snapshot as
// the in-window owner probe. Any extra Span (outside this scope or window),
// invalid source, changed revision or ordinary dirty row vetoes partial data.
func (s *oceanBaseStore) confirmLimitedTraces(ctx context.Context, tx *sql.Tx, org string, p nativeListParams, generation int64, target map[string]int) (bool, error) {
	ready, err := ingest.TraceSummaryLimitReady(ctx, tx, s.cfg.TablePrefix)
	if err != nil || !ready {
		return false, err
	}
	query := "SELECT s.trace_id,CASE WHEN BINARY x.user_id=BINARY s.user_id AND BINARY x.agent_product=BINARY s.agent_product THEN 1 ELSE 0 END FROM " + s.readModelTable("trace_sources") + " s JOIN " + s.tracesTable() + " x ON x.org_id=s.org_id AND x.space_id=s.space_id AND x.trace_id=s.trace_id " +
		"AND BINARY x.org_id=BINARY s.org_id AND BINARY x.space_id=BINARY s.space_id AND BINARY x.trace_id=BINARY s.trace_id " +
		"WHERE s.org_id=? AND s.space_id=? AND BINARY s.org_id=BINARY ? AND BINARY s.space_id=BINARY ? AND BINARY s.agent_product=BINARY ? " +
		"AND s.min_timestamp>=? AND s.max_timestamp<? AND " + summaryLimitSQL + " AND s.trace_id IN (" + placeholders(len(target)) + ") LIMIT ?"
	args := []any{org, p.SpaceID, org, p.SpaceID, p.AgentProduct, p.From * 1000000, p.To * 1000000, generation}
	total := 0
	for id, n := range target {
		total += n
		args = append(args, id)
	}
	rows, err := tx.QueryContext(ctx, query, append(args, total+1)...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	seen := map[string]int{}
	for rows.Next() {
		var id string
		var matches int
		if err := rows.Scan(&id, &matches); err != nil {
			return false, err
		}
		seen[id]++
		if matches != 1 || seen[id] > target[id] {
			return false, nil
		}
		total--
	}
	return total == 0, rows.Err()
}

type windowOwner struct {
	agent string
	count int
}

// The repair path is bounded independently of body size. A truncated probe
// never certifies a Trace, even when a prefix has a consistent foreign owner.
const ownerProbeTraces = 64
const ownerProbeSpans = 2048

// candidates is an internal SQL relation of distinct Trace IDs and exact
// in-window span counts. Always recheck every Span in the same RR snapshot.
// Never use a stale projection as evidence for exclusion. A conflicting
// projection vetoes the optimization until the identities converge.
func (s *oceanBaseStore) foreignWindowTraces(ctx context.Context, tx *sql.Tx, org string, p nativeListParams, candidates string, args []any, withProjection bool) ([]string, error) {
	owners, err := s.windowOwners(ctx, tx, org, p, candidates, args, withProjection)
	if err != nil {
		return nil, err
	}
	var ids []string
	for id, owner := range owners {
		if owner.agent != p.AgentUUID {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func (s *oceanBaseStore) windowOwners(ctx context.Context, tx *sql.Tx, org string, p nativeListParams, candidates string, args []any, withProjection bool) (map[string]windowOwner, error) {
	if p.AgentUUID == "" {
		return nil, nil
	}
	scope, values, err := traceWindowScope(org, p, "x.")
	if err != nil {
		return nil, err
	}
	previousOwner, ownerJoin := "NULL", ""
	if withProjection {
		previousOwner = "v.agent_uuid"
		ownerJoin = ` LEFT JOIN ` + s.readModelTable("trace_projections") + ` v ON v.org_id=x.org_id AND v.space_id=x.space_id AND v.trace_id=x.trace_id
 AND BINARY v.org_id=BINARY x.org_id AND BINARY v.space_id=BINARY x.space_id AND BINARY v.trace_id=BINARY x.trace_id
`
	}
	// A business Space may span multiple physical users. Bind optional
	// resource stamps to each row, even without a per-user predicate.
	if p.User == "" {
		previousOwner += ",x.user_id"
	}
	query := `SELECT i.trace_id,i.span_count,x.span_id,x.start_time_unix_nano,
 CASE WHEN OCTET_LENGTH(x.resource_attributes)<=8192 THEN x.resource_attributes ELSE '' END,` + previousOwner + `
 FROM (` + candidates + `) i JOIN ` + s.tracesTable() + ` x ON x.trace_id=i.trace_id AND BINARY x.trace_id=BINARY i.trace_id
` + ownerJoin + ` WHERE ` + scope + " LIMIT ?"
	rows, err := tx.QueryContext(ctx, query, append(append(args, values...), ownerProbeSpans+1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type proof struct {
		count   int
		agent   string
		invalid bool
		seen    map[string]bool
	}
	proofs := map[string]*proof{}
	n := 0
	for rows.Next() {
		n++
		if n > ownerProbeSpans {
			return nil, nil
		}
		var id, span, resource string
		var previous sql.NullString
		var count int
		var start uint64
		user := p.User
		dest := []any{&id, &count, &span, &start, &resource, &previous}
		if p.User == "" {
			dest = append(dest, &user)
		}
		if err = rows.Scan(dest...); err != nil {
			return nil, err
		}
		t := proofs[id]
		if t == nil {
			if len(proofs) >= ownerProbeTraces {
				return nil, nil
			}
			t = &proof{count: count, seen: map[string]bool{}}
			proofs[id] = t
		}
		if t.invalid {
			continue
		}
		agent, ok := ingest.FlatResourceAgent(resource, org, p.SpaceID, user, p.AgentProduct)
		if !ok || user == "" || id == "" || span == "" || t.seen[span] || count != t.count ||
			start < uint64(p.From*1000000) || start >= uint64(p.To*1000000) ||
			(previous.Valid && previous.String != agent) || (t.agent != "" && t.agent != agent) {
			t.invalid = true
			continue
		}
		t.agent = agent
		t.seen[span] = true
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	owners := map[string]windowOwner{}
	for id, t := range proofs {
		if !t.invalid && t.count > 0 && len(t.seen) == t.count {
			owners[id] = windowOwner{agent: t.agent, count: t.count}
		}
	}
	return owners, nil
}

// scopedSummaryHints only affects the notices of a scoped metadata list.
// Count the full trace (even outside the current window), then require the
// scoped probe to account for every one of those spans. The query must still
// exclude all stale IDs, even when no pending indicator is needed.
func (s *oceanBaseStore) scopedSummaryHints(ctx context.Context, tx *sql.Tx, org string, p nativeListParams, gaps summaryGaps) (summaryGaps, error) {
	ids := gaps.ids
	if len(ids) == 0 || len(ids) > ownerProbeTraces || p.AgentUUID == "" {
		return gaps, nil
	}
	candidates := "SELECT trace_id,COUNT(*) AS span_count FROM " + s.tracesTable() +
		" WHERE org_id=? AND space_id=? AND BINARY org_id=BINARY ? AND BINARY space_id=BINARY ? AND trace_id IN (" + placeholders(len(ids)) + ") GROUP BY BINARY trace_id,trace_id"
	args := []any{org, p.SpaceID, org, p.SpaceID}
	missing := make(map[string]bool, len(ids))
	for _, id := range ids {
		args = append(args, id)
		missing[id] = true
	}
	foreign, err := s.foreignWindowTraces(ctx, tx, org, p, candidates, args, true)
	if err != nil {
		return gaps, err
	}
	for _, id := range foreign {
		delete(missing, id)
	}
	gaps.pending, gaps.limited = false, false
	for id := range missing {
		if gaps.limitedIDs[id] {
			gaps.limited = true
		} else {
			gaps.pending = true
		}
	}
	return gaps, nil
}
