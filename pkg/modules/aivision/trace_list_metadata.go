package aivision

import (
	"context"
	"database/sql"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/ingest"
)

// The fallback must use the same frozen window as the prepared query. Reject
// missing or duplicate bounds instead of silently using the default window.
func (h *handler) traceListMetadata(ctx context.Context, org string, r *http.Request) (any, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q) != 4 {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid list metadata parameters")
	}
	for _, key := range []string{"space_id", "trace_id", "from", "to"} {
		if len(q[key]) != 1 || strings.TrimSpace(q.Get(key)) == "" {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid list metadata parameter: %s", key)
		}
	}
	space, trace := q.Get("space_id"), q.Get("trace_id")
	if len(space) > 255 || !readModelTraceID.MatchString(trace) {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid list metadata scope")
	}
	from, fromErr := strconv.ParseInt(q.Get("from"), 10, 64)
	to, toErr := strconv.ParseInt(q.Get("to"), 10, 64)
	if fromErr != nil || toErr != nil || to > math.MaxInt64/1000000 {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid list metadata time bounds")
	}
	if err := validateRange(from, to, min(h.cfg.MaxQueryRange, 31*24*time.Hour)); err != nil {
		return nil, err
	}
	return h.backend.readTraceListMetadata(ctx, org, space, trace, from, to)
}

// Aggregate only fixed columns and two resource identities. In particular,
// do not load IO or build a serialized Span even for a single oversized row.
// The source revision, authorization proof and display fields must all refer
// to the same snapshot. Publication rechecks the revision and generation.
func (s *oceanBaseStore) readTraceListMetadata(ctx context.Context, org, space, trace string, from, to int64) (any, error) {
	tx, err := s.beginReadModel(ctx, true)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	enabled, generation, err := ingest.ReadProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if !enabled || generation < 1 {
		return readModelUnsupported("projection_maintenance_unavailable"), nil
	}

	const scope = "org_id=? AND BINARY org_id=BINARY ? AND space_id=? AND BINARY space_id=BINARY ? AND trace_id=? AND BINARY trace_id=BINARY ?"
	args := []any{org, org, space, space, trace, trace}
	var revision int64
	var user, product string
	var valid bool
	err = tx.QueryRowContext(ctx, "SELECT source_revision,user_id,agent_product,scope_valid FROM "+s.readModelTable("trace_sources")+" WHERE "+scope, args...).Scan(&revision, &user, &product, &valid)
	if err == sql.ErrNoRows {
		return readModelUnsupported("source_not_enrolled"), nil
	}
	if err != nil {
		return nil, err
	}
	if !valid || revision < 1 || user == "" || product == "" {
		return readModelUnsupported("source_scope_unprojectable"), nil
	}

	ready, err := ingest.TracePageDimensionsReady(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	spaceKey, agentKey := pageJSONKey("resource_attributes", "aivision.space.id"), pageJSONKey("resource_attributes", "aivision.agent.id")
	if ready {
		spaceKey = pageJSONKey(ingest.TracePageDimensionsColumn, "space")
		agentKey = pageJSONKey(ingest.TracePageDimensionsColumn, "agent")
	}
	// Check the physical owner and resource Space across the entire Trace.
	// Agent identity and display data apply only to selected Spans. Count the
	// non-null identities before comparing binary extrema so a missing Agent
	// cannot turn a mixed or unscoped source into a known foreign Trace.
	query := `SELECT COUNT(*),
        COUNT(CASE WHEN BINARY user_id=BINARY ? AND BINARY agent_product=BINARY ?
                AND JSON_TYPE(resource_space)='STRING' AND BINARY JSON_UNQUOTE(resource_space)=BINARY ? THEN 1 END),
        COUNT(CASE WHEN in_window THEN 1 END),
        COUNT(agent), MIN(BINARY agent), MAX(BINARY agent),
        COALESCE(MIN(CASE WHEN in_window THEN start_time_unix_nano END),0),
        COALESCE(MAX(CASE WHEN in_window THEN end_time_unix_nano END),0),
        COUNT(CASE WHEN in_window AND is_root THEN 1 END),
        MAX(CASE WHEN in_window AND is_root AND OCTET_LENGTH(span_name)<=512 THEN span_name END),
        MAX(CASE WHEN in_window AND is_root THEN status_code END)
        FROM (SELECT spans.*,CASE WHEN in_window AND JSON_TYPE(resource_agent)='STRING'
                    AND OCTET_LENGTH(JSON_UNQUOTE(resource_agent)) BETWEEN 1 AND 255
                    THEN JSON_UNQUOTE(resource_agent) END AS agent
            FROM (SELECT user_id,agent_product,span_name,status_code,start_time_unix_nano,end_time_unix_nano,
                      OCTET_LENGTH(parent_span_id)=0 AS is_root,
                      start_time_unix_nano>=? AND start_time_unix_nano<? AS in_window,
                      ` + spaceKey + ` AS resource_space,` + agentKey + ` AS resource_agent
                FROM ` + s.tracesTable() + ` WHERE ` + scope + `) spans) scoped`
	var total, verified, count, agents, roots int64
	var start, end uint64
	var first, last, name sql.NullString
	var status sql.NullInt64
	params := append([]any{user, product, space, from * 1000000, to * 1000000}, args...)
	err = tx.QueryRowContext(ctx, query, params...).Scan(&total, &verified, &count, &agents, &first, &last, &start, &end, &roots, &name, &status)
	if err != nil {
		return nil, err
	}
	if total == 0 || total != verified || count != agents || count > 0 && (strings.TrimSpace(first.String) == "" || first.String != last.String) {
		return readModelUnsupported("source_scope_unprojectable"), nil
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	result := map[string]any{
		"supported": true, "contract": "native-trace-list-metadata-v1", "space_id": space, "trace_id": trace,
		"source_revision": revision, "maintenance_generation": generation, "source_user_id": user,
		"source_agent_product": product, "scope_valid": true, "from": from, "to": to, "span_count": count,
	}
	if count > 0 {
		result["agent_uuid"] = first.String
		result["start_time_unix_nano"] = strconv.FormatUint(start, 10)
		result["end_time_unix_nano"] = strconv.FormatUint(end, 10)
		if roots == 1 {
			if name.Valid {
				result["name"] = name.String
			}
			if status.Valid && status.Int64 >= 0 && status.Int64 <= 2 {
				result["status_code"] = status.Int64
			}
		}
	}
	return result, nil
}
