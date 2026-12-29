package aivision

import (
	"context"
	"fmt"
)

// The scope and the size decision share one physical row and one statement
// snapshot. Only a direct hit may transfer TEXT or LONGTEXT. Keep the raw
// column types of timestamps, identifiers and the physical row revision.
const guardedSpanProjection = `trace_id,span_id,parent_span_id,name,kind,
 CASE WHEN body_route='direct' THEN %s END AS status_code,
	CASE WHEN body_route='direct' THEN status_message END AS status_message,
	start_time_unix_nano,end_time_unix_nano,duration_nano,service_name,
	scope_name,scope_version,user_id,space_id,agent_product,session_id,
	CASE WHEN body_route='direct' THEN resource_attributes END AS resource_attributes,
	CASE WHEN body_route='direct' THEN attributes END AS attributes,
	CASE WHEN body_route='direct' THEN events END AS events,
	CASE WHEN body_route='direct' THEN links END AS links,
	CASE WHEN body_route='direct' THEN payload END AS payload,
	source_row_revision,body_route`

func (s *oceanBaseStore) guardedSpan(ctx context.Context, org, agent string, p nativeListParams, where string, args []any, lease *bodyLease) ([]map[string]any, error) {
	// Only resolve Pilot evidence after the size decision. A large row
	// repeats the proof in the snapshot used to fetch its body.
	projection := fmt.Sprintf(guardedSpanProjection, s.pilotStatusSQL("scoped_span"))
	query := "SELECT " + projection + " FROM (SELECT org_id," + nativeSpanProjection + ", " + nativeSpanRevision +
		", CASE WHEN OCTET_LENGTH(attributes)>? OR OCTET_LENGTH(payload)>? OR " + nativeSpanSourceBytesSQL() +
		">? THEN 'reject' WHEN OCTET_LENGTH(attributes)<? AND OCTET_LENGTH(payload)<? THEN 'direct' ELSE 'large' END AS body_route FROM " +
		s.tracesTable() + " AS trace_span WHERE " + where + ") scoped_span LIMIT 1"
	bindings := []any{bodyTrialFieldLimit, bodyTrialFieldLimit, traceSpanSourceByteLimit, bodyTrialThreshold, bodyTrialThreshold}
	rows, err := s.queryRows(ctx, query, append(bindings, args...)...)
	if err != nil || len(rows) == 0 {
		return rows, err
	}
	switch rows[0]["body_route"] {
	case "reject":
		return nil, errSpanBodyLimit
	case "direct":
		delete(rows[0], "body_route")
		lease.path = "direct"
		return rows, nil
	case "large":
		// The first snapshot is no longer authoritative. Check every
		// predicate and size again before any block or fallback read.
		return s.readScopedSpan(ctx, org, agent, p, where, args, lease)
	default:
		return nil, fmt.Errorf("unexpected Span body route")
	}
}
