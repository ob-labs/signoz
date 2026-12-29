package aivision

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/ingest"
)

func pilotLogSQL() string {
	return `NULLIF(` + logTextAttributeSQL("pilot.event.name") + `, '') IS NOT NULL`
}

func pilotExecutedToolSQL(condition string) string {
	return `((` + condition + `) AND COALESCE(` + logTextAttributeSQL("pilot.tool.outcome") + `, '') NOT IN ('cancelled', 'blocked'))`
}

func (store *oceanBaseStore) pilotStatusProjection(source string) string {
	return strings.Replace(nativeSpanProjection, "status_code,", store.pilotStatusSQL(source)+" AS status_code,", 1)
}

func (store *oceanBaseStore) pilotStatusSQL(source string) string {
	text := func(table, field, key string) string {
		return `NULLIF(JSON_UNQUOTE(JSON_EXTRACT(` + table + `.` + field + `, '$."` + key + `"')), '')`
	}
	attrs := func(key string) string { return text(source, "attributes", key) }
	log := func(key string) string { return text("evidence", ingest.LogQueryAttributesColumn, key) }
	return `CASE WHEN ` + source + `.status_code = 0 AND ` +
		text(source, "resource_attributes", "service.namespace") + ` = 'loongsuite-pilot' AND ` +
		source + `.session_id <> '' AND ` + source + `.span_id <> '' AND ` + source + `.trace_id <> '' AND ` +
		attrs("gen_ai.tool.call.id") + ` IS NOT NULL THEN COALESCE((
		SELECT CASE WHEN COUNT(*) = 1 THEN MAX(CASE ` + log("pilot.tool.outcome") + `
			WHEN 'ok' THEN 1
			WHEN 'error' THEN 2
			WHEN 'cancelled' THEN 2
			WHEN 'blocked' THEN 2
		END) END
		FROM ` + store.logsTable() + ` AS evidence WHERE evidence.org_id = ` + source + `.org_id
		AND evidence.trace_id = ` + source + `.trace_id AND evidence.span_id = ` + source + `.span_id
		AND evidence.space_id = ` + source + `.space_id AND evidence.user_id = ` + source + `.user_id
		AND evidence.agent_product = ` + source + `.agent_product AND evidence.session_id = ` + source + `.session_id
		AND ` + text("evidence", "resource_attributes", "aivision.agent.id") + ` = ` + text(source, "resource_attributes", "aivision.agent.id") + `
		AND ` + text("evidence", "resource_attributes", "gen_ai.agent.id") + ` = ` + attrs("gen_ai.agent.id") + `
		AND ` + log("pilot.event.name") + ` IN ('tool.result','gen_ai.tool.result')
		AND ` + log("gen_ai.turn.id") + ` = ` + attrs("gen_ai.turn.id") + `
		AND ` + log("gen_ai.tool.call.id") + ` = ` + attrs("gen_ai.tool.call.id") + `
		AND ` + log("tool_name") + ` = ` + attrs("gen_ai.tool.name") + `
	), 0) ELSE ` + source + `.status_code END`
}

func pilotToolConditionSQL(eventName, legacy string) string {
	return pilotExecutedToolSQL(`(` + pilotLogSQL() + ` AND ` + eventName +
		` = 'tool_result') OR (NOT (` + pilotLogSQL() + `) AND (` + legacy + `))`)
}

func eventStreamPage(params map[string]any, event string, args []any, limit int) (string, []any, error) {
	tail := ""
	values := cloneDashboardArgs(args)
	if name, ok := params["event"].(string); ok && name != "" {
		if len(name) > 512 {
			return "", nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid event filter")
		}
		tail = ` AND ` + event + ` = ?`
		values = append(values, name)
	}
	tail += ` ORDER BY timestamp DESC, log_id DESC LIMIT ?`
	values = append(values, limit)
	if raw, ok := params["offset"]; ok {
		offset, err := asInt64(raw)
		if err != nil || offset < 0 || offset > 10000000 {
			return "", nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid event offset")
		}
		tail += ` OFFSET ?`
		values = append(values, offset)
	}
	return tail, values, nil
}

func pilotDashboardCoverageSQL() string {
	return `COUNT(*) AS dashboard_log_count, COUNT(CASE WHEN ` + pilotLogSQL() + ` THEN 1 END) AS pilot_log_count`
}

func pilotAverageDurationSQL(duration string) string {
	return `CASE WHEN COUNT(CASE WHEN ` + pilotLogSQL() + ` THEN 1 END) > 0 THEN AVG(` +
		duration + `) ELSE COALESCE(AVG(` + duration + `), 0) END`
}

const (
	pilotRequestEvents  = `('llm.request', 'gen_ai.model.request')`
	pilotResponseEvents = `('llm.response', 'gen_ai.model.response')`
)

func pilotAttributeSQL(alias, key string) string {
	return `NULLIF(JSON_UNQUOTE(JSON_EXTRACT(` + alias + `.` + ingest.LogQueryAttributesColumn + `, '$."` + key + `"')), '')`
}

func pilotInstanceAttributeSQL(alias string) string {
	const key = "gen_ai.agent.id"
	return `COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(` + alias + `.resource_attributes, '$."` + key + `"')), ''), ` + pilotAttributeSQL(alias, key) + `)`
}

func pilotIdentityMatchSQL(left, right string) string {
	leftAttr := func(key string) string { return pilotAttributeSQL(left, key) }
	rightAttr := func(key string) string { return pilotAttributeSQL(right, key) }
	identity := `(` + leftAttr("gen_ai.request.id") + ` = ` + rightAttr("gen_ai.request.id") + ` OR (
		(` + leftAttr("gen_ai.request.id") + ` IS NULL OR ` + rightAttr("gen_ai.request.id") + ` IS NULL) AND
		(` + leftAttr("gen_ai.step.id") + ` = ` + rightAttr("gen_ai.step.id") + ` OR (
			(` + leftAttr("gen_ai.step.id") + ` IS NULL OR ` + rightAttr("gen_ai.step.id") + ` IS NULL) AND
			` + leftAttr("opencode.message.id") + ` = ` + rightAttr("opencode.message.id") + `
		))
	))`
	sameKnown := func(leftValue, rightValue string) string {
		return `(` + leftValue + ` IS NULL OR ` + rightValue + ` IS NULL OR ` + leftValue + ` = ` + rightValue + `)`
	}
	return strings.Join([]string{
		left + `.org_id = ` + right + `.org_id`,
		left + `.space_id = ` + right + `.space_id`,
		left + `.trace_id = ` + right + `.trace_id`,
		left + `.user_id = ` + right + `.user_id`,
		left + `.agent_product = ` + right + `.agent_product`,
		left + `.session_id = ` + right + `.session_id`,
		`JSON_EXTRACT(` + left + `.resource_attributes, '$."aivision.agent.id"') <=> JSON_EXTRACT(` + right + `.resource_attributes, '$."aivision.agent.id"')`,
		sameKnown(pilotInstanceAttributeSQL(left), pilotInstanceAttributeSQL(right)),
		sameKnown(leftAttr("gen_ai.turn.id"), rightAttr("gen_ai.turn.id")),
		identity,
	}, `
        AND `)
}

func pilotPairMatchSQL(table string) string {
	return pilotIdentityMatchSQL("pilot_pair", table)
}

func pilotCompanionUniqueSQL(table string) string {
	source := pilotAttributeSQL("pilot_pair", "pilot.event.name")
	peer := pilotAttributeSQL("pilot_peer", "pilot.event.name")
	return `(pilot_pair.log_id = ` + table + `.log_id OR NOT EXISTS (
		SELECT 1 FROM ` + table + ` AS pilot_peer
		WHERE pilot_peer.log_id <> ` + table + `.log_id
		AND ((` + source + ` IN ` + pilotRequestEvents + ` AND ` + peer + ` IN ` + pilotResponseEvents + `)
			OR (` + source + ` IN ` + pilotResponseEvents + ` AND ` + peer + ` IN ` + pilotRequestEvents + `))
		AND ` + pilotIdentityMatchSQL("pilot_pair", "pilot_peer") + `
	))`
}

func pilotCompanionSQL(table, additionalWhere string, value func(source, start, end string) string) string {
	source := pilotAttributeSQL("pilot_pair", "pilot.event.name")
	start := `MAX(CASE WHEN ` + source + ` IN ` + pilotRequestEvents + ` THEN pilot_pair.timestamp END)`
	end := `MAX(CASE WHEN ` + source + ` IN ` + pilotResponseEvents + ` THEN pilot_pair.timestamp END)`
	where := pilotPairMatchSQL(table)
	if additionalWhere != "" {
		where = additionalWhere + `
        AND ` + where
	}
	where += `
        AND ` + pilotCompanionUniqueSQL(table)
	return `(SELECT CASE WHEN COUNT(CASE WHEN ` + source + ` IN ` + pilotRequestEvents + ` THEN 1 END) = 1
		AND COUNT(CASE WHEN ` + source + ` IN ` + pilotResponseEvents + ` THEN 1 END) = 1
		AND ` + end + ` > ` + start + ` THEN ` + value(source, start, end) + ` END
		FROM ` + table + ` AS pilot_pair
		WHERE ` + where + `)`
}

// Only the counted model row receives the measurement, even when the two
// source events arrived in different uploads. The trace index bounds the
// lookup; never pair records across subject, project scope, or session.
func pilotModelDurationSQL(table, countedEvents, measured, legacy string) string {
	elapsed := pilotCompanionSQL(table,
		pilotAttributeSQL(table, "duration_ms")+` IS NULL`,
		func(_, start, end string) string { return `(` + end + ` - ` + start + `) / 1000000.0` })
	return `(CASE WHEN ` + pilotLogSQL() + ` THEN COALESCE(` + measured + `,
		CASE WHEN ` + pilotAttributeSQL(table, "pilot.event.name") + ` IN ` + countedEvents + `
			AND ` + table + `.trace_id <> '' AND ` + table + `.session_id <> '' THEN ` + elapsed + ` END)
		ELSE ` + legacy + ` END)`
}

func pilotRequestStatusSQL(table string) string {
	status := pilotAttributeSQL(table, "http.response.status_code")
	fallback := pilotCompanionSQL(table, "", func(source, _, _ string) string {
		return `MAX(CASE WHEN ` + source + ` IN ` + pilotResponseEvents + ` THEN ` +
			pilotAttributeSQL("pilot_pair", "http.response.status_code") + ` END)`
	})
	return `(CASE WHEN ` + pilotAttributeSQL(table, "pilot.event.name") + ` IN ` + pilotRequestEvents + `
		AND ` + table + `.trace_id <> '' AND ` + table + `.session_id <> ''
		THEN COALESCE(` + status + `, ` + fallback + `)
		ELSE ` + status + ` END)`
}

func (store *oceanBaseStore) applyPilotActiveTime(ctx context.Context, org string, request dashboardRequest, rows []map[string]any) error {
	if len(rows) != 1 || rows[0]["pilot_log_count"] == nil {
		return nil
	}
	row := rows[0]
	pilotCount, err := asInt64(row["pilot_log_count"])
	if err != nil {
		return err
	}
	logCount, err := asInt64(row["dashboard_log_count"])
	delete(row, "pilot_log_count")
	delete(row, "dashboard_log_count")
	if err != nil || pilotCount == 0 {
		return err
	}
	// Native duration sums are not comparable to elapsed Pilot turns.
	row["active_time_ms"] = nil

	// Scan only the scoped boundary records, with a fixed lookaround for turns
	// that straddle the requested window. Retain a hard cap on returned records.
	scan := request
	const lookaround = int64(24 * time.Hour / time.Millisecond)
	scan.From = max(0, request.From-lookaround)
	scan.To = min(request.To+lookaround, time.Now().UnixMilli()+1)
	if scan.From >= scan.To {
		return nil
	}
	where, args, err := dashboardWhere(org, scan)
	if err != nil {
		return err
	}
	limit := min(store.cfg.MaxLimit, 10001)
	if limit < 2 {
		return nil
	}
	// Boundary rows are matched on the compact stored attributes column so a
	// wide time window never parses the raw event payload.
	query := `SELECT user_id, session_id, timestamp AS event_ns, ` + ingest.LogQueryAttributesColumn + ` AS attributes
FROM ` + store.logsTable() + ` WHERE ` + where + ` AND ` + pilotLogSQL() +
		` AND (` + ingest.LogQueryAttributesColumn + ` LIKE '%gen_ai.turn.start%' OR ` + ingest.LogQueryAttributesColumn + ` LIKE '%gen_ai.turn.end%') LIMIT ?`
	candidates, err := store.queryRows(ctx, query, append(args, limit)...)
	if err != nil {
		return err
	}
	if len(candidates) < limit {
		boundaries := pilotBoundaryRows(candidates)
		value, partial := pilotActiveMilliseconds(boundaries, request.From*int64(time.Millisecond), request.To*int64(time.Millisecond))
		row["active_time_ms"] = value
		if value != nil && (partial || pilotCount != logCount) {
			row["pilot_activity_partial"] = true
		}
	}
	return nil
}

func pilotBoundaryRows(rows []map[string]any) []map[string]any {
	boundaries := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		attrs, ok := row["attributes"].(map[string]any)
		if !ok {
			continue
		}
		attribute := func(key string) string { return pilotAttributeText(attrs[key]) }
		begin, finish := attribute("gen_ai.turn.start"), attribute("gen_ai.turn.end")
		if begin != "true" && finish != "true" {
			continue
		}
		lifecycle := int64(0)
		switch pilotAttributeText(attrs["pilot.event.name"]) {
		case "other", "agent.input":
			lifecycle = 1
		}
		boundaries = append(boundaries, map[string]any{
			"user_id": row["user_id"], "session_id": row["session_id"],
			"turn_id": attribute("gen_ai.turn.id"), "event_ns": row["event_ns"],
			"turn_start": begin, "turn_end": finish, "lifecycle": lifecycle,
		})
	}
	return boundaries
}

func pilotAttributeText(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return typed
	case bool:
		if typed {
			return "true"
		}
		return "false"
	case json.Number:
		return typed.String()
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	default:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return ""
		}
		return string(encoded)
	}
}

func pilotActiveMilliseconds(rows []map[string]any, from, to int64) (any, bool) {
	type extent struct{ start, end int64 }
	type turnKey struct{ user, session, turn string }
	type boundary struct {
		at        int64
		latest    int64
		lifecycle bool
	}
	addBoundary := func(previous boundary, at int64, lifecycle bool) boundary {
		if previous.at == 0 || (lifecycle && !previous.lifecycle) {
			return boundary{at: at, latest: at, lifecycle: lifecycle}
		}
		if lifecycle == previous.lifecycle {
			previous.at = min(previous.at, at)
			previous.latest = max(previous.latest, at)
		}
		return previous
	}
	type turnBoundaries struct{ start, end boundary }
	turns := map[turnKey]turnBoundaries{}
	partial := false
	for _, row := range rows {
		ts, err := asInt64(row["event_ns"])
		session, _ := row["session_id"].(string)
		turn, _ := row["turn_id"].(string)
		if err != nil || ts <= 0 || strings.TrimSpace(session) == "" || strings.TrimSpace(turn) == "" {
			partial = true
			continue
		}
		key := turnKey{fmt.Sprint(row["user_id"]), session, turn}
		bounds := turns[key]
		isLifecycle, _ := asInt64(row["lifecycle"])
		if fmt.Sprint(row["turn_start"]) == "true" {
			bounds.start = addBoundary(bounds.start, ts, isLifecycle == 1)
		}
		if fmt.Sprint(row["turn_end"]) == "true" {
			bounds.end = addBoundary(bounds.end, ts, isLifecycle == 1)
		}
		turns[key] = bounds
	}

	var intervals []extent
	for _, bounds := range turns {
		start, end := bounds.start.at, bounds.end.at
		if start >= to || (end > 0 && bounds.end.latest <= from) {
			continue
		}
		observedInWindow := (start < to && bounds.start.latest >= from) || (end < to && bounds.end.latest >= from)
		if start != bounds.start.latest || end != bounds.end.latest || start == 0 || end <= start {
			if !observedInWindow {
				continue
			}
			partial = true
			continue
		}
		intervals = append(intervals, extent{max(from, start), min(to, end)})
	}
	if len(intervals) == 0 {
		return nil, partial
	}
	sort.Slice(intervals, func(i, j int) bool { return intervals[i].start < intervals[j].start })
	var sum int64
	cursor := from
	for _, interval := range intervals {
		if interval.end > cursor {
			sum += interval.end - max(interval.start, cursor)
			cursor = interval.end
		}
	}
	return float64(sum) / float64(time.Millisecond), partial
}
