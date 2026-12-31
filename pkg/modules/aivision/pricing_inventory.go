package aivision

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"math/big"
	"sort"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
)

// Keep every span of a candidate Trace. Exclude a Trace only if every in-window
// span proves the same foreign Agent and the requested Space. Ambiguous owners
// and invalid spans still go through the canonical scope checks.
func pricingOwnership() (valid, owner string) {
	agent := pageJSONKey("resource_attributes", "aivision.agent.id")
	space := pageJSONKey("resource_attributes", "aivision.space.id")
	owner = "JSON_UNQUOTE(" + agent + ")"
	valid = "JSON_TYPE(" + agent + ")='STRING' AND BINARY " + owner + "<>BINARY '' AND JSON_TYPE(" + space + ")='STRING' AND BINARY JSON_UNQUOTE(" + space + ")=BINARY ? AND BINARY trace_id<>BINARY '' AND BINARY span_id<>BINARY '' AND start_time_unix_nano IS NOT NULL"
	return "SUM(CASE WHEN " + valid + " THEN 0 ELSE 1 END)=0 AND COUNT(DISTINCT BINARY span_id)=COUNT(*) AND COUNT(DISTINCT BINARY " + owner + ")=1", "MIN(BINARY " + owner + ")"
}

func (s *oceanBaseStore) pricingTraceFilter(scope string, args []any, p nativeListParams) (string, []any) {
	valid, owner := pricingOwnership()
	candidates := "SELECT BINARY trace_id FROM " + s.tracesTable() + " WHERE " + scope + " GROUP BY BINARY trace_id HAVING NOT (" + valid + ") OR " + owner + "=BINARY ?"
	return " IN (" + candidates + ")", append(append([]any{}, args...), p.SpaceID, p.AgentUUID)
}

type pricingGroup struct {
	Provider string            `json:"provider"`
	Model    string            `json:"model"`
	Values   map[string]string `json:"values"`
}

type pricingWindowMode uint8

const (
	pricingDisabled pricingWindowMode = iota
	pricingObservations
	pricingGroups
	pricingMixed
)

const mixedPricingInventoryContract = "native-agent-pricing-mixed-v1"
const pricingInventoryContract = "native-agent-pricing-inventory-v1"

var errPricingFallback = errors.NewInternalf(errors.CodeInternal, "pricing facts require the complete scoped snapshot")

// Classify each candidate once in the read transaction. Only residual IDs
// need raw Spans; ready Traces never enter a second metrics-window scan.
func (s *oceanBaseStore) pricingInventory(ctx context.Context, tx *sql.Tx, org string, p nativeListParams, scope string, args []any, payloadLimit int, useProjection bool) (any, error) {
	size := nativeSpanSourceBytesSQL()
	valid, owner := pricingOwnership()
	candidates := "SELECT (" + valid + ") AS pricing_valid," + owner + " AS pricing_owner,trace_id,COUNT(*) AS span_count,COUNT(start_time_unix_nano) AS starts,MIN(start_time_unix_nano) AS first_start,MAX(start_time_unix_nano) AS last_start,SUM(" + size + ") AS source_bytes,MAX(" + size + ") AS max_bytes FROM " + s.tracesTable() + " WHERE " + scope + " GROUP BY BINARY trace_id, trace_id HAVING pricing_valid=FALSE OR pricing_owner=BINARY ?"
	values := append([]any{p.SpaceID}, args...)
	values = append(values, p.AgentUUID)
	columns := "SELECT r.trace_id,r.span_count,r.source_bytes,r.max_bytes,"
	from := " FROM (" + candidates + ") r"
	query := columns + "NULL,NULL" + from
	if useProjection {
		relation, cleanArgs := s.windowCleanRelation(org, p)
		joined, predicate, _ := strings.Cut(relation, " WHERE ")
		// New publishers keep groups with private statistics so existing STORED
		// public-content columns stay small. Only the JSON boolean true selects
		// the nested receipt. Older top-level arrays and explicit null declines
		// keep their original meaning; a JSON string "true" is quoted on cast.
		legacy := "JSON_EXTRACT(p.row_json,'$._pricingInventoryV1')"
		nested := "JSON_EXTRACT(p.row_json,'$._statistics._pricingInventoryV1')"
		facts := "CASE WHEN BINARY " + legacy + "=BINARY 'true' THEN CASE WHEN OCTET_LENGTH(" + nested + ")<=65536 THEN " + nested + " END WHEN OCTET_LENGTH(" + legacy + ")<=65536 THEN " + legacy + " END"
		query = columns + facts + ",JSON_UNQUOTE(JSON_EXTRACT(p.row_json,'$.usage.costCoverage.billableCalls'))" + from + " LEFT JOIN (" + joined + ") ON (" + predicate + " AND r.pricing_valid=TRUE AND p.node_count=r.span_count AND r.starts=r.span_count AND BINARY p.agent_uuid=BINARY ? AND r.first_start>=? AND r.last_start<?)"
		values = append(values, cleanArgs...)
		values = append(values, p.AgentUUID, p.From*1000000, p.To*1000000)
	}
	rows, err := tx.QueryContext(ctx, query, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := map[[2]string]map[string]*big.Int{}
	residual := map[string]int64{}
	var traces, spans, calls, entries, rawSpans, rawBytes int64
	for rows.Next() {
		var id string
		var spanCount, sourceBytes, maxBytes int64
		var receipt []byte
		var expected sql.NullInt64
		if err := rows.Scan(&id, &spanCount, &sourceBytes, &maxBytes, &receipt, &expected); err != nil {
			return nil, err
		}
		traces++
		spans += spanCount
		if traces > traceWindowTraceLimit || spans > traceWindowSpanLimit {
			return nil, errTraceWindowResourceBudget
		}
		if id == "" || spanCount <= 0 {
			return nil, errors.NewInternalf(errors.CodeInternal, "invalid pricing candidate")
		}
		// A missing or invalid storage marker cannot establish this Trace's
		// pricing groups. Recover its spans without discarding valid neighbours.
		receipt = bytes.TrimSpace(receipt)
		if len(receipt) == 0 || receipt[0] != '[' {
			if p.PricingInventory == pricingGroups {
				return nil, errPricingFallback
			}
			rawSpans += spanCount
			rawBytes += sourceBytes
			if maxBytes > traceSpanSourceByteLimit || rawBytes > traceWindowSourceByteLimit {
				return nil, errPricingFallback
			}
			residual[id] = spanCount
			continue
		}
		if !expected.Valid || expected.Int64 < 0 || expected.Int64 > spanCount {
			return nil, errPricingFallback
		}
		if err := accumulatePricingReceipt(groups, receipt, expected.Int64, &entries, payloadLimit); err != nil {
			return nil, err
		}
		calls += expected.Int64
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	result := make([]pricingGroup, 0, len(groups))
	budget := newTraceWindowWireBudget(payloadLimit)
	for key, fields := range groups {
		values := make(map[string]string, len(fields))
		for field, sum := range fields {
			values[field] = sum.String()
		}
		if err := budget.addRow(map[string]any{"provider": key[0], "model": key[1], "values": values}); err != nil {
			return nil, err
		}
		result = append(result, pricingGroup{key[0], key[1], values})
	}
	meta := map[string]any{"from": p.From, "to": p.To, "space_id": p.SpaceID, "user": p.User, "agent_product": p.AgentProduct, "agent_uuid": p.AgentUUID, "projection_context": p.ProjectionContext, "traceCount": traces - int64(len(residual)), "spanCount": spans - rawSpans, "billableCalls": calls}
	if p.PricingContext {
		meta["pricingContext"] = pricingContextVersion
		meta["contextSpanCount"] = int64(0)
	}
	projected := map[string]any{"supported": true, "complete": true, "contract": pricingInventoryContract, "meta": meta, "groups": []pricingGroup{}}
	response := projected
	if len(residual) > 0 {
		response = map[string]any{"supported": true, "complete": true, "contract": mixedPricingInventoryContract, "projected": projected, "raw": []map[string]any{}, "traceCount": traces, "spanCount": spans}
		if p.PricingContext {
			response["pricingContext"] = pricingContextVersion
			response["contextSpanCount"] = int64(0)
		}
	}
	if err := budget.validateEmptyResponse(response); err != nil {
		return nil, err
	}
	projected["groups"] = result
	if len(residual) == 0 {
		return projected, nil
	}
	ids := make([]string, 0, len(residual))
	for id := range residual {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	details := make([]map[string]any, 0, len(ids))
	// Bound placeholders independently of the total 50k-Trace window.
	for len(ids) > 0 {
		n := min(len(ids), 512)
		params := append([]any{}, args...)
		placeholders := strings.TrimSuffix(strings.Repeat("?,", n), ",")
		keys := make([]any, n)
		for i, id := range ids[:n] {
			keys[i] = id
		}
		// The first predicate permits an index lookup, the second preserves
		// exact identity even on case-insensitive legacy tables.
		selected := scope + " AND trace_id IN (" + placeholders + ") AND BINARY trace_id IN (" + placeholders + ")"
		params = append(params, keys...)
		params = append(params, keys...)
		batch, _, err := s.readWindowRaw(ctx, tx, selected, params, budget)
		if err != nil {
			return nil, err
		}
		if len(batch) != n {
			return nil, errors.NewInternalf(errors.CodeInternal, "incomplete pricing recovery batch")
		}
		for _, detail := range batch {
			id := detail["traceId"].(string)
			if int64(len(detail["spans"].([]map[string]any))) != residual[id] {
				return nil, errors.NewInternalf(errors.CodeInternal, "inconsistent pricing recovery span count")
			}
			delete(residual, id)
		}
		details = append(details, batch...)
		ids = ids[n:]
	}
	if p.PricingContext {
		contextSpanCount, err := s.attachPricingContext(ctx, tx, org, p, details, spans, rawBytes, budget)
		if err != nil {
			return nil, err
		}
		response["contextSpanCount"] = contextSpanCount
		emptyProjected := map[string]any{"supported": true, "complete": true, "contract": pricingInventoryContract, "meta": meta, "groups": []pricingGroup{}}
		emptyResponse := map[string]any{"supported": true, "complete": true, "contract": mixedPricingInventoryContract, "projected": emptyProjected, "raw": []map[string]any{}, "traceCount": traces, "spanCount": spans, "pricingContext": pricingContextVersion, "contextSpanCount": contextSpanCount}
		if err := budget.validateEmptyResponse(emptyResponse); err != nil {
			return nil, err
		}
	}
	response["raw"] = details
	return response, nil
}

func accumulatePricingReceipt(groups map[[2]string]map[string]*big.Int, receipt []byte, expected int64, entries *int64, payloadLimit int) error {
	var parts []pricingGroup
	if err := json.Unmarshal(receipt, &parts); err != nil || parts == nil || int64(len(parts)) > expected {
		return errPricingFallback
	}
	var traceCalls int64
	seen := make(map[[2]string]bool, len(parts))
	for _, part := range parts {
		key := [2]string{part.Provider, part.Model}
		if seen[key] || part.Values["billableCalls"] == "" {
			return errPricingFallback
		}
		seen[key] = true
		if groups[key] == nil {
			groups[key] = map[string]*big.Int{}
		}
		for field, value := range part.Values {
			if value == "" || len(value) > 28 || strings.Trim(value, "0123456789") != "" {
				return errPricingFallback
			}
			amount, _ := new(big.Int).SetString(value, 10)
			if field == "billableCalls" {
				if !amount.IsInt64() || amount.Sign() == 0 || amount.Int64() > expected-traceCalls {
					return errPricingFallback
				}
				traceCalls += amount.Int64()
			}
			sum := groups[key][field]
			if sum == nil {
				sum = new(big.Int)
				groups[key][field] = sum
				*entries += int64(len(field) + len(key[0]) + len(key[1]) + 128)
				if *entries > int64(payloadLimit) {
					return errTraceWindowPayloadBudget
				}
			}
			sum.Add(sum, amount)
		}
	}
	if traceCalls != expected {
		return errPricingFallback
	}
	return nil
}
