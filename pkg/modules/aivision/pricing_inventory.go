package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// Keep every span of a candidate Trace. Exclude a Trace only if every in-window
// span proves the same foreign Agent and the requested Space. Ambiguous owners
// and invalid spans still go through the canonical scope checks.
func (s *oceanBaseStore) pricingTraceFilter(scope string, args []any, p nativeListParams) (string, []any) {
	agent := pageJSONKey("resource_attributes", "aivision.agent.id")
	space := pageJSONKey("resource_attributes", "aivision.space.id")
	owner := "JSON_UNQUOTE(" + agent + ")"
	valid := "JSON_TYPE(" + agent + ")='STRING' AND BINARY " + owner + "<>BINARY '' AND JSON_TYPE(" + space + ")='STRING' AND BINARY JSON_UNQUOTE(" + space + ")=BINARY ? AND BINARY trace_id<>BINARY '' AND BINARY span_id<>BINARY '' AND start_time_unix_nano IS NOT NULL"
	candidates := "SELECT BINARY trace_id FROM " + s.tracesTable() + " WHERE " + scope + " GROUP BY BINARY trace_id HAVING SUM(CASE WHEN " + valid + " THEN 0 ELSE 1 END)>0 OR COUNT(DISTINCT BINARY span_id)<>COUNT(*) OR COUNT(DISTINCT BINARY " + owner + ")<>1 OR MIN(BINARY " + owner + ")=BINARY ?"
	return " IN (" + candidates + ")", append(append([]any{}, args...), p.SpaceID, p.AgentUUID)
}

type pricingGroup struct {
	Provider string            `json:"provider"`
	Model    string            `json:"model"`
	Values   map[string]string `json:"values"`
}

const pricingInventoryContract = "native-agent-pricing-inventory-v1"

var errPricingFallback = errors.New("pricing facts require the complete scoped snapshot")

// Only whole, clean Traces may use their published billing facts. Incomplete
// coverage discards the aggregate and lets the caller read the original
// metrics/raw representation from the very same transaction.
func (s *oceanBaseStore) pricingInventory(ctx context.Context, tx *sql.Tx, org string, p nativeListParams, scope string, args []any, payloadLimit int) (any, error) {
	relation, cleanArgs := s.windowCleanRelation(org, p)
	joined, predicate, _ := strings.Cut(relation, " WHERE ")
	candidates := "SELECT trace_id,COUNT(*) AS span_count,COUNT(start_time_unix_nano) AS starts,MIN(start_time_unix_nano) AS first_start,MAX(start_time_unix_nano) AS last_start FROM " + s.tracesTable() + " WHERE " + scope + " GROUP BY BINARY trace_id,trace_id"
	facts := "JSON_EXTRACT(p.row_json,'$._pricingInventoryV1')"
	query := "SELECT r.span_count, CASE WHEN OCTET_LENGTH(" + facts + ")<=65536 THEN " + facts + " END, JSON_UNQUOTE(JSON_EXTRACT(p.row_json,'$.usage.costCoverage.billableCalls')) FROM (" + candidates + ") r LEFT JOIN (" + joined + ") ON (" + predicate + " AND p.node_count=r.span_count AND r.starts=r.span_count AND BINARY p.agent_uuid=BINARY ? AND r.first_start>=? AND r.last_start<?)"
	values := append(append(append([]any{}, args...), cleanArgs...), p.AgentUUID, p.From*1000000, p.To*1000000)
	rows, err := tx.QueryContext(ctx, query, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := map[[2]string]map[string]*big.Int{}
	var traces, spans, calls, entries int64
	for rows.Next() {
		var spanCount int64
		var receipt []byte
		var expected sql.NullInt64
		if err := rows.Scan(&spanCount, &receipt, &expected); err != nil {
			return nil, err
		}
		traces++
		spans += spanCount
		if traces > traceWindowTraceLimit || spans > traceWindowSpanLimit {
			return nil, errTraceWindowResourceBudget
		}
		if len(receipt) == 0 || !expected.Valid || expected.Int64 < 0 || expected.Int64 > spanCount {
			return nil, errPricingFallback
		}
		var parts []pricingGroup
		if err := json.Unmarshal(receipt, &parts); err != nil || parts == nil || int64(len(parts)) > expected.Int64 {
			return nil, errPricingFallback
		}
		var traceCalls int64
		seen := make(map[[2]string]bool, len(parts))
		for _, part := range parts {
			key := [2]string{part.Provider, part.Model}
			if seen[key] || part.Values["billableCalls"] == "" {
				return nil, errPricingFallback
			}
			seen[key] = true
			if groups[key] == nil {
				groups[key] = map[string]*big.Int{}
			}
			for field, value := range part.Values {
				if value == "" || len(value) > 28 || strings.Trim(value, "0123456789") != "" {
					return nil, errPricingFallback
				}
				amount, _ := new(big.Int).SetString(value, 10)
				if field == "billableCalls" {
					if !amount.IsInt64() || amount.Sign() == 0 || amount.Int64() > expected.Int64-traceCalls {
						return nil, errPricingFallback
					}
					traceCalls += amount.Int64()
				}
				sum := groups[key][field]
				if sum == nil {
					sum = new(big.Int)
					groups[key][field] = sum
					entries += int64(len(field) + len(key[0]) + len(key[1]) + 128)
					if entries > int64(payloadLimit) {
						return nil, errTraceWindowPayloadBudget
					}
				}
				sum.Add(sum, amount)
			}
		}
		if traceCalls != expected.Int64 {
			return nil, errPricingFallback
		}
		calls += traceCalls
	}
	if err := rows.Err(); err != nil {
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
	meta := map[string]any{"from": p.From, "to": p.To, "space_id": p.SpaceID, "user": p.User, "agent_product": p.AgentProduct, "agent_uuid": p.AgentUUID, "projection_context": p.ProjectionContext, "traceCount": traces, "spanCount": spans, "billableCalls": calls}
	if err := budget.validateEnvelope(meta); err != nil {
		return nil, fmt.Errorf("pricing inventory: %w", err)
	}
	return map[string]any{"supported": true, "complete": true, "contract": pricingInventoryContract, "meta": meta, "groups": result}, nil
}
