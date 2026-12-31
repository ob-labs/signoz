package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
)

const pricingContextVersion = "v1"
const pricingContextBatchSize = 512

const pricingContextSpanProjection = `trace_id,
	span_id,
	parent_span_id,
	start_time_unix_nano,
	end_time_unix_nano,
	resource_attributes,
	attributes,
	payload`

// Keep only the resource attributes needed to verify Space, Agent, and
// product scope ownership for out-of-window context spans.
var pricingContextResourceAttributes = map[string]bool{
	"aivision.space.id":      true,
	"aivision.agent.id":      true,
	"aivision.agent.product": true,
}

// Keep only the exact token-usage and provenance attributes read by
// normalize_usage when determining whether a model-backed decision promotes to
// a billable call.
var pricingContextUsageAttributes = map[string]bool{
	"aivision.normalization.sources":               true,
	"langfuse.observation.usage_details":           true,
	"gen_ai.usage.input_tokens":                    true,
	"gen_ai.usage.output_tokens":                   true,
	"gen_ai.usage.total_tokens":                    true,
	"gen_ai.usage.cache_read.input_tokens":         true,
	"gen_ai.usage.input_cached_tokens":             true,
	"gen_ai.usage.cache_read_input_tokens":         true,
	"gen_ai.usage.cache_creation.input_tokens":     true,
	"gen_ai.usage.cache_write.input_tokens":        true,
	"gen_ai.usage.cache_creation_input_tokens":     true,
	"gen_ai.usage.cache_write_input_tokens":        true,
	"gen_ai.usage.reasoning_tokens":                true,
	"gen_ai.usage.reasoning.output_tokens":         true,
	"gen_ai.usage.reasoning_output_tokens":         true,
	"gen_ai.usage.output_reasoning_tokens":         true,
	"llm.token_count.prompt":                       true,
	"llm.token_count.completion":                   true,
	"llm.token_count.total":                        true,
	"llm.token_count.prompt_details.cache_read":    true,
	"llm.token_count.prompt_details.cache_write":   true,
	"llm.token_count.completion_details.reasoning": true,
	"agentic.usage.input_tokens.missing":           true,
	"agentic.usage.output_tokens.missing":          true,
	"agentic.usage.total_tokens.missing":           true,
	"agentic.usage.cacheReadInput_tokens.missing":  true,
	"agentic.usage.cacheWriteInput_tokens.missing": true,
	"agentic.usage.reasoning_tokens.missing":       true,
}

// Keep only the exact observation-kind, model, and decision-promotion
// attributes inspected by project_observation. Heavy IO bodies, tool payloads,
// metadata, events, links, and raw payloads are stripped.
var pricingContextKindAttributes = map[string]bool{
	"langfuse.observation.type":       true,
	"gen_ai.span.kind":                true,
	"openinference.span.kind":         true,
	"gen_ai.operation.name":           true,
	"aivision.normalization.sources":  true,
	"agentic.decision.type":           true,
	"agentic.decision.model":          true,
	"gen_ai.request.model":            true,
	"gen_ai.response.model":           true,
	"langfuse.observation.model.name": true,
	"llm.model_name":                  true,
}

func pricingContextSourceBytesSQL() string {
	columns := []string{"trace_id", "span_id", "parent_span_id", "resource_attributes", "attributes", "payload"}
	parts := make([]string, 0, len(columns))
	for _, column := range columns {
		parts = append(parts, "OCTET_LENGTH(COALESCE("+column+",''))")
	}
	return "(" + strings.Join(parts, "+") + "+2048)"
}

func decodeContextJSONValue(raw string, column string) (any, error) {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var value, extra any
	if decoder.Decode(&value) != nil || decoder.Decode(&extra) != io.EOF {
		return nil, fmt.Errorf("invalid pricing context JSON: %s", column)
	}
	return value, nil
}

// Populate scope verification attributes strictly from the collector-stamped
// resource_attributes column. Payload-only resource fields must never be
// promoted into the authorization envelope.
func extractPricingContextResource(row map[string]any) (map[string]any, error) {
	merged := map[string]any{}
	if value, exists := row["resource_attributes"]; exists && value != nil {
		res, ok := value.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("invalid pricing context resource_attributes object")
		}
		if nested, ok := res["attributes"].(map[string]any); ok {
			for key, nestedValue := range nested {
				merged[key] = nestedValue
			}
		}
		for key, topValue := range res {
			if key == "attributes" {
				if _, ok := topValue.(map[string]any); ok {
					continue
				}
			}
			merged[key] = topValue
		}
	}
	filtered := map[string]any{}
	for key := range pricingContextResourceAttributes {
		if value, exists := merged[key]; exists {
			filtered[key] = value
		}
	}
	return filtered, nil
}

func filterPricingContextAttributes(merged map[string]any) map[string]any {
	filtered := map[string]any{}
	for key, value := range merged {
		if pricingContextKindAttributes[key] || pricingContextUsageAttributes[key] {
			filtered[key] = value
			continue
		}
		if strings.HasPrefix(key, "attributes.") {
			if pricingContextUsageAttributes[strings.TrimPrefix(key, "attributes.")] {
				filtered[key] = value
			}
			continue
		}
		if key == "attributes" {
			if nested, ok := value.(map[string]any); ok {
				kept := map[string]any{}
				for nestedKey, nestedValue := range nested {
					if pricingContextUsageAttributes[nestedKey] {
						kept[nestedKey] = nestedValue
					}
				}
				if len(kept) > 0 {
					filtered["attributes"] = kept
				}
			}
		}
	}
	return filtered
}

func projectPricingContextSpan(row map[string]any) (map[string]any, error) {
	traceID, ok := row["trace_id"].(string)
	spanID, sok := row["span_id"].(string)
	if !ok || !sok || traceID == "" || spanID == "" {
		return nil, errors.New("missing pricing context span identity")
	}
	parentSpanID, _ := row["parent_span_id"].(string)
	for _, column := range []string{"resource_attributes", "attributes", "payload"} {
		if raw, ok := row[column].(string); ok {
			value, err := decodeContextJSONValue(raw, column)
			if err != nil {
				return nil, err
			}
			row[column] = value
		}
	}
	var payloadMap map[string]any
	switch typed := row["payload"].(type) {
	case map[string]any:
		payloadMap = typed
	case string:
		decoded, err := decodeContextJSONValue(typed, "payload")
		if err != nil {
			return nil, err
		}
		if decoded != nil {
			m, ok := decoded.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("invalid pricing context payload object")
			}
			payloadMap = m
		}
	}
	resourceAttrs, err := extractPricingContextResource(row)
	if err != nil {
		return nil, err
	}
	mergedAttrs := map[string]any{}
	if payloadMap != nil {
		if value, exists := payloadMap["attributes"]; exists && value != nil {
			attrs, ok := value.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("invalid pricing context payload attributes object")
			}
			for key, attrValue := range attrs {
				mergedAttrs[key] = attrValue
			}
		}
	}
	if value, exists := row["attributes"]; exists && value != nil {
		attrs, ok := value.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("invalid pricing context attributes object")
		}
		for key, attrValue := range attrs {
			mergedAttrs[key] = attrValue
		}
	}
	normalizeNativeTimestamp(row, "start_time_unix_nano")
	normalizeNativeTimestamp(row, "end_time_unix_nano")
	return map[string]any{
		"trace_id":             traceID,
		"span_id":              spanID,
		"parent_span_id":       parentSpanID,
		"start_time_unix_nano": row["start_time_unix_nano"],
		"end_time_unix_nano":   row["end_time_unix_nano"],
		"resource_attributes":  resourceAttrs,
		"attributes":           filterPricingContextAttributes(mergedAttrs),
	}, nil
}

// attachPricingContext loads authorized out-of-window context spans
// (timestamp < from*1e6 OR timestamp >= to*1e6) for the raw/residual traces in
// the same repeatable-read transaction. Heavy span bodies are stripped to the
// strict billability/scope allowlist, and span count, source byte, per-span
// byte, and wire payload budgets are enforced fail-closed.
func (s *oceanBaseStore) attachPricingContext(
	ctx context.Context,
	tx *sql.Tx,
	org string,
	p nativeListParams,
	details []map[string]any,
	inWindowSpans int64,
	inWindowSourceBytes int64,
	wireBudget *traceWindowWireBudget,
) (int64, error) {
	if len(details) == 0 {
		return 0, nil
	}
	physicalScope, physicalArgs, err := traceWindowPhysicalScope(org, p, "")
	if err != nil {
		return 0, err
	}
	byTrace := make(map[string]map[string]any, len(details))
	inWindowSpanIDs := make(map[string]map[string]bool, len(details))
	traceIDs := make([]string, 0, len(details))
	for _, detail := range details {
		traceID, ok := detail["traceId"].(string)
		if !ok || traceID == "" || byTrace[traceID] != nil {
			return 0, errors.New("duplicate or missing raw trace identity for pricing context")
		}
		if err := wireBudget.addContextGroup(); err != nil {
			return 0, err
		}
		byTrace[traceID] = detail
		traceIDs = append(traceIDs, traceID)
		spanSet := map[string]bool{}
		if spans, ok := detail["spans"].([]map[string]any); ok {
			for _, span := range spans {
				if sid, ok := span["span_id"].(string); ok && sid != "" {
					spanSet[sid] = true
				}
			}
		}
		inWindowSpanIDs[traceID] = spanSet
	}
	sort.Strings(traceIDs)
	fromNS := p.From * 1000000
	toNS := p.To * 1000000

	expectedCounts := map[string]int64{}
	crossingIDs := []string{}
	var totalContextSpans, totalContextBytes int64
	sourceBytesSQL := pricingContextSourceBytesSQL()

	for start := 0; start < len(traceIDs); start += pricingContextBatchSize {
		end := min(start+pricingContextBatchSize, len(traceIDs))
		chunk := traceIDs[start:end]
		chunkSet := make(map[string]bool, len(chunk))
		keys := make([]any, len(chunk))
		for i, id := range chunk {
			chunkSet[id] = true
			keys[i] = id
		}
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		where := physicalScope + " AND trace_id IN (" + placeholders + ") AND BINARY trace_id IN (" + placeholders + ") AND (timestamp<? OR timestamp>=?)"
		queryArgs := make([]any, 0, len(physicalArgs)+2*len(chunk)+2)
		queryArgs = append(queryArgs, physicalArgs...)
		queryArgs = append(queryArgs, keys...)
		queryArgs = append(queryArgs, keys...)
		queryArgs = append(queryArgs, fromNS, toNS)
		preflightSQL := "SELECT trace_id,COUNT(*) AS span_count,COALESCE(SUM(" + sourceBytesSQL + "),0) AS source_bytes,COALESCE(MAX(" + sourceBytesSQL + "),0) AS max_bytes FROM " + s.tracesTable() + " WHERE " + where + " GROUP BY BINARY trace_id,trace_id"
		err := scanReadModelRowsEach(ctx, tx, preflightSQL, queryArgs, func(row map[string]any) error {
			id, ok := row["trace_id"].(string)
			if !ok || !chunkSet[id] || expectedCounts[id] != 0 {
				return errors.New("invalid pricing context trace identity")
			}
			count, err := asInt64(row["span_count"])
			if err != nil || count <= 0 {
				return errors.New("invalid pricing context span count")
			}
			sourceBytes, err := asInt64(row["source_bytes"])
			if err != nil || sourceBytes < 0 {
				return errors.New("invalid pricing context source byte count")
			}
			maxBytes, err := asInt64(row["max_bytes"])
			if err != nil || maxBytes < 0 {
				return errors.New("invalid pricing context maximum span byte count")
			}
			if maxBytes > traceSpanSourceByteLimit ||
				count > traceWindowSpanLimit-inWindowSpans-totalContextSpans ||
				sourceBytes > traceWindowSourceByteLimit-inWindowSourceBytes-totalContextBytes {
				return fmt.Errorf("%w (50000 Traces,500000 spans,512 MiB source,16 MiB per span); narrow the time range", errTraceWindowResourceBudget)
			}
			totalContextSpans += count
			totalContextBytes += sourceBytes
			expectedCounts[id] = count
			crossingIDs = append(crossingIDs, id)
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	if len(crossingIDs) == 0 {
		for _, detail := range details {
			detail["contextSpans"] = []map[string]any{}
		}
		return 0, nil
	}
	sort.Strings(crossingIDs)

	seenContext := make(map[string]map[string]bool, len(crossingIDs))
	attached := make(map[string][]map[string]any, len(crossingIDs))
	var totalLoaded int64

	for start := 0; start < len(crossingIDs); start += pricingContextBatchSize {
		end := min(start+pricingContextBatchSize, len(crossingIDs))
		chunk := crossingIDs[start:end]
		chunkSet := make(map[string]bool, len(chunk))
		keys := make([]any, len(chunk))
		for i, id := range chunk {
			chunkSet[id] = true
			keys[i] = id
		}
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		where := physicalScope + " AND trace_id IN (" + placeholders + ") AND BINARY trace_id IN (" + placeholders + ") AND (timestamp<? OR timestamp>=?)"
		queryArgs := make([]any, 0, len(physicalArgs)+2*len(chunk)+2)
		queryArgs = append(queryArgs, physicalArgs...)
		queryArgs = append(queryArgs, keys...)
		queryArgs = append(queryArgs, keys...)
		queryArgs = append(queryArgs, fromNS, toNS)
		fetchSQL := "SELECT " + pricingContextSpanProjection + " FROM " + s.tracesTable() + " WHERE " + where + " ORDER BY BINARY trace_id,timestamp,BINARY span_id"
		err := scanReadModelRowsEach(ctx, tx, fetchSQL, queryArgs, func(row map[string]any) error {
			id, ok := row["trace_id"].(string)
			sid, sok := row["span_id"].(string)
			if !ok || !sok || id == "" || sid == "" || !chunkSet[id] {
				return errors.New("unexpected pricing context span identity")
			}
			if inWindowSpanIDs[id][sid] {
				return errors.New("pricing context span duplicates in-window span identity")
			}
			if seenContext[id] == nil {
				seenContext[id] = map[string]bool{}
			}
			if seenContext[id][sid] {
				return errors.New("duplicate pricing context span identity")
			}
			seenContext[id][sid] = true
			ctxSpan, err := projectPricingContextSpan(row)
			if err != nil {
				return err
			}
			if attached[id] == nil {
				attached[id] = make([]map[string]any, 0, expectedCounts[id])
			}
			if err := wireBudget.addRow(ctxSpan); err != nil {
				return err
			}
			attached[id] = append(attached[id], ctxSpan)
			totalLoaded++
			if int64(len(attached[id])) > expectedCounts[id] {
				return errors.New("pricing context span count grew inside snapshot")
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	if totalLoaded != totalContextSpans {
		return 0, errors.New("incomplete pricing context window")
	}
	for _, id := range crossingIDs {
		if int64(len(attached[id])) != expectedCounts[id] {
			return 0, errors.New("incomplete pricing context trace")
		}
	}
	for _, detail := range details {
		id := detail["traceId"].(string)
		if spans, ok := attached[id]; ok {
			detail["contextSpans"] = spans
		} else {
			detail["contextSpans"] = []map[string]any{}
		}
	}
	return totalLoaded, nil
}
