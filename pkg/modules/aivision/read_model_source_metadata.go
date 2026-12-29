package aivision

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
)

// The normal transport budget also bounds each JSON document parsed by OB.
// For a larger Trace, first check the largest individual document and the
// minimum retained width without constructing JSON. Only attributes and
// payload are eligible for body removal. The caller also bounds aggregate
// source work and checks the actual stripped Span and Trace widths before
// materializing any data. All reads use the same fenced, read-only snapshot.
func (s *oceanBaseStore) canStripHistoricalBodies(ctx context.Context, tx *sql.Tx, scope string, args []any) (bool, error) {
	var attributes, payload, retained int64
	query := "SELECT COALESCE(MAX(OCTET_LENGTH(attributes)),0),COALESCE(MAX(OCTET_LENGTH(payload)),0)," +
		"COALESCE(SUM(" + spanSourceBytesSQL("''", "''") + "),0) FROM " + s.tracesTable() + " WHERE " + scope
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&attributes, &payload, &retained); err != nil {
		return false, err
	}
	return attributes >= 0 && attributes <= sourcePageTraceByteLimit &&
		payload >= 0 && payload <= sourcePageTraceByteLimit &&
		retained >= 0 && retained <= projectionBatchPayloadLimit, nil
}

// Strip only body fields. Skill recognition reads arguments and result aliases
// from the merged normalized and legacy attributes, including explicit failure
// and Codex exit evidence. Preserve those aliases whenever either copy has a
// Skill marker or tool argument. Oversized retained evidence hits the existing
// metadata budget and defers publication of that Trace.
func historicalSourceMetadataSQL() (attributes string, payload string) {
	const normalized = "CASE WHEN JSON_VALID(attributes)=1 THEN attributes END"
	// The outline supports old span objects wrapped in one JSON string.
	// Preserve non-object and malformed values for the existing decoder.
	const legacy = "CASE WHEN JSON_VALID(payload)=1 THEN CASE WHEN LEFT(payload,1)='{' THEN payload " +
		"WHEN JSON_TYPE(payload)='STRING' AND JSON_VALID(JSON_UNQUOTE(payload))=1 THEN " +
		"CASE WHEN JSON_TYPE(JSON_UNQUOTE(payload))='OBJECT' THEN JSON_UNQUOTE(payload) ELSE payload END ELSE payload END END"
	paths := func(prefix string, keys []string) string {
		paths := make([]string, 0, len(keys))
		for _, key := range keys {
			paths = append(paths, "'"+prefix+strconv.Quote(key)+"'")
		}
		return strings.Join(paths, ",")
	}
	markers := []string{
		"agentic.tool.type", "agentic.skill.name", "gen_ai.skill.name", "agentic.skill.invocation.source",
		"agentic.tool.call.arguments", "gen_ai.tool.call.arguments", "gen_ai.tool.call.input",
	}
	has := func(doc, prefix string, keys []string) string {
		return "COALESCE(JSON_CONTAINS_PATH(" + doc + ",'one'," + paths(prefix, keys) + "),0)=1"
	}
	skillCandidate := "(" + has(normalized, "$.", markers) + " OR " + has(legacy, "$.attributes.", markers) + ")"
	body := []string{
		"gen_ai.input.messages", "gen_ai.output.messages", "langfuse.trace.input", "langfuse.trace.output",
		"aivision.request.input", "aivision.request.output",
	}
	sdkIO := []string{"langfuse.observation.input", "langfuse.observation.output", "input.value", "output.value"}
	strip := func(column, doc, prefix string) string {
		// gen_ai.tool.call.result is exclusively tool evidence and is always retained.
		return "CASE WHEN " + doc + " IS NULL THEN " + column +
			" WHEN " + has(doc, prefix, sdkIO) + " AND " + skillCandidate +
			" THEN JSON_REMOVE(" + doc + "," + paths(prefix, body) + ")" +
			" ELSE JSON_REMOVE(" + doc + "," + paths(prefix, body) + "," + paths(prefix, sdkIO) + ") END"
	}
	return strip("attributes", normalized, "$."), strip("payload", legacy, "$.attributes.")
}
