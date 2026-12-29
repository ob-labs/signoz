package aivision

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/querier"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
)

type nativeListParams struct {
	scheduledSQL           bool // server-side trial only, never populated from query parameters
	PricingInventory       pricingWindowMode
	ProjectionContext      string
	From                   int64
	To                     int64
	User                   string
	SpaceID                string
	AgentProduct           string
	AgentUUID              string
	TraceID                string
	TraceIDs               []string
	SessionID              string
	SessionIDs             []string
	SpanIDs                []string
	Page                   int
	Limit                  int
	Fields                 []string
	Filters                []nativeFilter
	OrderBy                string
	SearchType             string
	Keyword                string
	InputKeyword           string
	Tags                   []string
	Env                    string
	Scene                  string
	Username               string
	IncludeSpans           bool
	OperationFacts         bool
	AllowPartialStatistics bool
	MetadataOnly           bool
	Topics                 *topicFilter
	ObservationModel       string
	BoundedContent         bool
	TokenNullsLast         bool
	SpansOnly              bool
	TraceOutline           bool
	TracePreview           bool

	AllowPartialContent   bool
	AllowPartialSummaries bool
	AllowPendingSummaries bool
	AllowDirectoryRows    bool
	// Internal only. Populated from the same snapshot as the page, never from a caller.
	unavailableSummaries []string
}

const nativeSpanProjectionCore = `trace_id,
	span_id,
	parent_span_id,
	span_name AS name,
	span_kind AS kind,
	status_code,
	status_message,
	start_time_unix_nano,
	end_time_unix_nano,
	duration_nano,
	service_name,
	scope_name,
	scope_version,
	user_id,
	space_id,
	agent_product,
	session_id,
	resource_attributes`

const nativeSpanProjection = nativeSpanProjectionCore + `,
	attributes,
	events,
	links,
	payload`

// Match the default native detail row ceiling for compact traces.
const maxTraceOutlineSpans = 10000
const maxTraceOutlineBytes = 16 * 1024 * 1024
const maxTracePreviewSpans = 128
const maxTracePreviewSourceBytes = 256 * 1024

// Exact list filters inspect complete recorded content. A larger source
// belongs in the background preparation path, before decoding any bodies.
const maxTraceContentSpans = 10000
const maxTraceContentSourceBytes = 32 << 20

// A storage commit changes this token even when an upsert keeps the span ID,
// timestamps and body length. Keep the SCN lossless across JSON/JavaScript.
const nativeSpanRevision = "CAST(trace_span.ORA_ROWSCN AS CHAR) AS source_row_revision"

// The outline keeps bounded metadata for tree classification and canonical
// usage. Input, output, media, events and raw payload stay in storage.
var nativeTraceOutlineProjection = `trace_id, span_id, parent_span_id,
	span_name AS name, span_kind AS kind, status_code,
	LEFT(status_message, 512) AS status_message,
	start_time_unix_nano, end_time_unix_nano, duration_nano,
	service_name, scope_name, scope_version,
	user_id, space_id, agent_product, session_id, ` +
	nativeOutlineResource.projection + ", " + nativeOutlineAttribute.projection + ", " + nativeOutlineEnvironmentProjection +
	", " + nativeOutlineAttribute.traceUpdateKeys + " AS outline_trace_update_keys, " +
	nativeSpanSourceBytesSQL() + " AS preview_source_bytes, " + nativeSpanRevision

var nativeOutlineEnvironmentProjection = "CASE WHEN " + nativeOutlineResource.environmentClipped +
	" OR " + nativeOutlineAttribute.environmentClipped + " THEN 'clipped' ELSE 'complete' END AS outline_environment_evidence"

var outlineResourceEnvironmentKeys = []string{"ant.agent.env", "deployment.environment.name", "deployment.environment"}

var nativeOutlineResource = traceOutlineFields(
	"resource_attributes", "outline_resource", []string{
		"aivision.space.id", "aivision.agent.id", "aivision.agent.product",
		"service.name", "telemetry.sdk.name",
	}, outlineResourceEnvironmentKeys, nil, nil)

var nativeOutlineAttribute = traceOutlineFields(
	"attributes", "outline_attributes", []string{
		"langfuse.trace.id", "langfuse.session.id",
		"langfuse.internal.is_app_root", "langfuse.internal.as_root",
		"langfuse.observation.level", "langfuse.observation.status_message",
		"langfuse.observation.completion_start_time",
		"gen_ai.conversation.id", "session.id",
		"gen_ai.tool.name",
		"gen_ai.tool.call.name", "agentic.tool.type", "agentic.tool.raw_name",
		"gen_ai.tool.namespace", "gen_ai.tool.call.id",
		"gen_ai.skill.name", "agentic.skill.name",
		"mcp.server_id", "mcp.tool_name", "gen_ai.mcp.server.name", "mcp.server.name",
		"pilot.tool.outcome", "pilot.mcp.source", "error.type",
		"aivision.otlp.scope.name", "aivision.otlp.scope.version",
		"powercontext.operation", "powercontext.context.status",
	}, []string{"langfuse.environment", "deployment.environment.name", "deployment.environment"}, []string{
		"langfuse.observation.type",
		"gen_ai.span.kind", "openinference.span.kind", "gen_ai.operation.name",
		"gen_ai.request.model", "gen_ai.response.model",
		"langfuse.observation.model.name", "llm.model_name",
		"gen_ai.provider.name", "gen_ai.system",
		"agentic.decision.type", "agentic.decision.model",
		"aivision.billing.mode",
		"gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens", "gen_ai.usage.total_tokens",
		"gen_ai.usage.cache_read.input_tokens", "gen_ai.usage.cache_creation.input_tokens",
		"gen_ai.usage.input_cached_tokens", "gen_ai.usage.cache_read_input_tokens",
		"gen_ai.usage.cache_write.input_tokens", "gen_ai.usage.cache_creation_input_tokens",
		"gen_ai.usage.reasoning.output_tokens", "gen_ai.usage.output_reasoning_tokens",
		"gen_ai.usage.reasoning_tokens", "gen_ai.usage.reasoning_output_tokens",
		"gen_ai.usage.input_cost", "gen_ai.usage.output_cost", "gen_ai.usage.total_cost",
		"llm.token_count.prompt", "llm.token_count.completion", "llm.token_count.total",
		"llm.token_count.prompt_details.cache_read", "llm.token_count.prompt_details.cache_write",
		"llm.token_count.completion_details.reasoning",
		"agentic.usage.input_tokens.missing", "agentic.usage.output_tokens.missing",
		"agentic.usage.total_tokens.missing", "agentic.usage.cacheReadInput_tokens.missing",
		"agentic.usage.cacheWriteInput_tokens.missing", "agentic.usage.reasoning_tokens.missing",
	}, []string{
		"langfuse.observation.usage_details", "langfuse.observation.cost_details",
		"aivision.normalization.sources",
	})

type outlineFields struct {
	projection         string
	join               string
	environmentClipped string
	traceUpdateKeys    string
}

// JSON Merge Patch recursively merges object-valued fields. First deleting
// every normalized key from the legacy object gives the same shallow overlay
// as project_observation, including whole-object replacement and explicit
// nulls. When all legacy keys are already shadowed, read normalized attributes
// directly without rebuilding the row's potentially large input and output.
const outlineNormalized = "COALESCE(NULLIF(trace_span.attributes, ''), '{}')"

// The native decoder and Django together can unwrap a historical JSON string
// payload. Ordinary OTLP payloads start with an object and need one parse.
func nativeSpanPayloadObjectSQL(column string) string {
	payload := "COALESCE(NULLIF(" + column + ", ''), '{}')"
	return "CASE WHEN LEFT(" + column + ", 1) = '{' THEN " + column + " " +
		"WHEN JSON_TYPE(" + payload + ") = 'STRING' THEN CASE WHEN JSON_VALID(JSON_UNQUOTE(" + payload +
		")) THEN JSON_UNQUOTE(" + payload + ") ELSE '{}' END ELSE " + payload + " END"
}

const outlineEffectiveAttributes = "CASE WHEN JSON_CONTAINS(COALESCE(JSON_KEYS(" + outlineNormalized +
	"), JSON_ARRAY()), COALESCE(JSON_KEYS(outline_payload.legacy_attrs), JSON_ARRAY())) = 1 THEN " + outlineNormalized +
	" WHEN JSON_TYPE(" + outlineNormalized + ") = 'NULL' THEN outline_payload.legacy_attrs" +
	" ELSE JSON_MERGE_PRESERVE(JSON_MERGE_PATCH(COALESCE(outline_payload.legacy_attrs, '{}'), " +
	"(SELECT COALESCE(JSON_OBJECTAGG(attr_key, NULL), JSON_OBJECT()) FROM JSON_TABLE(JSON_KEYS(" + outlineNormalized +
	"), '$[*]' COLUMNS(attr_key TEXT PATH '$')) AS normalized_keys)), " + outlineNormalized + ") END"

// Guard both JSON_TABLE inputs before parsing or merging the original and
// normalized bodies. The resource projection remains independent so an
// oversized body never supplies or bypasses the authenticated span scope.
const outlineAttributeBytes = "OCTET_LENGTH(COALESCE(trace_span.attributes,''))"

var outlineBodySkipped = fmt.Sprintf(outlineAttributeBytes+" + OCTET_LENGTH(COALESCE(trace_span.payload,'')) > %d", sourcePageSpanByteLimit)

func traceOutlineFields(column, alias string, scalars, environment, pricingScalars, pricingObjects []string) outlineFields {
	var args, columns, pricingClipped, environmentClipped []string
	var traceUpdateKeys string
	const scalarTypes = "'STRING','INTEGER','UNSIGNED INTEGER','DOUBLE','DECIMAL','BOOLEAN'"
	add := func(key, kinds string, maxBytes int, typed bool) (string, string) {
		field := fmt.Sprintf("field_%d", len(columns))
		columns = append(columns, fmt.Sprintf(`%s JSON PATH '$."%s"' NULL ON EMPTY NULL ON ERROR`, field, key))
		value := alias + "." + field
		if column == "resource_attributes" && kinds == "'STRING'" {
			// Full detail unwraps the resource's nested attributes first, then
			// overlays the stored top-level fields, including explicit nulls.
			columns = append(columns,
				fmt.Sprintf(`has_%s INT EXISTS PATH '$."%s"'`, field, key),
				fmt.Sprintf(`nested_%s JSON PATH '$.attributes."%s"' NULL ON EMPTY NULL ON ERROR`, field, key))
			value = fmt.Sprintf("(CASE WHEN %s.has_%s = 1 THEN %s ELSE %s.nested_%s END)", alias, field, value, alias, field)
		}
		unquoted := "JSON_UNQUOTE(" + value + ")"
		validType := fmt.Sprintf("JSON_TYPE(%s) IN (%s)", value, kinds)
		oversize := fmt.Sprintf("OCTET_LENGTH(%s) > %d", unquoted, maxBytes)
		projected := unquoted
		if typed && kinds == scalarTypes {
			// A numeric model cannot make a routing decision billable.
			projected = value
		}
		bounded := fmt.Sprintf("CASE WHEN %s AND OCTET_LENGTH(%s) <= %d THEN %s END", validType, unquoted, maxBytes, projected)
		args = append(args, "'"+key+"'", bounded)
		return validType, oversize
	}
	for _, key := range scalars {
		rootFlag := key == "langfuse.internal.is_app_root" || key == "langfuse.internal.as_root"
		add(key, scalarTypes, 512, rootFlag)
	}
	for _, key := range environment {
		validType, oversize := add(key, "'STRING'", 512, true)
		environmentClipped = append(environmentClipped, "("+validType+" AND "+oversize+")")
	}
	addPricing := func(key, kinds string, maxBytes int) {
		validType, oversize := add(key, kinds, maxBytes, true)
		pricingClipped = append(pricingClipped, "(NOT ("+validType+") OR "+oversize+")")
		// normalize_usage can inherit this key from an embedded map or a
		// prefixed alias. Presence alone is sufficient to decline additivity.
		for _, path := range []string{fmt.Sprintf(`$.attributes."%s"`, key), fmt.Sprintf(`$."attributes.%s"`, key)} {
			field := fmt.Sprintf("alternate_%d", len(columns))
			columns = append(columns, fmt.Sprintf("%s INT EXISTS PATH '%s'", field, path))
			pricingClipped = append(pricingClipped, alias+"."+field+" = 1")
		}
	}
	for _, key := range pricingScalars {
		addPricing(key, scalarTypes, 512)
	}
	for _, key := range pricingObjects {
		addPricing(key, "'OBJECT','STRING'", 4096)
	}
	if column == "attributes" {
		// SDK trace updates can come from any observation. Preserve their
		// JSON types and distinguish an explicit clear from a missing key.
		var present, updateKeys []string
		for _, update := range []struct {
			key      string
			maxBytes int
		}{
			{"gen_ai.user.id", 512}, {"langfuse.user.id", 512}, {"user.id", 512},
			{"langfuse.trace.tags", 4096},
		} {
			field := fmt.Sprintf("field_%d", len(columns))
			columns = append(columns,
				fmt.Sprintf(`%s JSON PATH '$."%s"' NULL ON EMPTY NULL ON ERROR`, field, update.key),
				fmt.Sprintf(`has_%s INT EXISTS PATH '$."%s"'`, field, update.key))
			value := alias + "." + field
			args = append(args, "'"+update.key+"'", fmt.Sprintf("CASE WHEN OCTET_LENGTH(JSON_UNQUOTE(%s)) <= %d THEN %s END", value, update.maxBytes, value))
			updateKeys = append(updateKeys, update.key)
			present = append(present, fmt.Sprintf("IF(%s.has_%s = 1, '%s', NULL)", alias, field, update.key))
		}
		// An omitted body can contain updates. Mask stale values using the
		// same explicit-null semantics as an individual oversized SDK field.
		traceUpdateKeys = "CASE WHEN " + outlineBodySkipped + " THEN '" + strings.Join(updateKeys, " ") + "' ELSE CONCAT_WS(' ', " + strings.Join(present, ", ") + ") END"
	}
	projectedObject := "JSON_OBJECT(" + strings.Join(args, ", ") + ")"
	if column == "attributes" {
		// Decode the projected JSON with UseNumber, like the full span's TEXT
		// column. A database JSON result would round large numeric SDK IDs.
		projectedObject = "CAST(" + projectedObject + " AS CHAR)"
	}
	projection := projectedObject + " AS " + column
	document := "COALESCE(NULLIF(trace_span." + column + ", ''), '{}')"
	var join string
	if column == "attributes" {
		// Keep normalized metadata when only the legacy payload is
		// oversized. Large events and links require no attribute omission.
		document = fmt.Sprintf("CASE WHEN "+outlineAttributeBytes+" > %d THEN '{}' ELSE %s END", sourcePageSpanByteLimit, outlineEffectiveAttributes)
		payload := "CASE WHEN " + outlineBodySkipped + " THEN '{}' ELSE " + nativeSpanPayloadObjectSQL("trace_span.payload") + " END"
		pricingClipped = append(pricingClipped, outlineBodySkipped)
		environmentClipped = append(environmentClipped, outlineBodySkipped)
		payloadColumns := []string{"legacy_attrs JSON PATH '$.attributes' NULL ON EMPTY NULL ON ERROR"}
		for i, key := range outlineResourceEnvironmentKeys {
			field := fmt.Sprintf("flat_env_%d", i)
			payloadColumns = append(payloadColumns, fmt.Sprintf(`%s INT EXISTS PATH '$."resource.attributes.%s"'`, field, key))
			environmentClipped = append(environmentClipped, "outline_payload."+field+" = 1")
		}
		join = ", JSON_TABLE(" + payload + ", '$' COLUMNS (" + strings.Join(payloadColumns, ", ") + ")) AS outline_payload"
		projection += ", CASE WHEN " + strings.Join(pricingClipped, " OR ") +
			" THEN 'clipped' ELSE 'complete' END AS outline_pricing_evidence"
	}
	join += ", JSON_TABLE(" + document + ", '$' COLUMNS (" + strings.Join(columns, ", ") + ")) AS " + alias
	return outlineFields{projection, join, strings.Join(environmentClipped, " OR "), traceUpdateKeys}
}

func (store *oceanBaseStore) listTraces(ctx context.Context, orgID string, params nativeListParams) (nativeTraceListResponse, error) {
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeTraceListResponse{}, err
	}
	countSQL := "SELECT COUNT(*) AS total_items FROM (SELECT trace_id FROM " + store.tracesTable() + " WHERE " + where + " GROUP BY trace_id) AS matching_traces"
	countRows, err := store.queryRows(ctx, countSQL, args...)
	if err != nil {
		return nativeTraceListResponse{}, err
	}
	total, err := firstInt(countRows, "total_items")
	if err != nil {
		return nativeTraceListResponse{}, err
	}

	offset := (params.Page - 1) * params.Limit
	query := `SELECT
	trace_id,
	MIN(start_time_unix_nano) AS start_time_unix_nano,
	MAX(end_time_unix_nano) AS end_time_unix_nano,
	COUNT(*) AS span_count,
	COALESCE(MAX(CASE WHEN parent_span_id IS NULL OR parent_span_id = '' THEN span_name END), MIN(span_name)) AS name,
	COALESCE(MAX(CASE WHEN parent_span_id IS NULL OR parent_span_id = '' THEN service_name END), MAX(service_name)) AS service_name,
	CASE WHEN COALESCE(SUM(CASE WHEN status_code = 2 THEN 1 ELSE 0 END), 0) > 0 THEN 2 ELSE MAX(status_code) END AS status_code,
	MAX(user_id) AS user_id,
	MAX(space_id) AS space_id,
	MAX(agent_product) AS agent_product,
	MAX(session_id) AS session_id,
	` + rootPreferredSQL("COALESCE(NULLIF("+traceAttributeTextSQL("gen_ai.span.kind")+", ''), NULLIF(span_kind, ''))") + ` AS ` + quoteIdentifier("attributes.gen_ai.span.kind") + `,
	` + rootPreferredSQL("COALESCE(NULLIF("+traceAttributeTextSQL("gen_ai.request.model")+", ''), NULLIF("+traceAttributeTextSQL("gen_ai.response.model")+", ''))") + ` AS ` + quoteIdentifier("attributes.gen_ai.request.model") + `,
	` + rootPreferredSQL(traceInputSQL()) + ` AS ` + quoteIdentifier("attributes.gen_ai.input.messages") + `,
	` + rootPreferredSQL(traceOutputSQL()) + ` AS ` + quoteIdentifier("attributes.gen_ai.output.messages") + `,
	` + rootPreferredSQL(traceToolNameSQL()) + ` AS ` + quoteIdentifier("attributes.gen_ai.tool.call.name") + `,
	` + rootPreferredSQL(traceTagsSQL()) + ` AS ` + quoteIdentifier("attributes.langfuse.trace.tags") + `,
	` + rootPreferredSQL(traceEnvSQL()) + ` AS ` + quoteIdentifier("resource.attributes.ant.agent.env") + `,
	` + rootPreferredSQL(traceSceneSQL()) + ` AS ` + quoteIdentifier("resource.attributes.ant.agent.scene") + `,
	` + rootPreferredSQL(traceUsernameSQL()) + ` AS ` + quoteIdentifier("attributes.ant.username") + `,
		` + inputTokenSumSQL() + ` AS input_tokens,
		` + outputTokenSumSQL() + ` AS output_tokens,
		` + totalTokenSumSQL() + ` AS total_tokens,
	COALESCE(SUM(CASE WHEN status_code = 2 THEN 1 ELSE 0 END), 0) AS error_count
	FROM ` + store.tracesTable() + ` WHERE ` + where + `
	GROUP BY trace_id ORDER BY ` + nativeTraceOrderBy(params.OrderBy) + ` LIMIT ? OFFSET ?`
	queryArgs := append(append([]any{}, args...), params.Limit, offset)
	rows, err := store.queryRows(ctx, query, queryArgs...)
	if err != nil {
		return nativeTraceListResponse{}, err
	}
	for _, row := range rows {
		normalizeNativeTimestamp(row, "start_time_unix_nano")
		normalizeNativeTimestamp(row, "end_time_unix_nano")
		row["period"] = row["start_time_unix_nano"]
	}
	return nativeTraceListResponse{Data: rows, Meta: buildPageMeta(params.Page, params.Limit, int(total))}, nil
}

func (store *oceanBaseStore) getTraceSpanCount(ctx context.Context, orgID, traceID string, params nativeListParams) (nativeTraceCountResponse, error) {
	if strings.TrimSpace(traceID) == "" || len(traceID) > 255 {
		return nativeTraceCountResponse{}, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid traceID")
	}
	params.TraceID = traceID
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeTraceCountResponse{}, err
	}
	rows, err := store.queryRows(ctx, "SELECT COUNT(*) AS span_count FROM "+store.tracesTable()+" WHERE "+where, args...)
	if err != nil {
		return nativeTraceCountResponse{}, err
	}
	count, err := firstInt(rows, "span_count")
	if err != nil {
		return nativeTraceCountResponse{}, err
	}
	return nativeTraceCountResponse{View: "count", TraceID: traceID, SpanCount: count}, nil
}

func (store *oceanBaseStore) getTraceDetail(ctx context.Context, orgID, traceID string, params nativeListParams) (nativeTraceDetailResponse, error) {
	if strings.TrimSpace(traceID) == "" || len(traceID) > 255 {
		return nativeTraceDetailResponse{}, fmt.Errorf("invalid traceID")
	}
	params.TraceID = traceID
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeTraceDetailResponse{}, err
	}
	var projection string
	source := store.tracesTable()
	if params.TraceOutline {
		source += " AS trace_span" + nativeOutlineResource.join + nativeOutlineAttribute.join
		maxRows := min(maxTraceOutlineSpans, store.cfg.MaxLimit)
		query := fmt.Sprintf("SELECT %s\n\tFROM %s WHERE %s ORDER BY timestamp ASC LIMIT %d", nativeTraceOutlineProjection, source, where, maxRows+1)
		return store.readTraceOutline(ctx, traceID, query, args, maxRows)
	}
	guarded := params.TracePreview || params.BoundedContent
	if guarded {
		maxSpans, maxBytes := maxTracePreviewSpans, maxTracePreviewSourceBytes
		if params.BoundedContent {
			maxSpans, maxBytes = min(maxTraceContentSpans, store.cfg.MaxLimit), maxTraceContentSourceBytes
		}
		// Check the whole scoped trace and fetch its bodies in one database
		// snapshot. An over-budget trace never returns a body from storage.
		gate := "SELECT COUNT(*) AS preview_count, SUM(" + nativeSpanSourceBytesSQL() +
			") AS preview_bytes FROM " + source + " WHERE " + where
		// Resolve the row SCN against the physical table inside the join.
		versioned := "(SELECT trace_span.*, " + nativeSpanRevision + " FROM " + source + " AS trace_span) versioned_spans"
		source = "(" + gate + ") preview_gate JOIN " + versioned +
			fmt.Sprintf(" ON preview_count <= %d AND preview_bytes <= %d AND (", maxSpans, maxBytes) + where + ")"
		args = append(args, args...)
		where = "1=1"
		projection = store.pilotStatusProjection("versioned_spans") + ", preview_count, source_row_revision"
	} else {
		// An exact content search derives its locator from this detail. The
		// drawer must be able to reject it after an in-place Span update.
		source += " AS trace_span"
		projection = store.pilotStatusProjection("trace_span") + ", " + nativeSpanRevision
	}
	query := `SELECT ` + projection + `
	FROM ` + source + ` WHERE ` + where + ` ORDER BY timestamp ASC`
	decoder := decodeNativeJSON
	if store.scheduledSQL && !params.TracePreview {
		decoder = decodeLargeNativeJSON
	}
	rows, err := store.queryRowsUsing(ctx, decoder, query, args...)
	if err != nil {
		return nativeTraceDetailResponse{}, err
	}
	if len(rows) == 0 {
		if guarded {
			// The guard filters both missing and over-budget traces. Distinguish
			// them with a scoped scalar; do not retry the body query.
			count, err := store.getTraceSpanCount(ctx, orgID, traceID, params)
			if err != nil {
				return nativeTraceDetailResponse{}, err
			}
			if count.SpanCount > 0 {
				return nativeTraceDetailResponse{}, errTraceWindowPayloadBudget
			}
		}
		return nativeTraceDetailResponse{}, errNotFound
	}
	if guarded {
		count, err := firstInt(rows, "preview_count")
		if err != nil {
			return nativeTraceDetailResponse{}, err
		}
		if count != int64(len(rows)) {
			return nativeTraceDetailResponse{}, errTraceWindowPayloadBudget
		}
	}
	result := nativeTraceDetailResponse{TraceID: traceID, Spans: rows}
	if params.TracePreview {
		result.View = "preview"
	}
	for _, row := range rows {
		delete(row, "preview_count")
		normalizeTraceDetailSpan(row, &result)
	}
	return result, nil
}

func normalizeTraceDetailSpan(row map[string]any, result *nativeTraceDetailResponse) {
	if result.SessionID == nil && row["session_id"] != nil && fmt.Sprint(row["session_id"]) != "" {
		result.SessionID = row["session_id"]
	}
	if resource, ok := row["resource_attributes"]; ok {
		row["resource"] = resource
	}
	normalizeNativeSpan(row)
}

func (store *oceanBaseStore) readTraceOutline(ctx context.Context, traceID, query string, args []any, maxRows int) (nativeTraceDetailResponse, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rows, err := store.telemetryStore.QueryContext(ctx, query, args...)
	if err != nil {
		return nativeTraceDetailResponse{}, err
	}
	defer rows.Close()

	result := nativeTraceDetailResponse{TraceID: traceID, View: "outline", FullPreviewAvailable: true}
	var outlineBytes int
	var previewBytes int64
	err = querier.WalkRawRows(rows, func(raw *qbtypes.RawRow) error {
		if len(result.Spans) >= maxRows {
			return errTraceWindowPayloadBudget
		}
		row := raw.Data
		decodeNativeColumns(row)
		size, err := asInt64(row["preview_source_bytes"])
		if len(result.Spans) >= maxTracePreviewSpans || err != nil || size < 0 || size > maxTracePreviewSourceBytes-previewBytes {
			result.FullPreviewAvailable = false
		} else {
			previewBytes += size
		}
		delete(row, "preview_source_bytes")
		if size > sourcePageSpanByteLimit {
			row["contentUnavailableReason"] = "span_payload_limit"
		}
		if row["outline_pricing_evidence"] == nil {
			delete(row, "outline_pricing_evidence")
		}
		// A later explicit null clears an earlier trace update. An oversized
		// update also masks stale values without returning a partial ID or tag.
		keys, _ := row["outline_trace_update_keys"].(string)
		delete(row, "outline_trace_update_keys")
		present := strings.Fields(keys)
		for _, column := range []string{"attributes", "resource_attributes"} {
			attributes, _ := row[column].(map[string]any)
			for key, value := range attributes {
				if value == nil && (column != "attributes" || !slices.Contains(present, key)) {
					delete(attributes, key)
				}
			}
		}
		normalizeTraceDetailSpan(row, &result)
		encodedBytes, err := encodedSpanBytes(row)
		if err != nil {
			return err
		}
		if encodedBytes > maxTraceOutlineBytes-outlineBytes {
			return errTraceWindowPayloadBudget
		}
		outlineBytes += encodedBytes
		result.Spans = append(result.Spans, row)
		return nil
	})
	if err != nil {
		// Stop the database cursor before Close can drain the remaining rows.
		cancel()
		// The OceanBase driver enforces its own configured row limit in
		// Next(), before the consumer sees the overflow row.
		if len(result.Spans) == store.cfg.MaxLimit && errors.Ast(err, errors.TypeInvalidInput) {
			return nativeTraceDetailResponse{}, errTraceWindowPayloadBudget
		}
		return nativeTraceDetailResponse{}, err
	}
	if len(result.Spans) == 0 {
		return nativeTraceDetailResponse{}, errNotFound
	}
	return result, nil
}

func (store *oceanBaseStore) listSessions(ctx context.Context, orgID string, params nativeListParams) (nativeSessionListResponse, error) {
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeSessionListResponse{}, err
	}
	where += " AND session_id IS NOT NULL AND session_id != ''"
	countQuery := "SELECT COUNT(DISTINCT session_id) AS total_items FROM " + store.tracesTable() + " WHERE " + where
	countRows, err := store.queryRows(ctx, countQuery, args...)
	if err != nil {
		return nativeSessionListResponse{}, err
	}
	total, err := firstInt(countRows, "total_items")
	if err != nil {
		return nativeSessionListResponse{}, err
	}
	offset := (params.Page - 1) * params.Limit
	query := `SELECT
	session_id,
	MIN(start_time_unix_nano) AS start_time_unix_nano,
	MAX(end_time_unix_nano) AS end_time_unix_nano,
	COUNT(DISTINCT trace_id) AS trace_count,
	COUNT(*) AS span_count,
	MAX(user_id) AS user_id,
	MAX(space_id) AS space_id,
	MAX(agent_product) AS agent_product,
	MAX(` + traceEnvSQL() + `) AS environment,
	MAX(` + traceSceneSQL() + `) AS scene,
	MAX(` + traceUsernameSQL() + `) AS username,
		` + inputTokenSumSQL() + ` AS input_tokens,
		` + outputTokenSumSQL() + ` AS output_tokens,
		` + totalTokenSumSQL() + ` AS total_tokens
	FROM ` + store.tracesTable() + ` WHERE ` + where + `
	GROUP BY session_id ORDER BY ` + nativeSessionOrderBy(params.OrderBy) + ` LIMIT ? OFFSET ?`
	queryArgs := append(append([]any{}, args...), params.Limit, offset)
	rows, err := store.queryRows(ctx, query, queryArgs...)
	if err != nil {
		return nativeSessionListResponse{}, err
	}
	for _, row := range rows {
		if start, conversionErr := asInt64(row["start_time_unix_nano"]); conversionErr == nil {
			row["created_at"] = time.Unix(0, start).UTC().Format(time.RFC3339Nano)
		}
		if end, conversionErr := asInt64(row["end_time_unix_nano"]); conversionErr == nil {
			row["last_activity"] = time.Unix(0, end).UTC().Format(time.RFC3339Nano)
		}
		normalizeNativeTimestamp(row, "start_time_unix_nano")
		normalizeNativeTimestamp(row, "end_time_unix_nano")
		if scene := strings.TrimSpace(fmt.Sprint(row["scene"])); scene != "" && scene != "<nil>" {
			row["scenes"] = []string{scene}
		} else {
			row["scenes"] = []string{}
		}
	}
	facets, err := store.nativeSessionFacets(ctx, orgID, params)
	if err != nil {
		return nativeSessionListResponse{}, err
	}
	return nativeSessionListResponse{Data: rows, Meta: buildPageMeta(params.Page, params.Limit, int(total)), Facets: facets}, nil
}

func normalizeNativeTimestamp(row map[string]any, key string) {
	nano, err := asInt64(row[key])
	if err != nil || nano <= 0 {
		return
	}
	row[key] = time.Unix(0, nano).UTC().Format(time.RFC3339Nano)
}

func normalizeNativeSpan(row map[string]any) {
	// Standard OTLP scope identity is stored separately from application attrs.
	// Prefer that provenance; retain historical flattened attrs only when absent.
	if name, ok := row["scope_name"].(string); ok && name != "" {
		attributes, ok := row["attributes"].(map[string]any)
		if ok || row["attributes"] == nil {
			if attributes == nil {
				attributes = map[string]any{}
				row["attributes"] = attributes
			}
			attributes["aivision.otlp.scope.name"] = name
			delete(attributes, "aivision.otlp.scope.version")
			if version, ok := row["scope_version"].(string); ok && version != "" {
				attributes["aivision.otlp.scope.version"] = version
			}
		}
	}
	delete(row, "scope_name")
	delete(row, "scope_version")
	normalizeNativeTimestamp(row, "start_time_unix_nano")
	normalizeNativeTimestamp(row, "end_time_unix_nano")

	code, _ := asInt64(row["status_code"])
	statusName := "UNSET"
	switch code {
	case 1:
		statusName = "OK"
	case 2:
		statusName = "ERROR"
	}
	message, _ := row["status_message"].(string)
	row["status"] = map[string]any{
		"code":    statusName,
		"message": message,
	}
	delete(row, "status_code")
	delete(row, "status_message")

	kind := strings.ToLower(strings.TrimSpace(fmt.Sprint(row["kind"])))
	if numeric, ok := map[string]string{
		"unspecified": "0",
		"internal":    "1",
		"server":      "2",
		"client":      "3",
		"producer":    "4",
		"consumer":    "5",
	}[kind]; ok {
		row["kind"] = numeric
	}

	events, ok := row["events"].([]any)
	if !ok {
		return
	}
	for _, event := range events {
		item, ok := event.(map[string]any)
		if !ok {
			continue
		}
		if timestamp, exists := item["timestamp_unix_nano"]; exists {
			if nano, err := asInt64(timestamp); err == nil && nano > 0 {
				item["time_unix_nano"] = time.Unix(0, nano).UTC().Format(time.RFC3339Nano)
			}
			delete(item, "timestamp_unix_nano")
		}
	}
}

func (store *oceanBaseStore) getSessionDetail(ctx context.Context, orgID, sessionID string, params nativeListParams) (nativeSessionDetailResponse, error) {
	if strings.TrimSpace(sessionID) == "" || len(sessionID) > 255 {
		return nativeSessionDetailResponse{}, fmt.Errorf("invalid sessionID")
	}
	params.SessionID = sessionID
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeSessionDetailResponse{}, err
	}
	query := `SELECT trace_id, MIN(start_time_unix_nano) AS start_nano, MAX(end_time_unix_nano) AS end_nano
FROM ` + store.tracesTable() + ` WHERE ` + where + ` GROUP BY trace_id ORDER BY start_nano ASC`
	rows, err := store.queryRows(ctx, query, args...)
	if err != nil {
		return nativeSessionDetailResponse{}, err
	}
	if len(rows) == 0 {
		return nativeSessionDetailResponse{}, errNotFound
	}
	traceIDs := make([]string, 0, len(rows))
	startNano := int64(math.MaxInt64)
	var endNano int64
	for _, row := range rows {
		traceIDs = append(traceIDs, fmt.Sprint(row["trace_id"]))
		if value, conversionErr := asInt64(row["start_nano"]); conversionErr == nil && value < startNano {
			startNano = value
		}
		if value, conversionErr := asInt64(row["end_nano"]); conversionErr == nil && value > endNano {
			endNano = value
		}
	}
	response := nativeSessionDetailResponse{
		SessionID: sessionID, TraceCount: len(traceIDs), TraceIDs: traceIDs,
		TimeRange: map[string]any{"from": time.Unix(0, startNano).UTC().Format(time.RFC3339Nano), "to": time.Unix(0, endNano).UTC().Format(time.RFC3339Nano)},
	}
	if params.IncludeSpans {
		spanParams := params
		spanParams.TraceID = ""
		spanParams.TraceIDs = traceIDs
		spanWhere, spanArgs, spanErr := nativeTraceWhere(orgID, spanParams)
		if spanErr != nil {
			return nativeSessionDetailResponse{}, spanErr
		}
		spanRows, spanErr := store.queryRows(
			ctx,
			"SELECT "+store.pilotStatusProjection(store.tracesTable())+" FROM "+store.tracesTable()+" WHERE "+spanWhere+" ORDER BY timestamp ASC",
			spanArgs...,
		)
		if spanErr != nil {
			return nativeSessionDetailResponse{}, spanErr
		}
		for _, row := range spanRows {
			if resource, ok := row["resource_attributes"]; ok {
				row["resource"] = resource
			}
			normalizeNativeSpan(row)
		}
		response.Spans = spanRows
	}
	return response, nil
}

func (store *oceanBaseStore) dashboardQuery(ctx context.Context, orgID string, request dashboardRequest) (dashboardResponse, error) {
	if err := validateRange(request.From, request.To, store.cfg.MaxQueryRange); err != nil {
		return dashboardResponse{}, err
	}
	whereSQL, args, err := dashboardWhere(orgID, request)
	if err != nil {
		return dashboardResponse{}, err
	}

	response := dashboardResponse{QueryKey: request.QueryKey, Rows: []map[string]any{}, Meta: map[string]any{"from": request.From, "to": request.To}}
	switch request.QueryKey {
	case "codex.dashboard.summary":
		query := codexDashboardSummarySQL(store.logsTable(), whereSQL)
		rows, err := store.queryRows(ctx, query, args...)
		if err != nil {
			return dashboardResponse{}, err
		}
		if err := store.applyPilotActiveTime(ctx, orgID, request, rows); err != nil {
			return dashboardResponse{}, err
		}
		response.Columns = dashboardColumns("input_tokens", "output_tokens", "cache_read_tokens", "cache_creation_tokens", "total_sessions", "request_count", "active_time_ms")
		response.Rows = rows
		return response, nil
	case "codex.overview.event_stream":
		limit := dashboardLimit(request.Params, store.cfg.MaxLimit)
		event := `COALESCE(NULLIF(event_name, ''), NULLIF(` + logTextAttributeSQL("event.name") + `, ''), 'event')`
		tail, queryArgs, err := eventStreamPage(request.Params, event, args, limit)
		if err != nil {
			return dashboardResponse{}, err
		}
		query := codexEventStreamSQL(store.logsTable(), event, whereSQL) + tail
		rows, err := store.queryRows(ctx, query, queryArgs...)
		if err != nil {
			return dashboardResponse{}, err
		}
		response.Columns = mixedDashboardColumns(
			dashboardColumn{Key: "time", Type: "timestamp"},
			dashboardColumn{Key: "event", Type: "string"},
			dashboardColumn{Key: "event_total", Type: "number"},
			dashboardColumn{Key: "cost_ms", Type: "number"},
			dashboardColumn{Key: "model", Type: "string"},
			dashboardColumn{Key: "input_tokens", Type: "number"},
			dashboardColumn{Key: "cache_read_tokens", Type: "number"},
			dashboardColumn{Key: "cache_creation_tokens", Type: "number"},
			dashboardColumn{Key: "output_tokens", Type: "number"},
		)
		response.Rows = rows
		return response, nil
	case "codex.tokens.timeseries":
		stepMS := dashboardStepMS(request.Params, request.To-request.From)
		queryArgs := append([]any{stepMS, stepMS}, args...)
		query := `SELECT
(((timestamp DIV 1000000) DIV ?) * ?) AS time,
` + logTokenSumSQL("input_token_count") + ` AS input_tokens,
` + logTokenSumSQL("output_token_count") + ` AS output_tokens,
` + logTokenSumSQL("cached_token_count") + ` AS cache_read_tokens,
SUM(` + logOptionalNumberAttributeSQL("cache_creation_tokens") + `) AS cache_creation_tokens
FROM ` + store.logsTable() + ` WHERE ` + whereSQL + ` GROUP BY time ORDER BY time ASC`
		rows, err := store.queryRows(ctx, query, queryArgs...)
		if err != nil {
			return dashboardResponse{}, err
		}
		response.Columns = mixedDashboardColumns(
			dashboardColumn{Key: "time", Type: "timestamp"},
			dashboardColumn{Key: "input_tokens", Type: "number"},
			dashboardColumn{Key: "output_tokens", Type: "number"},
			dashboardColumn{Key: "cache_read_tokens", Type: "number"},
			dashboardColumn{Key: "cache_creation_tokens", Type: "number"},
		)
		response.Rows = rows
		return response, nil
	case "codex.overview.token_by_model":
		stepMS := dashboardStepMS(request.Params, request.To-request.From)
		modelSQL := `COALESCE(NULLIF(` + logTextAttributeSQL("model") + `, ''), NULLIF(` + logTextAttributeSQL("gen_ai.request.model") + `, ''), 'unknown')`
		queryArgs := append([]any{stepMS, stepMS}, args...)
		query := `SELECT
(((timestamp DIV 1000000) DIV ?) * ?) AS time,
` + modelSQL + ` AS model,
SUM(` + logNumberAttributeSQL("input_token_count") + ` + ` + logNumberAttributeSQL("output_token_count") + `) AS value
FROM ` + store.logsTable() + ` WHERE ` + whereSQL + ` GROUP BY time, model ORDER BY time ASC, model ASC`
		rows, err := store.queryRows(ctx, query, queryArgs...)
		if err != nil {
			return dashboardResponse{}, err
		}
		response.Columns = mixedDashboardColumns(
			dashboardColumn{Key: "time", Type: "timestamp"},
			dashboardColumn{Key: "model", Type: "string"},
			dashboardColumn{Key: "value", Type: "number"},
		)
		response.Rows = rows
		return response, nil
	case "codex.telemetry.metrics", "telemetry.metrics.timeseries":
		return store.metricDashboard(ctx, orgID, request)
	case "telemetry.traces.timeseries":
		return store.dashboardCountTimeseries(ctx, response, store.tracesTable(), whereSQL, args, request, "COUNT(DISTINCT trace_id)")
	case "telemetry.logs.timeseries":
		return store.dashboardCountTimeseries(ctx, response, store.logsTable(), whereSQL, args, request, "COUNT(*)")
	case "telemetry.tokens.timeseries":
		return store.dashboardCountTimeseries(ctx, response, store.tracesTable(), whereSQL, args, request, totalTokenSumSQL())
	case "telemetry.traces.summary":
		query := `SELECT COUNT(DISTINCT trace_id) AS trace_count,
COUNT(*) AS span_count,
COALESCE(SUM(CASE WHEN status_code = 2 THEN 1 ELSE 0 END), 0) AS error_count,
AVG(duration_nano) / 1000000 AS avg_duration_ms
FROM ` + store.tracesTable() + ` WHERE ` + whereSQL
		rows, err := store.queryRows(ctx, query, args...)
		if err != nil {
			return dashboardResponse{}, err
		}
		response.Columns = dashboardColumns("trace_count", "span_count", "error_count", "avg_duration_ms")
		response.Rows = rows
		return response, nil
	case "telemetry.tokens.summary":
		query := `SELECT ` + inputTokenSumSQL() + ` AS input_tokens,
` + outputTokenSumSQL() + ` AS output_tokens,
` + totalTokenSumSQL() + ` AS total_tokens
FROM ` + store.tracesTable() + ` WHERE ` + whereSQL
		rows, err := store.queryRows(ctx, query, args...)
		if err != nil {
			return dashboardResponse{}, err
		}
		response.Columns = dashboardColumns("input_tokens", "output_tokens", "total_tokens")
		response.Rows = rows
		return response, nil
	default:
		statement, handled, err := buildFrameworkDashboardStatement(store, request, whereSQL, args)
		if err != nil {
			return dashboardResponse{}, err
		}
		if !handled {
			statement, handled, err = buildCodexDashboardStatement(store, request, whereSQL, args)
			if err != nil {
				return dashboardResponse{}, err
			}
		}
		if !handled {
			statement, handled, err = buildTelemetryDashboardStatement(store, request, whereSQL, args)
			if err != nil {
				return dashboardResponse{}, err
			}
		}
		if handled {
			rows, err := store.queryRows(ctx, statement.SQL, statement.Args...)
			if err != nil {
				return dashboardResponse{}, err
			}
			if err := store.applyPilotActiveTime(ctx, orgID, request, rows); err != nil {
				return dashboardResponse{}, err
			}
			response.Columns = statement.Columns
			response.Rows = rows
			return response, nil
		}
		return dashboardResponse{}, fmt.Errorf("unsupported queryKey %q", request.QueryKey)
	}
}

func codexEventStreamSQL(table, event, where string) string {
	return `SELECT
(COUNT(*) OVER ()) AS event_total,
(timestamp DIV 1000000) AS time,
` + event + ` AS event,
` + pilotModelDurationSQL(table, pilotRequestEvents, logOptionalNumberAttributeSQL("duration_ms"), logNumberAttributeSQL("duration_ms")) + ` AS cost_ms,
COALESCE(NULLIF(` + logTextAttributeSQL("model") + `, ''), NULLIF(` + logTextAttributeSQL("gen_ai.request.model") + `, ''), '') AS model,
` + logOptionalNumberAttributeSQL("input_token_count") + ` AS input_tokens,
` + logOptionalNumberAttributeSQL("cached_token_count") + ` AS cache_read_tokens,
` + logOptionalNumberAttributeSQL("cache_creation_tokens") + ` AS cache_creation_tokens,
` + logOptionalNumberAttributeSQL("output_token_count") + ` AS output_tokens
FROM ` + table + ` WHERE ` + where
}

func codexDashboardSummarySQL(table, where string) string {
	return `SELECT
` + logTokenSumSQL("input_token_count") + ` AS input_tokens,
` + logTokenSumSQL("output_token_count") + ` AS output_tokens,
` + logTokenSumSQL("cached_token_count") + ` AS cache_read_tokens,
SUM(` + logOptionalNumberAttributeSQL("cache_creation_tokens") + `) AS cache_creation_tokens,
COUNT(DISTINCT COALESCE(NULLIF(session_id, ''), NULLIF(` + logTextAttributeSQL("conversation.id") + `, ''))) AS total_sessions,
COALESCE(SUM(CASE WHEN ` + codexAPIRequestSQL() + ` THEN 1 ELSE 0 END), 0) AS request_count,
SUM(` + logNumberAttributeSQL("duration_ms") + `) AS active_time_ms, ` + pilotDashboardCoverageSQL() + `
FROM ` + table + ` WHERE ` + where
}

func dashboardWhere(orgID string, request dashboardRequest) (string, []any, error) {
	spaceID := strings.TrimSpace(request.SpaceID)
	if spaceID == "" || len(spaceID) > 255 {
		return "", nil, fmt.Errorf("invalid space_id")
	}
	where := []string{"org_id = ?", "timestamp >= ?", "timestamp < ?"}
	args := []any{orgID, request.From * int64(time.Millisecond), request.To * int64(time.Millisecond)}
	where = append(where, "space_id = ?")
	args = append(args, spaceID)
	if request.User != "" {
		where = append(where, "user_id = ?")
		args = append(args, request.User)
	}
	if request.AgentProduct != "" {
		where = append(where, "agent_product = ?")
		args = append(args, request.AgentProduct)
	}
	return strings.Join(where, " AND "), args, nil
}

func (store *oceanBaseStore) dashboardCountTimeseries(ctx context.Context, response dashboardResponse, table, where string, args []any, request dashboardRequest, aggregate string) (dashboardResponse, error) {
	stepMS := dashboardStepMS(request.Params, request.To-request.From)
	queryArgs := append([]any{stepMS, stepMS}, args...)
	query := "SELECT (((timestamp DIV 1000000) DIV ?) * ?) AS time, " + aggregate + " AS value FROM " + table + " WHERE " + where + " GROUP BY time ORDER BY time ASC"
	rows, err := store.queryRows(ctx, query, queryArgs...)
	if err != nil {
		return dashboardResponse{}, err
	}
	response.Columns = metricDashboardColumns()
	response.Rows = rows
	return response, nil
}

func nativeTraceWhere(orgID string, params nativeListParams) (string, []any, error) {
	return nativeTraceWhereExcluding(orgID, params, "")
}

func nativeTraceWhereExcluding(orgID string, params nativeListParams, excludedDimension string) (string, []any, error) {
	if err := validateRange(params.From, params.To, 31*24*time.Hour); err != nil {
		return "", nil, err
	}
	return nativeTraceScope(orgID, params, excludedDimension, true)
}

func nativeTraceScope(orgID string, params nativeListParams, excludedDimension string, bounded bool) (string, []any, error) {
	if strings.TrimSpace(params.SpaceID) == "" {
		return "", nil, fmt.Errorf("space_id is required")
	}
	for name, value := range map[string]string{
		"user": params.User, "space_id": params.SpaceID, "agent_product": params.AgentProduct,
		"trace_id": params.TraceID, "session_id": params.SessionID,
	} {
		if len(value) > 255 {
			return "", nil, fmt.Errorf("invalid %s", name)
		}
	}
	where := []string{"org_id = ?"}
	args := []any{orgID}
	if bounded {
		where = append(where, "timestamp >= ?", "timestamp < ?")
		args = append(args, params.From*int64(time.Millisecond), params.To*int64(time.Millisecond))
	}
	appendEqual := func(column, value string) {
		if value == "" {
			return
		}
		where = append(where, column+" = ?")
		args = append(args, value)
	}
	appendEqual("user_id", params.User)
	appendEqual("space_id", params.SpaceID)
	appendEqual("agent_product", params.AgentProduct)
	appendEqual("trace_id", params.TraceID)
	appendEqual("session_id", params.SessionID)

	for _, pair := range []struct {
		column string
		values []string
	}{
		{"trace_id", params.TraceIDs},
		{"session_id", params.SessionIDs},
		{"span_id", params.SpanIDs},
	} {
		clause, values, err := nativeStringListClause(pair.column, pair.values)
		if err != nil {
			return "", nil, err
		}
		if clause != "" {
			where = append(where, clause)
			args = append(args, values...)
		}
	}

	if len(params.Filters) > 100 {
		return "", nil, fmt.Errorf("filters supports at most 100 items")
	}
	for index, filter := range params.Filters {
		if nativeFilterDimension(filter.Field) == excludedDimension {
			continue
		}
		clause, values, err := compileNativeFilter(filter)
		if err != nil {
			return "", nil, fmt.Errorf("filter %d: %w", index, err)
		}
		where = append(where, clause)
		args = append(args, values...)
	}

	for _, direct := range []struct {
		dimension  string
		expression string
		value      string
	}{
		{"env", traceEnvSQL(), params.Env},
		{"scene", traceSceneSQL(), params.Scene},
		{"username", traceUsernameSQL(), params.Username},
	} {
		if direct.dimension == excludedDimension || strings.TrimSpace(direct.value) == "" {
			continue
		}
		where = append(where, direct.expression+" = ?")
		args = append(args, strings.TrimSpace(direct.value))
	}
	if excludedDimension != "tags" && len(params.Tags) > 0 {
		clause, values, err := nativeTagsClause(params.Tags)
		if err != nil {
			return "", nil, err
		}
		where = append(where, clause)
		args = append(args, values...)
	}

	keyword := strings.TrimSpace(params.Keyword)
	searchType := strings.TrimSpace(params.SearchType)
	if keyword != "" {
		if len(keyword) > 4096 {
			return "", nil, fmt.Errorf("keyword is too long")
		}
		switch searchType {
		case "", "traceId", "trace_id":
			where = append(where, "trace_id = ?")
			args = append(args, keyword)
		case "input":
			where = append(where, traceInputSQL()+" LIKE ?")
			args = append(args, "%"+keyword+"%")
		case "output":
			where = append(where, traceOutputSQL()+" LIKE ?")
			args = append(args, "%"+keyword+"%")
		default:
			return "", nil, fmt.Errorf("unsupported searchType %q", searchType)
		}
	}
	if fuzzy := strings.TrimSpace(params.InputKeyword); fuzzy != "" {
		if len(fuzzy) > 4096 {
			return "", nil, fmt.Errorf("input_keyword is too long")
		}
		where = append(where, "("+traceInputSQL()+" LIKE ? OR "+traceOutputSQL()+" LIKE ?)")
		args = append(args, "%"+fuzzy+"%", "%"+fuzzy+"%")
	}
	return strings.Join(where, " AND "), args, nil
}

func nativeStringListClause(column string, rawValues []string) (string, []any, error) {
	values := uniqueNativeIDs(rawValues)
	if len(values) == 0 {
		return "", nil, nil
	}
	if len(values) > 200 {
		return "", nil, fmt.Errorf("%s list supports at most 200 items", column)
	}
	args := make([]any, 0, len(values))
	for _, value := range values {
		if len(value) > 255 {
			return "", nil, fmt.Errorf("invalid %s", column)
		}
		args = append(args, value)
	}
	return column + " IN (" + placeholders(len(args)) + ")", args, nil
}

func uniqueNativeIDs(values []string) []string {
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		value := strings.TrimSpace(raw)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func placeholders(count int) string {
	return strings.TrimSuffix(strings.Repeat("?,", count), ",")
}

func compileNativeFilter(filter nativeFilter) (string, []any, error) {
	field := strings.TrimSpace(filter.Field)
	expression, ok := nativeFilterExpression(field)
	if !ok {
		return "", nil, fmt.Errorf("unsupported field %q", field)
	}
	op := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(filter.Op), "_", " "))
	if op == "" || op == "EQ" {
		op = "="
	}
	if nativeFilterDimension(field) == "tags" {
		switch op {
		case "=", "IN":
			return nativeTagsClause(nativeFilterStrings(filter.Value))
		default:
			return "", nil, fmt.Errorf("unsupported tags operator %q", filter.Op)
		}
	}
	switch op {
	case "IN", "NOT IN":
		values := nativeFilterValues(filter.Value)
		if len(values) == 0 || len(values) > 200 {
			return "", nil, fmt.Errorf("%s requires 1 to 200 values", op)
		}
		return expression + " " + op + " (" + placeholders(len(values)) + ")", values, nil
	case "=", "!=", ">=", "<=", ">", "<":
		if isNativeListValue(filter.Value) {
			return "", nil, fmt.Errorf("%s requires a scalar value", op)
		}
		return expression + " " + op + " ?", []any{filter.Value}, nil
	case "LIKE", "CONTAINS":
		value, ok := filter.Value.(string)
		if !ok || strings.TrimSpace(value) == "" {
			return "", nil, fmt.Errorf("%s requires a non-empty string", op)
		}
		return expression + " LIKE ?", []any{"%" + value + "%"}, nil
	case "IS NULL", "IS NOT NULL":
		return expression + " " + op, nil, nil
	default:
		return "", nil, fmt.Errorf("unsupported operator %q", filter.Op)
	}
}

func nativeFilterExpression(field string) (string, bool) {
	expressions := map[string]string{
		"trace_id": "trace_id", "span_id": "span_id", "session_id": "session_id",
		"attributes.gen_ai.conversation.id": "session_id",
		"name":                              "span_name", "status_code": "status_code", "agent_product": "agent_product",
		"attributes.ant.username": traceUsernameSQL(), "username": traceUsernameSQL(),
		"resource.attributes.ant.agent.env": traceEnvSQL(), "env": traceEnvSQL(),
		"resource.attributes.ant.agent.scene": traceSceneSQL(), "scene": traceSceneSQL(),
		"attributes.langfuse.trace.tags": traceTagsSQL(), "tags": traceTagsSQL(),
		"attributes.gen_ai.request.model": traceModelSQL(), "model": traceModelSQL(),
		"resource.attributes.aivision.agent.id":      traceResourceTextSQL("aivision.agent.id"),
		"resource.attributes.aivision.agent.product": traceResourceTextSQL("aivision.agent.product"),
		"start_time_unix_nano":                       "start_time_unix_nano", "end_time_unix_nano": "end_time_unix_nano",
	}
	expression, ok := expressions[field]
	return expression, ok
}

func nativeFilterDimension(field string) string {
	switch field {
	case "resource.attributes.ant.agent.env", "env":
		return "env"
	case "resource.attributes.ant.agent.scene", "scene":
		return "scene"
	case "attributes.ant.username", "username":
		return "username"
	case "attributes.langfuse.trace.tags", "tags":
		return "tags"
	case "resource.attributes.aivision.agent.id":
		return "agent_id"
	case "resource.attributes.aivision.agent.product":
		return "agent_product_id"
	default:
		return ""
	}
}

func nativeFilterValues(value any) []any {
	switch typed := value.(type) {
	case []any:
		return typed
	case []string:
		result := make([]any, len(typed))
		for index := range typed {
			result[index] = typed[index]
		}
		return result
	default:
		return nil
	}
}

func nativeFilterStrings(value any) []string {
	values := nativeFilterValues(value)
	if values == nil {
		values = []any{value}
	}
	result := make([]string, 0, len(values))
	for _, item := range values {
		if text := strings.TrimSpace(fmt.Sprint(item)); text != "" && text != "<nil>" {
			result = append(result, text)
		}
	}
	return result
}

func isNativeListValue(value any) bool {
	switch value.(type) {
	case []any, []string:
		return true
	default:
		return false
	}
}

func nativeTagsClause(rawTags []string) (string, []any, error) {
	tags := uniqueNativeIDs(rawTags)
	if len(tags) == 0 || len(tags) > 100 {
		return "", nil, fmt.Errorf("tags requires 1 to 100 values")
	}
	clauses := make([]string, 0, len(tags))
	args := make([]any, 0, len(tags))
	for _, tag := range tags {
		if len(tag) > 255 {
			return "", nil, fmt.Errorf("invalid tag")
		}
		// Tags are stored as a JSON array string. Match a quoted array item and
		// escape LIKE metacharacters so a user-supplied tag stays an exact value.
		escaped := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(tag)
		clauses = append(clauses, traceTagsSQL()+` LIKE ? ESCAPE '\\'`)
		args = append(args, `%"`+escaped+`"%`)
	}
	return "(" + strings.Join(clauses, " OR ") + ")", args, nil
}

func nativeTraceOrderBy(raw string) string {
	field, direction := parseNativeOrder(raw, "start_time_unix_nano", "DESC")
	allowed := map[string]string{
		"timestamp": "start_time_unix_nano", "period": "start_time_unix_nano",
		"start_time_unix_nano": "start_time_unix_nano", "end_time_unix_nano": "end_time_unix_nano",
		"name": "name", "trace_id": "trace_id", "status_code": "status_code",
	}
	if mapped, ok := allowed[field]; ok {
		return mapped + " " + direction
	}
	return "start_time_unix_nano DESC"
}

func nativeSessionOrderBy(raw string) string {
	field, direction := parseNativeOrder(raw, "end_time_unix_nano", "DESC")
	allowed := map[string]string{
		"last_activity": "end_time_unix_nano", "end_time_unix_nano": "end_time_unix_nano",
		"created_at": "start_time_unix_nano", "start_time_unix_nano": "start_time_unix_nano",
		"session_id": "session_id", "trace_count": "trace_count",
	}
	if mapped, ok := allowed[field]; ok {
		return mapped + " " + direction
	}
	return "end_time_unix_nano DESC"
}

func parseNativeOrder(raw, defaultField, defaultDirection string) (string, string) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return defaultField, defaultDirection
	}
	parts := strings.Split(value, ".")
	direction := defaultDirection
	if len(parts) > 1 {
		candidate := strings.ToUpper(parts[len(parts)-1])
		if candidate == "ASC" || candidate == "DESC" {
			direction = candidate
			parts = parts[:len(parts)-1]
		}
	}
	return strings.Join(parts, "."), direction
}

func quoteIdentifier(value string) string {
	return "`" + strings.ReplaceAll(value, "`", "``") + "`"
}

func rootPreferredSQL(expression string) string {
	return "COALESCE(MAX(CASE WHEN parent_span_id IS NULL OR parent_span_id = '' THEN NULLIF(" + expression + ", '') END), MAX(NULLIF(" + expression + ", '')))"
}

func traceAttributeTextSQL(key string) string {
	return `JSON_UNQUOTE(JSON_EXTRACT(attributes, '$."` + key + `"'))`
}

func traceResourceTextSQL(key string) string {
	return `JSON_UNQUOTE(JSON_EXTRACT(resource_attributes, '$."` + key + `"'))`
}

func traceEnvSQL() string {
	return "COALESCE(NULLIF(" + traceResourceTextSQL("ant.agent.env") + ", ''), NULLIF(" + traceResourceTextSQL("deployment.environment") + ", ''), NULLIF(" + traceAttributeTextSQL("ant.agent.env") + ", ''))"
}

func traceSceneSQL() string {
	return "COALESCE(NULLIF(" + traceResourceTextSQL("ant.agent.scene") + ", ''), NULLIF(" + traceAttributeTextSQL("ant.scene") + ", ''), NULLIF(" + traceAttributeTextSQL("scene") + ", ''))"
}

func traceUsernameSQL() string {
	return "COALESCE(NULLIF(user_id, ''), NULLIF(" + traceAttributeTextSQL("ant.username") + ", ''), NULLIF(" + traceAttributeTextSQL("user.id") + ", ''))"
}

func traceTagsSQL() string {
	return traceAttributeTextSQL("langfuse.trace.tags")
}

func traceModelSQL() string {
	return "COALESCE(NULLIF(" + traceAttributeTextSQL("gen_ai.request.model") + ", ''), NULLIF(" + traceAttributeTextSQL("gen_ai.response.model") + ", ''))"
}

func traceInputSQL() string {
	return "COALESCE(NULLIF(" + traceAttributeTextSQL("gen_ai.input.messages") + ", ''), NULLIF(" + traceAttributeTextSQL("langfuse.observation.input") + ", ''), NULLIF(" + traceAttributeTextSQL("input") + ", ''), '')"
}

func traceOutputSQL() string {
	return "COALESCE(NULLIF(" + traceAttributeTextSQL("gen_ai.output.messages") + ", ''), NULLIF(" + traceAttributeTextSQL("langfuse.observation.output") + ", ''), NULLIF(" + traceAttributeTextSQL("output") + ", ''), '')"
}

func traceToolNameSQL() string {
	return "COALESCE(NULLIF(" + traceAttributeTextSQL("gen_ai.tool.call.name") + ", ''), NULLIF(" + traceAttributeTextSQL("gen_ai.tool.name") + ", ''), NULLIF(" + traceAttributeTextSQL("tool_name") + ", ''), NULLIF(" + traceAttributeTextSQL("agentic.tool.name") + ", ''), '')"
}

func mcpToolRawNameSQL() string {
	return "COALESCE(NULLIF(" + traceAttributeTextSQL("agentic.tool.raw_name") + ", ''), NULLIF(" + traceAttributeTextSQL("agentic.tool.name") + ", ''))"
}

func mcpServerIDSQL() string {
	return "NULLIF(SUBSTRING_INDEX(SUBSTRING_INDEX(" + mcpToolRawNameSQL() + ", '__', 2), '__', -1), '')"
}

func mcpToolNameSQL() string {
	return "NULLIF(SUBSTRING_INDEX(" + mcpToolRawNameSQL() + ", '__', -1), '')"
}

func mcpToolPredicateSQL() string {
	return "(" +
		traceAttributeTextSQL("agentic.tool.type") + " = 'mcp' OR " +
		"POSITION('mcp__' IN " + mcpToolRawNameSQL() + ") = 1)"
}

// skillSpanPredicateSQL broadly recalls candidate skill spans; the Python
// side re-judges them with the mirrored resolver (reader gate, writer
// exclusions), so false positives here are cheap and false negatives are
// not. Native reports match the authoritative attribute; derived shapes
// surface through any of the argument payload keys naming a SKILL.md path.
func skillSpanPredicateSQL() string {
	// Extract the argument candidates together instead of reparsing the same
	// potentially large attribute document for each supported argument key.
	return "(" +
		traceAttributeTextSQL("agentic.tool.type") + " = 'skill' OR " +
		"COALESCE(" + traceAttributeTextSQL("agentic.skill.name") + ", '') != '' OR " +
		"(" + namedSkillLoadSQL() + ") OR " +
		skillReadCandidateSQL("attributes") + ")"
}

func skillReadCandidateSQL(column string) string {
	return `POSITION('SKILL.md' IN JSON_EXTRACT(` + column + `, '$."agentic.tool.call.arguments"', '$."gen_ai.tool.call.arguments"', '$."gen_ai.tool.call.input"')) > 0`
}

func namedSkillLoadSQL() string {
	skillName := `JSON_EXTRACT(attributes, '$."gen_ai.skill.name"')`
	return "BINARY " + traceAttributeTextSQL("gen_ai.operation.name") + " = 'execute_tool' AND BINARY " +
		traceAttributeTextSQL("gen_ai.tool.name") + " = 'load_skill' AND " +
		"JSON_TYPE(" + skillName + ") = 'STRING' AND TRIM(JSON_UNQUOTE(" + skillName + ")) != ''"
}

func (store *oceanBaseStore) listTraceFacets(ctx context.Context, orgID string, params nativeListParams) (nativeFacets, error) {
	return store.nativeFacets(ctx, orgID, params, "trace_id", true)
}

func (store *oceanBaseStore) nativeSessionFacets(ctx context.Context, orgID string, params nativeListParams) (nativeFacets, error) {
	return store.nativeFacets(ctx, orgID, params, "session_id", false)
}

func (store *oceanBaseStore) nativeFacets(ctx context.Context, orgID string, params nativeListParams, entityColumn string, includeTags bool) (nativeFacets, error) {
	result := nativeFacets{}
	for _, dimension := range []struct {
		name       string
		expression string
	}{
		{"env", traceEnvSQL()},
		{"username", traceUsernameSQL()},
		{"scene", traceSceneSQL()},
	} {
		where, args, err := nativeTraceWhereExcluding(orgID, params, dimension.name)
		if err != nil {
			return nil, err
		}
		if entityColumn == "session_id" {
			where += " AND session_id IS NOT NULL AND session_id != ''"
		}
		query := "SELECT " + dimension.expression + " AS value, COUNT(DISTINCT " + entityColumn + ") AS count FROM " + store.tracesTable() + " WHERE " + where + " AND " + dimension.expression + " IS NOT NULL AND " + dimension.expression + " != '' GROUP BY value ORDER BY count DESC LIMIT 100"
		rows, err := store.queryRows(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		values := make([]nativeFacetValue, 0, len(rows))
		for _, row := range rows {
			count, conversionErr := asInt64(row["count"])
			if conversionErr != nil {
				return nil, conversionErr
			}
			values = append(values, nativeFacetValue{Value: row["value"], Count: int(count)})
		}
		result[dimension.name] = values
	}
	if includeTags {
		tags, err := store.nativeTagFacets(ctx, orgID, params)
		if err != nil {
			return nil, err
		}
		result["tags"] = tags
	}
	return result, nil
}

func (store *oceanBaseStore) nativeTagFacets(ctx context.Context, orgID string, params nativeListParams) ([]nativeFacetValue, error) {
	where, args, err := nativeTraceWhereExcluding(orgID, params, "tags")
	if err != nil {
		return nil, err
	}
	query := "SELECT trace_id, " + rootPreferredSQL(traceTagsSQL()) + " AS raw_tags FROM " + store.tracesTable() + " WHERE " + where + " GROUP BY trace_id LIMIT ?"
	args = append(args, 5000)
	rows, err := store.queryRows(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	for _, row := range rows {
		for _, tag := range decodeNativeTags(row["raw_tags"]) {
			counts[tag]++
		}
	}
	type tagCount struct {
		tag   string
		count int
	}
	sorted := make([]tagCount, 0, len(counts))
	for tag, count := range counts {
		sorted = append(sorted, tagCount{tag: tag, count: count})
	}
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].count == sorted[j].count {
			return sorted[i].tag < sorted[j].tag
		}
		return sorted[i].count > sorted[j].count
	})
	if len(sorted) > 100 {
		sorted = sorted[:100]
	}
	result := make([]nativeFacetValue, 0, len(sorted))
	for _, item := range sorted {
		result = append(result, nativeFacetValue{Value: item.tag, Count: item.count})
	}
	return result, nil
}

func decodeNativeTags(value any) []string {
	var raw []any
	switch typed := value.(type) {
	case []any:
		raw = typed
	case []string:
		result := make([]string, 0, len(typed))
		for _, tag := range typed {
			if tag = strings.TrimSpace(tag); tag != "" {
				result = append(result, tag)
			}
		}
		return result
	case string:
		text := strings.TrimSpace(typed)
		if text == "" {
			return nil
		}
		if json.Unmarshal([]byte(text), &raw) != nil {
			return []string{text}
		}
	default:
		return nil
	}
	result := make([]string, 0, len(raw))
	for _, item := range raw {
		if text := strings.TrimSpace(fmt.Sprint(item)); text != "" && text != "<nil>" {
			result = append(result, text)
		}
	}
	return result
}

func (store *oceanBaseStore) getTraceIOBatch(ctx context.Context, orgID string, params nativeListParams) (nativeIOBatchResponse, error) {
	ids := uniqueNativeIDs(params.TraceIDs)
	params.TraceIDs = ids
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeIOBatchResponse{}, err
	}
	rows, err := store.queryRows(ctx, "SELECT trace_id, attributes FROM "+store.tracesTable()+" WHERE "+where+" ORDER BY trace_id ASC, timestamp ASC", args...)
	if err != nil {
		return nativeIOBatchResponse{}, err
	}
	items := make(map[string]*nativeIOItem, len(ids))
	for _, id := range ids {
		items[id] = &nativeIOItem{ID: id}
	}
	for _, row := range rows {
		id := fmt.Sprint(row["trace_id"])
		item := items[id]
		if item == nil {
			continue
		}
		if item.Input == nil {
			item.Input = nativeAttributeValue(row["attributes"], "gen_ai.input.messages", "langfuse.observation.input", "input")
		}
		if output := nativeAttributeValue(row["attributes"], "gen_ai.output.messages", "langfuse.observation.output", "output"); output != nil {
			item.Output = output
		}
	}
	result := make([]nativeIOItem, 0, len(ids))
	for _, id := range ids {
		result = append(result, *items[id])
	}
	return nativeIOBatchResponse{Data: result}, nil
}

func (store *oceanBaseStore) getSessionIOBatch(ctx context.Context, orgID string, params nativeListParams) (nativeIOBatchResponse, error) {
	ids := uniqueNativeIDs(params.SessionIDs)
	params.SessionIDs = ids
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeIOBatchResponse{}, err
	}
	rows, err := store.queryRows(ctx, "SELECT session_id, attributes FROM "+store.tracesTable()+" WHERE "+where+" ORDER BY session_id ASC, timestamp ASC", args...)
	if err != nil {
		return nativeIOBatchResponse{}, err
	}
	items := make(map[string]*nativeIOItem, len(ids))
	for _, id := range ids {
		items[id] = &nativeIOItem{ID: id}
	}
	for _, row := range rows {
		id := fmt.Sprint(row["session_id"])
		item := items[id]
		if item == nil {
			continue
		}
		if item.Input == nil {
			item.Input = nativeAttributeValue(row["attributes"], "gen_ai.input.messages", "langfuse.observation.input", "input")
		}
		if output := nativeAttributeValue(row["attributes"], "gen_ai.output.messages", "langfuse.observation.output", "output"); output != nil {
			item.Output = output
		}
	}
	result := make([]nativeIOItem, 0, len(ids))
	for _, id := range ids {
		result = append(result, *items[id])
	}
	return nativeIOBatchResponse{Data: result}, nil
}

func nativeAttributeValue(raw any, keys ...string) any {
	attributes, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	for _, key := range keys {
		if value, exists := attributes[key]; exists && value != nil && fmt.Sprint(value) != "" {
			return value
		}
	}
	return nil
}

func (store *oceanBaseStore) getTraceUsageBatch(ctx context.Context, orgID string, params nativeListParams) (nativeUsageBatchResponse, error) {
	return store.nativeUsageBatch(ctx, orgID, params, "trace_id", uniqueNativeIDs(params.TraceIDs))
}

func (store *oceanBaseStore) getSessionUsageBatch(ctx context.Context, orgID string, params nativeListParams) (nativeUsageBatchResponse, error) {
	return store.nativeUsageBatch(ctx, orgID, params, "session_id", uniqueNativeIDs(params.SessionIDs))
}

func (store *oceanBaseStore) nativeUsageBatch(ctx context.Context, orgID string, params nativeListParams, idColumn string, ids []string) (nativeUsageBatchResponse, error) {
	if idColumn == "trace_id" {
		params.TraceIDs = ids
	} else {
		params.SessionIDs = ids
	}
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeUsageBatchResponse{}, err
	}
	query := "SELECT " + idColumn + " AS id, " + inputTokenSumSQL() + " AS input_tokens, " + outputTokenSumSQL() + " AS output_tokens, " + totalTokenSumSQL() + " AS total_tokens FROM " + store.tracesTable() + " WHERE " + where + " GROUP BY " + idColumn
	rows, err := store.queryRows(ctx, query, args...)
	if err != nil {
		return nativeUsageBatchResponse{}, err
	}
	byID := make(map[string]nativeUsageItem, len(ids))
	for _, id := range ids {
		byID[id] = newNativeUsageItem(id, 0, 0, 0)
	}
	for _, row := range rows {
		id := fmt.Sprint(row["id"])
		input, _ := asFloat64(row["input_tokens"])
		output, _ := asFloat64(row["output_tokens"])
		total, _ := asFloat64(row["total_tokens"])
		byID[id] = newNativeUsageItem(id, input, output, total)
	}
	result := make([]nativeUsageItem, 0, len(ids))
	for _, id := range ids {
		result = append(result, byID[id])
	}
	return nativeUsageBatchResponse{Data: result}, nil
}

func newNativeUsageItem(id string, input, output, total float64) nativeUsageItem {
	return nativeUsageItem{
		ID: id, InputTokens: input, OutputTokens: output, TotalTokens: total,
		UsageDetails: map[string]any{"input": input, "output": output, "total": total},
		Usage: map[string]any{
			"input": input, "output": output, "total": total,
			"input_tokens": input, "output_tokens": output, "total_tokens": total,
		},
	}
}

func (store *oceanBaseStore) getSpanBatch(ctx context.Context, orgID string, params nativeListParams) (nativeSpanBatchResponse, error) {
	var lease bodyLease
	defer lease.release()
	return store.readSpanBatch(ctx, orgID, params, &lease)
}

func (store *oceanBaseStore) readSpanBatch(ctx context.Context, orgID string, params nativeListParams, lease *bodyLease) (nativeSpanBatchResponse, error) {
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeSpanBatchResponse{}, err
	}
	var rows []map[string]any
	agent := scopedSpanAgent(params)
	guarded := store.bodyReads != nil && agent != ""
	if guarded {
		rows, err = store.singleSpan(ctx, orgID, agent, params, where, args, lease)
	} else {
		// Bound only the requested spans, in the same snapshot as the read.
		// A large sibling must not block the selected span. Do not silently
		// drop members from a batch that exceeds either source limit.
		projection := store.pilotStatusProjection("trace_span") + ", " + nativeSpanRevision
		size := nativeSpanSourceBytesSQL()
		gate := "SELECT MAX(" + size + ") AS max_bytes, SUM(" + size + ") AS total_bytes FROM " + store.tracesTable() + " WHERE " + where
		query := "SELECT " + projection +
			" FROM (" + gate + ") span_gate JOIN " + store.tracesTable() + " AS trace_span" +
			fmt.Sprintf(" ON max_bytes <= %d AND total_bytes <= %d AND (", sourcePageSpanByteLimit, sourcePageTraceByteLimit) + where + ") ORDER BY timestamp ASC"
		rows, err = store.queryRows(ctx, query, append(args, args...)...)
	}
	if err != nil {
		return nativeSpanBatchResponse{}, err
	}
	// A scoped lookup reports an over-limit row directly. A miss must
	// not be reinterpreted using a weaker count on a different snapshot.
	if !guarded && len(rows) == 0 {
		count, err := store.getTraceSpanCount(ctx, orgID, params.TraceID, params)
		if err != nil {
			return nativeSpanBatchResponse{}, err
		}
		if count.SpanCount > 0 {
			return nativeSpanBatchResponse{}, errTraceWindowPayloadBudget
		}
	}
	for _, row := range rows {
		if resource, ok := row["resource_attributes"]; ok {
			row["resource"] = resource
		}
		normalizeNativeSpan(row)
	}
	return nativeSpanBatchResponse{Spans: rows}, nil
}

func (store *oceanBaseStore) listMcpTools(ctx context.Context, orgID string, params nativeListParams) (nativeMcpToolsResponse, error) {
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeMcpToolsResponse{}, err
	}

	where += " AND (" + mcpToolPredicateSQL() + ")"

	spanPage, err := store.listCandidateSpans(ctx, params, where, args)
	if err != nil {
		return nativeMcpToolsResponse{}, err
	}
	if params.SpansOnly {
		return nativeMcpToolsResponse{
			Data:     []nativeMcpToolSummary{},
			Meta:     buildPageMeta(params.Page, params.Limit, 0),
			Spans:    spanPage.Spans,
			SpanMeta: spanPage.SpanMeta,
		}, nil
	}

	totalRows, err := store.queryRows(
		ctx,
		`SELECT COUNT(*) AS total_items FROM (
SELECT
`+mcpServerIDSQL()+` AS server_id,
`+mcpToolNameSQL()+` AS tool_name
FROM `+store.tracesTable()+` WHERE `+where+`
GROUP BY `+mcpServerIDSQL()+`, `+mcpToolNameSQL()+`
) AS matching_tools`,
		args...,
	)
	if err != nil {
		return nativeMcpToolsResponse{}, err
	}
	total, err := firstInt(totalRows, "total_items")
	if err != nil {
		return nativeMcpToolsResponse{}, err
	}

	offset := (params.Page - 1) * params.Limit
	rows, err := store.queryRows(
		ctx,
		`SELECT
`+mcpServerIDSQL()+` AS server_id,
`+mcpToolNameSQL()+` AS tool_name,
COUNT(*) AS calls,
COUNT(DISTINCT trace_id) AS trace_count,
COALESCE(SUM(CASE WHEN status_code = 2 THEN 1 ELSE 0 END), 0) AS error_count,
COALESCE(AVG(duration_nano) / 1000000, 0) AS avg_duration_ms,
COALESCE(MAX(duration_nano) / 1000000, 0) AS max_duration_ms,
MAX(timestamp) AS last_seen_at
FROM `+store.tracesTable()+` WHERE `+where+`
GROUP BY `+mcpServerIDSQL()+`, `+mcpToolNameSQL()+`
ORDER BY calls DESC, server_id ASC, tool_name ASC
LIMIT ? OFFSET ?`,
		append(args, params.Limit, offset)...,
	)
	if err != nil {
		return nativeMcpToolsResponse{}, err
	}
	data := make([]nativeMcpToolSummary, 0, len(rows))
	for _, row := range rows {
		normalizeNativeTimestamp(row, "last_seen_at")
		calls, err := asInt64(row["calls"])
		if err != nil {
			return nativeMcpToolsResponse{}, err
		}
		traceCount, err := asInt64(row["trace_count"])
		if err != nil {
			return nativeMcpToolsResponse{}, err
		}
		errorCount, err := asInt64(row["error_count"])
		if err != nil {
			return nativeMcpToolsResponse{}, err
		}
		avgDurationMs, err := asFloat64(row["avg_duration_ms"])
		if err != nil {
			return nativeMcpToolsResponse{}, err
		}
		maxDurationMs, err := asFloat64(row["max_duration_ms"])
		if err != nil {
			return nativeMcpToolsResponse{}, err
		}
		summary := nativeMcpToolSummary{
			ServerID:      optionalNativeText(row["server_id"]),
			ToolName:      optionalNativeText(row["tool_name"]),
			Calls:         int(calls),
			TraceCount:    int(traceCount),
			ErrorCount:    int(errorCount),
			AvgDurationMs: avgDurationMs,
			MaxDurationMs: maxDurationMs,
			LastSeenAt:    optionalNativeText(row["last_seen_at"]),
		}
		data = append(data, summary)
	}
	return nativeMcpToolsResponse{
		Data:     data,
		Meta:     buildPageMeta(params.Page, params.Limit, int(total)),
		Spans:    spanPage.Spans,
		SpanMeta: spanPage.SpanMeta,
	}, nil
}

// listSkillSpans returns the window's candidate skill spans for the
// Python-side skill scan — the storage equivalent of the MCP tools span
// page, without the per-server aggregation the skill overview does not
// need (it re-aggregates with the mirrored resolver anyway).
func (store *oceanBaseStore) listSkillSpans(ctx context.Context, orgID string, params nativeListParams) (nativeSkillSpansResponse, error) {
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeSkillSpansResponse{}, err
	}

	where += " AND (" + skillSpanPredicateSQL() + ")"

	scope, scopeArgs, err := nativeTraceScope(orgID, params, "", false)
	if err != nil {
		return nativeSkillSpansResponse{}, err
	}
	owners := `CASE WHEN ` + skillReadCandidateSQL("page.attributes") + ` THEN (
		SELECT CAST(JSON_ARRAYAGG(JSON_OBJECT(
			'gen_ai.operation.name', 'execute_tool', 'gen_ai.tool.name', 'load_skill',
			'gen_ai.skill.name', JSON_EXTRACT(attributes, '$."gen_ai.skill.name"'),
			'agentic.tool.type', JSON_EXTRACT(attributes, '$."agentic.tool.type"'),
			'agentic.tool.name', JSON_EXTRACT(attributes, '$."agentic.tool.name"'),
			'agentic.skill.name', JSON_EXTRACT(attributes, '$."agentic.skill.name"'),
			'agentic.skill.invocation.source', JSON_EXTRACT(attributes, '$."agentic.skill.invocation.source"')
		)) AS CHAR CHARACTER SET utf8mb4)
		FROM ` + store.tracesTable() + ` AS owner WHERE ` + scope + `
		AND owner.trace_id = page.trace_id AND owner.span_id <> page.span_id
		AND (` + namedSkillLoadSQL() + `) AND (
			JSON_CONTAINS(page.links, JSON_OBJECT('trace_id', owner.trace_id, 'span_id', owner.span_id))
			OR JSON_CONTAINS(owner.links, JSON_OBJECT('trace_id', page.trace_id, 'span_id', page.span_id))
			OR JSON_CONTAINS(page.links, JSON_OBJECT('traceId', owner.trace_id, 'spanId', owner.span_id))
			OR JSON_CONTAINS(owner.links, JSON_OBJECT('traceId', page.trace_id, 'spanId', page.span_id))
		)
	) END AS linked_skill_loads`
	response, err := store.candidateSpanPage(ctx, params, where, args, owners, scopeArgs)
	if err != nil {
		return nativeSkillSpansResponse{}, err
	}
	for _, row := range response.Spans {
		raw := row["linked_skill_loads"]
		if raw == nil {
			delete(row, "linked_skill_loads")
			continue
		}
		var loads []map[string]any
		if err := json.Unmarshal([]byte(fmt.Sprint(raw)), &loads); err != nil {
			return nativeSkillSpansResponse{}, errors.WrapInternalf(err, errors.CodeInternal, "invalid linked Skill load evidence")
		}
		row["linked_skill_loads"] = loads
	}
	return response, nil
}

func (store *oceanBaseStore) listCandidateSpans(ctx context.Context, params nativeListParams, where string, args []any) (nativeSkillSpansResponse, error) {
	return store.candidateSpanPage(ctx, params, where, args, "", nil)
}

func (store *oceanBaseStore) candidateSpanPage(ctx context.Context, params nativeListParams, where string, args []any, extra string, extraArgs []any) (nativeSkillSpansResponse, error) {
	spanOffset := (params.Page - 1) * params.Limit
	// Count and page share one storage snapshot and evaluate the JSON predicate
	// once. Only an empty page beyond page one needs a separate count.
	columns := store.pilotStatusProjection(store.tracesTable())
	if extra != "" {
		columns += ", timestamp AS candidate_timestamp"
	}
	pageSQL := "SELECT COUNT(*) OVER () AS candidate_total, " + columns + " FROM " + store.tracesTable() +
		" WHERE " + where + " ORDER BY timestamp DESC, trace_id DESC, span_id DESC LIMIT ? OFFSET ?"
	pageArgs := append(append([]any{}, args...), params.Limit, spanOffset)
	if extra != "" {
		pageSQL = "SELECT page.*, " + extra + " FROM (" + pageSQL + ") AS page ORDER BY page.candidate_timestamp DESC, page.trace_id DESC, page.span_id DESC"
		pageArgs = append(extraArgs, pageArgs...)
	}
	spanRows, err := store.queryRows(ctx, pageSQL, pageArgs...)
	if err != nil {
		return nativeSkillSpansResponse{}, err
	}
	var spanTotal int64
	if len(spanRows) > 0 {
		spanTotal, err = firstInt(spanRows, "candidate_total")
	} else if spanOffset > 0 {
		var counts []map[string]any
		counts, err = store.queryRows(ctx, "SELECT COUNT(*) AS total_items FROM "+store.tracesTable()+" WHERE "+where, args...)
		if err == nil {
			spanTotal, err = firstInt(counts, "total_items")
		}
	}
	if err != nil {
		return nativeSkillSpansResponse{}, err
	}
	for _, row := range spanRows {
		delete(row, "candidate_total")
		delete(row, "candidate_timestamp")
		if resource, ok := row["resource_attributes"]; ok {
			row["resource"] = resource
		}
		normalizeNativeSpan(row)
	}

	return nativeSkillSpansResponse{
		Spans:    spanRows,
		SpanMeta: buildPageMeta(params.Page, params.Limit, int(spanTotal)),
	}, nil
}

func firstInt(rows []map[string]any, key string) (int64, error) {
	if len(rows) == 0 || rows[0][key] == nil {
		return 0, nil
	}
	return asInt64(rows[0][key])
}

func buildPageMeta(page, limit, total int) pageMeta {
	totalPages := 0
	if total > 0 {
		totalPages = (total + limit - 1) / limit
	}
	return pageMeta{Page: page, Limit: limit, TotalItems: total, TotalPages: totalPages}
}

func dashboardStringParam(params map[string]any, key, fallback string) string {
	if value, ok := params[key].(string); ok && strings.TrimSpace(value) != "" {
		return strings.TrimSpace(value)
	}
	return fallback
}

func dashboardAggregation(params map[string]any) (string, error) {
	name := strings.ToLower(dashboardStringParam(params, "aggregation", "sum"))
	switch name {
	case "sum", "avg", "count":
		return name, nil
	default:
		return "", fmt.Errorf("unsupported dashboard aggregation %q", name)
	}
}

func dashboardStepMS(params map[string]any, rangeMS int64) int64 {
	if value, ok := params["step_ms"]; ok {
		if parsed, err := strconv.ParseInt(fmt.Sprint(value), 10, 64); err == nil && parsed > 0 {
			return parsed
		}
	}
	if value, ok := params["step_seconds"]; ok {
		if parsed, err := strconv.ParseInt(fmt.Sprint(value), 10, 64); err == nil && parsed > 0 {
			return parsed * 1000
		}
	}
	step := rangeMS / 200
	if step < 1000 {
		return 1000
	}
	return step
}

func metricDashboardColumns() []dashboardColumn {
	return []dashboardColumn{{Key: "time", Type: "timestamp"}, {Key: "value", Type: "number"}}
}

func dashboardColumns(keys ...string) []dashboardColumn {
	columns := make([]dashboardColumn, 0, len(keys))
	for _, key := range keys {
		columns = append(columns, dashboardColumn{Key: key, Type: "number"})
	}
	return columns
}

func mixedDashboardColumns(columns ...dashboardColumn) []dashboardColumn {
	return columns
}

func dashboardLimit(params map[string]any, maxLimit int) int {
	limit := 200
	if value, ok := params["limit"]; ok {
		if parsed, err := strconv.Atoi(fmt.Sprint(value)); err == nil && parsed > 0 {
			limit = parsed
		}
	}
	if limit > maxLimit {
		return maxLimit
	}
	return limit
}

func logTextAttributeSQL(key string) string {
	return `JSON_UNQUOTE(JSON_EXTRACT(` + ingest.LogQueryAttributesColumn + `, '$."` + key + `"'))`
}

func logNumberAttributeSQL(key string) string {
	return `COALESCE(CAST(NULLIF(` + logTextAttributeSQL(key) + `, '') AS DECIMAL(38,9)), 0)`
}

func logTokenSumSQL(key string) string {
	return "SUM(" + logOptionalNumberAttributeSQL(key) + ")"
}

func (store *oceanBaseStore) tracesTable() string {
	return telemetryTable(store.cfg.TablePrefix, "traces")
}

func (store *oceanBaseStore) logsTable() string {
	return telemetryTable(store.cfg.TablePrefix, "logs")
}

func inputTokenValueSQL() string {
	return `COALESCE(CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(attributes, '$."gen_ai.usage.input_tokens"')), '') AS UNSIGNED), 0)`
}

func outputTokenValueSQL() string {
	return `COALESCE(CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(attributes, '$."gen_ai.usage.output_tokens"')), '') AS UNSIGNED), 0)`
}

func totalTokenValueSQL() string {
	return `COALESCE(CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(attributes, '$."gen_ai.usage.total_tokens"')), '') AS UNSIGNED), ` + inputTokenValueSQL() + ` + ` + outputTokenValueSQL() + `)`
}

func inputTokenSumSQL() string {
	return "SUM(" + inputTokenValueSQL() + ")"
}

func outputTokenSumSQL() string {
	return "SUM(" + outputTokenValueSQL() + ")"
}

func totalTokenSumSQL() string {
	return "SUM(" + totalTokenValueSQL() + ")"
}

// Memory candidates include MCP calls and provider-identified native operations.
// Python verifies semantics and deduplicates layers after a complete bounded scan.
func memoryMcpOwnerPredicateSQL() string {
	toolType := traceAttributeTextSQL("agentic.tool.type")
	spanKind := traceAttributeTextSQL("gen_ai.span.kind")
	rawName := "COALESCE(NULLIF(TRIM(" + traceAttributeTextSQL("agentic.tool.raw_name") + "), ''), NULLIF(TRIM(" + traceAttributeTextSQL("gen_ai.tool.name") + "), ''))"
	// Memory's adapter recognizes these explicit identities when assigning
	// native child ownership. Preserve their spans without changing discovery.
	return "(" + mcpToolPredicateSQL() + " OR LOWER(TRIM(" + toolType + ")) = 'mcp' OR UPPER(TRIM(" + spanKind + ")) = 'MCP' OR POSITION('mcp__' IN " + rawName + ") = 1)"
}

func memorySpanPredicateSQL() string {
	scope := "COALESCE(NULLIF(scope_name, ''), " + traceAttributeTextSQL("aivision.otlp.scope.name") + ")"
	operation := traceAttributeTextSQL("powercontext.operation.name")
	unit := traceAttributeTextSQL("powercontext.operation.unit")
	transport := traceAttributeTextSQL("powercontext.transport")
	service := "(" + operation + " IN ('prepare_context','capture_content_source') AND " + unit + " IN ('dependency','transport','application'))"
	search := "(" + operation + " = 'memory.search' AND " + unit + " = 'stage')"
	// Retain an MCP bridge as ownership context, including SDK-only calls.
	// It is not a native business call and does not widen MCP discovery.
	mcpContext := "(" + scope + " = 'powercontext.server' AND " + unit + " = 'transport' AND " + transport + " = 'mcp')"
	return "(" + memoryMcpOwnerPredicateSQL() + " OR (" + scope + " IN ('powercontext.client','powercontext.server') AND (" + service + " OR " + search + ")) OR " + mcpContext + ")"
}

func (store *oceanBaseStore) listMemorySpans(ctx context.Context, orgID string, params nativeListParams) (nativeSkillSpansResponse, error) {
	where, args, err := nativeTraceWhere(orgID, params)
	if err != nil {
		return nativeSkillSpansResponse{}, err
	}
	where += " AND " + memorySpanPredicateSQL()
	return store.listCandidateSpans(ctx, params, where, args)
}
