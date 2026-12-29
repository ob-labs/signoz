package aivision

// Prepared list queries retain only bounded canonical metadata. Python owns the
// canonical observation/filter semantics; storage owns admission, source CAS,
// durable work leases and pagination over a fully verified query result.
import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/ingest"
)

const traceListPreparedContract = "native-trace-list-prepared-v1"

// Invalidate prepared results that trusted a historical payload's scope
// without comparing it to the projection's typed Agent and space columns.
const traceListPreparedSemantics = "scoped-agent-v3"
const traceListPreparedRowLimit = 64 << 10
const traceListPreparedCacheLimit = 256 << 20
const traceListPreparedCandidateLimit = 50000
const traceListJobLimit = 8
const traceListPreparedBatchLimit = projectionBatchLimit
const traceListPreparedIdleSeconds = 15 * 60
const traceListPreparedLeaseSeconds = 120

type traceListPrepareRequest struct {
	SpaceID           string         `json:"space_id"`
	User              string         `json:"user"`
	AgentProduct      string         `json:"agent_product"`
	AgentUUID         string         `json:"agent_uuid"`
	From              int64          `json:"from"`
	To                int64          `json:"to"`
	ProjectionContext string         `json:"projection_context"`
	QuerySpec         map[string]any `json:"query_spec"`
	// Kept in the stored job and its hash so older readers requiring the
	// full window count cannot reuse a targeted manifest.
	TargetWindow bool `json:"target_window_v1,omitempty"`
	// Separate the opted-in manifest from old clients, without changing the
	// worker's predicate language or accepting worker-supplied directory data.
	AllowDirectoryRows bool `json:"allow_directory_rows,omitempty"`
	// Opt-in changes query identity. Older readers must never receive a
	// partial result or reuse this worker's indeterminate exclusions.
	PartialSummaries bool `json:"partial_summaries,omitempty"`

	// Pagination is a response preference. It never enters the job identity
	// or the stored request, which are shared across pages and facet reads.
	page, limit int
}
type traceListPreparedRow struct {
	TraceID        string              `json:"trace_id"`
	SourceRevision int64               `json:"source_revision"`
	Eligible       bool                `json:"eligible"`
	Matches        bool                `json:"matches"`
	SummaryState   string              `json:"summary_state,omitempty"`
	Row            json.RawMessage     `json:"row,omitempty"`
	Facets         map[string][]string `json:"facets,omitempty"`
	SortKey        string              `json:"sort_key,omitempty"`
}
type traceListPublishRequest struct {
	SpaceID               string                 `json:"space_id"`
	QueryID               string                 `json:"query_id"`
	LeaseToken            string                 `json:"lease_token"`
	MaintenanceGeneration int64                  `json:"maintenance_generation"`
	Rows                  []traceListPreparedRow `json:"rows"`
	Failure               *struct {
		Code           int    `json:"code"`
		Reason         string `json:"reason"`
		TraceID        string `json:"trace_id,omitempty"`
		SourceRevision int64  `json:"source_revision,omitempty"`
	} `json:"failure,omitempty"`
}
type traceListJob struct {
	Request             traceListPrepareRequest
	State, Reason       string
	FailureCode         int
	Generation          int64
	Total, Prepared     int
	Bytes               int64
	Lease               string
	LeaseUntil, Expires int64
}

func validateTraceListPrepare(p traceListPrepareRequest) error {
	if p.SpaceID == "" || len(p.SpaceID) > 255 || len(p.AgentUUID) > 255 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list scope")
	}
	if len(p.User) > 255 || len(p.AgentProduct) > 255 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared physical scope")
	}
	if !projectionContextPattern.MatchString(p.ProjectionContext) || p.From < 0 || p.To <= p.From || p.To > math.MaxInt64/1000000 || p.To-p.From > 31*24*60*60*1000 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list context or time range")
	}
	if p.QuerySpec == nil {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list query_spec")
	}
	if value, present := p.QuerySpec["allow_partial_summaries"]; present {
		if _, ok := value.(bool); !ok {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared summary option")
		}
	}
	if value, present := p.QuerySpec["allow_partial_content"]; present {
		if _, ok := value.(bool); !ok {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared partial content option")
		}
	}
	for _, key := range []string{"page", "limit", "space_id", "user", "agent_uuid", "agent_product", "from", "to", "projection_context"} {
		if _, present := p.QuerySpec[key]; present {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid query_spec duplicate scope or pagination: %s", key)
		}
	}
	raw, err := json.Marshal(p.QuerySpec)
	if err != nil || len(raw) > 64<<10 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list predicate size")
	}
	return nil
}
func traceListQueryID(p traceListPrepareRequest) (string, error) {
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	semantics := traceListPreparedSemantics
	if p.PartialSummaries {
		// Old opt-in jobs could treat a sort or display overflow as an
		// undecidable predicate. Leave ordinary prepared jobs reusable.
		semantics += "/confirmed-matches-v1"
	}
	sum := sha256.Sum256(append([]byte(traceListPreparedContract+"\n"+semantics+"\n"), raw...))
	return hex.EncodeToString(sum[:]), nil
}
func traceListScope(p traceListPrepareRequest) map[string]any {
	return map[string]any{"space_id": p.SpaceID, "user": p.User, "agent_product": p.AgentProduct, "agent_uuid": p.AgentUUID, "from": p.From, "to": p.To, "projection_context": p.ProjectionContext}
}
func traceListEnvelope(id string, j traceListJob) map[string]any {
	r := map[string]any{"supported": true, "contract": traceListPreparedContract, "query_id": id, "state": j.State, "reason": j.Reason, "retryAfterMs": 2000, "scope": traceListScope(j.Request), "query_spec": j.Request.QuerySpec, "progress": map[string]any{"prepared": j.Prepared, "total": j.Total}}
	if j.FailureCode != 0 {
		r["failureCode"] = j.FailureCode
	}
	return r
}
func traceListFailure(id string, j traceListJob, code int, reason string) map[string]any {
	j.State = "failed"
	j.Reason = reason
	j.FailureCode = code
	return traceListEnvelope(id, j)
}

var traceListMetadataKeys = func() map[string]bool {
	keys := strings.Fields("trace_id name userId session_id environment environmentSource start_time_unix_nano end_time_unix_nano duration_ms status_code root_status root_end_time_unix_nano root_error_marked span_count usage coverage costCoverage reportedUsage rootObservationId rootSelectionReason missingParentIds input_tokens output_tokens total_tokens attributes.gen_ai.span.kind attributes.gen_ai.request.model attributes.gen_ai.usage.input_tokens attributes.gen_ai.usage.output_tokens attributes.gen_ai.usage.total_tokens attributes.langfuse.trace.tags resource.attributes.ant.agent.env resource.attributes.ant.agent.scene resource.attributes.aivision.agent.id resource.attributes.aivision.space.id resource.attributes.ant.agent.product attributes.ant.username attributes.gen_ai.tool.call.name attributes.gen_ai.operation.name attributes.gen_ai.provider.name _traceTags _sceneValues _contentComplete ioPreview sourceRevision summaryState _contentUnsearched")
	result := map[string]bool{}
	for _, key := range keys {
		result[key] = true
	}
	return result
}()

// Only one bounded locator per supported topic can accompany a match. Keep
// payloads, file names, URLs and arbitrary nested fields out of the page cache.
func validTraceListSources(value any) bool {
	sources, ok := value.([]any)
	if !ok || len(sources) == 0 || len(sources) > 11 {
		return false
	}
	seen := make(map[string]bool, len(sources))
	for _, item := range sources {
		source, _ := item.(map[string]any)
		topic, _ := source["topic"].(string)
		span, _ := source["spanId"].(string)
		if seen[topic] || len(span) > 16 || !readModelTraceID.MatchString(span) {
			return false
		}
		seen[topic] = true
		for _, field := range []string{"spanStartNs", "sourceRevision"} {
			digits, _ := source[field].(string)
			n, err := strconv.ParseUint(digits, 10, 64)
			if err != nil || len(digits) > 20 || (field == "sourceRevision" && n == 0) {
				return false
			}
		}
		switch topic {
		case "conversation", "mcp", "skill", "memory":
			if len(source) != 4 {
				return false
			}
		case "image", "audio", "video", "pdf", "markdown", "html", "powerpoint":
			if len(source) != 5 || (source["direction"] != "input" && source["direction"] != "output") {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// Only a size-limited display row can retain a match proved on the complete
// source. Publication checks its revision against both the manifest and source.
func validPartialTraceMatch(row map[string]any, revision int64, scope *traceListPrepareRequest) bool {
	proof, confirmed := row["_confirmedMatchRevision"]
	sources, hasSources := row["_matchedContentSources"]
	if !confirmed {
		return !hasSources
	}
	number, _ := proof.(json.Number)
	if n, err := number.Int64(); err != nil || n < 1 || n != revision || row["summaryReason"] != "summary_row_capacity" {
		return false
	}
	if hasSources && !validTraceListSources(sources) {
		return false
	}
	// The first validation pass runs before the job's permission scope is loaded.
	if scope == nil {
		return true
	}
	media, contentQuery := scope.QuerySpec["_allow_sensitive_media"]
	if !hasSources {
		return !contentQuery
	}
	allowMedia, ok := media.(bool)
	if !ok {
		return false
	}
	if !allowMedia {
		for _, item := range sources.([]any) {
			if _, file := item.(map[string]any)["direction"]; file {
				return false
			}
		}
	}
	return true
}

func validatePartialTraceRow(p traceListPreparedRow, scope *traceListPrepareRequest) error {
	if scope != nil && !scope.PartialSummaries || !p.Eligible || len(p.Facets) != 0 || (p.SummaryState != "partial" && p.SummaryState != "unknown") {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary state")
	}
	if !p.Matches {
		if len(p.Row) != 0 || p.SortKey != "" {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "unexpected excluded summary data")
		}
		return nil
	}
	row, err := tracePageJSON(string(p.Row))
	if err != nil || p.SummaryState != "partial" || row["summaryPartial"] != true || row["trace_id"] != p.TraceID {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary")
	}
	reason, _ := row["summaryReason"].(string)
	switch reason {
	case "source_trace_payload_limit", "source_memory_budget", "source_span_capacity", "summary_row_capacity", "sort_key_capacity", "content_inspection_limit":
	default:
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary reason")
	}
	if !validPartialTraceMatch(row, p.SourceRevision, scope) {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary match evidence")
	}
	for key := range row {
		switch key {
		case "trace_id", "name", "start_time_unix_nano", "end_time_unix_nano", "duration_ms", "status_code", "span_count",
			"resource.attributes.aivision.space.id", "resource.attributes.aivision.agent.id", "summaryPartial", "summaryReason",
			"_confirmedMatchRevision", "_matchedContentSources":
		default:
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary field")
		}
	}
	space, _ := row["resource.attributes.aivision.space.id"].(string)
	agent, _ := row["resource.attributes.aivision.agent.id"].(string)
	if space == "" || len(space) > 255 || strings.TrimSpace(agent) == "" || len(agent) > 255 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "missing partial summary identity")
	}
	startText, _ := row["start_time_unix_nano"].(string)
	endText, _ := row["end_time_unix_nano"].(string)
	start, startErr := strconv.ParseUint(startText, 10, 64)
	end, endErr := strconv.ParseUint(endText, 10, 64)
	if startErr != nil || endErr != nil || len(startText) > 20 || len(endText) > 20 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary timestamp")
	}
	if scope != nil && (space != scope.SpaceID || scope.AgentUUID != "" && agent != scope.AgentUUID ||
		start < uint64(scope.From)*1000000 || start >= uint64(scope.To)*1000000) {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary scope")
	}
	if value, exists := row["name"]; exists {
		if name, ok := value.(string); !ok || strings.TrimSpace(name) == "" || len(name) > 512 {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary name")
		}
	}
	if value, exists := row["status_code"]; exists {
		num, _ := value.(json.Number)
		if status, err := num.Int64(); err != nil || status < 0 || status > 2 {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary status")
		}
	}
	count, _ := row["span_count"].(json.Number)
	if n, err := count.Int64(); err != nil || n < 1 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial span count")
	}
	value, exists := row["duration_ms"]
	if !exists || end < start && value != nil {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary duration")
	}
	if end >= start {
		number, _ := value.(json.Number)
		if d, err := number.Float64(); err != nil || math.IsInf(d, 0) || math.IsNaN(d) || d < 0 {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid partial summary duration")
		}
	}
	return nil
}

func validateTraceListPreparedRow(p traceListPreparedRow) error {
	return validatePreparedRowPolicy(p, nil)
}

// Keep the wire checks outside the transaction. Resolve opt-in and match
// semantics only against the stored request, never the worker's assumptions.
type preparedCoverage struct {
	limited, unsearched, unavailable bool
}

func (c preparedCoverage) validate(p traceListPreparedRow, spec map[string]any) error {
	if !c.limited && !c.unavailable {
		return nil
	}
	needsContent := traceListQueryNeedsContent(spec)
	if c.unavailable && (spec["allow_partial_summaries"] != true || needsContent && spec["allow_partial_content"] != true) {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid ineligible prepared row")
	}
	if c.unsearched && (spec["allow_partial_content"] != true || !needsContent) {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared unsearched content")
	}
	if c.limited && needsContent && p.Matches {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "incomplete prepared content")
	}
	return nil
}

func validatePreparedRowPolicy(p traceListPreparedRow, spec map[string]any) error {
	var receipt preparedCoverage
	if err := validatePreparedRowWire(p, &receipt); err != nil {
		return err
	}
	return receipt.validate(p, spec)
}

func validatePreparedRowWire(p traceListPreparedRow, receipt *preparedCoverage) error {
	if !readModelTraceID.MatchString(p.TraceID) || p.SourceRevision < 1 || p.Matches && !p.Eligible {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list row identity or match")
	}
	encoded, err := json.Marshal(p)
	if err != nil || len(encoded) > traceListPreparedRowLimit {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list row size")
	}
	key, err := hex.DecodeString(p.SortKey)
	if err != nil || len(key) > 2048 || p.Matches && len(key) == 0 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list sort key")
	}
	if p.SummaryState != "" {
		return validatePartialTraceRow(p, nil)
	}
	// A compact exclusion contributes to the window count but has no display
	// data. Older workers that send a summary still pass every check below.
	if p.Eligible && !p.Matches && len(p.Row) == 0 && len(p.Facets) == 0 && p.SortKey == "" {
		return nil
	}
	if p.Eligible {
		row, err := tracePageJSON(string(p.Row))
		if err != nil || row["trace_id"] != p.TraceID {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared canonical identity")
		}
		for key, value := range row {
			if strings.HasPrefix(key, "attributes.gen_ai.") && (key == "attributes.gen_ai.input.messages" || key == "attributes.gen_ai.output.messages" || key == "attributes.gen_ai.tool.call.arguments" || key == "attributes.gen_ai.tool.call.result") {
				if value != nil {
					return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list full IO")
				}
				continue
			}
			if key == "_matchedContentSources" {
				if !p.Matches || !validTraceListSources(value) {
					return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared content sources")
				}
				continue
			}
			if !traceListMetadataKeys[key] {
				return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list metadata field: %s", key)
			}
		}
		// A metadata-only summary can match metadata filters, or be ruled
		// out by one before the worker would need to search any content.
		state, limited := row["summaryState"]
		if limited && (state != "capacity_limited" || row["_contentComplete"] != nil && row["_contentComplete"] != false) {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared summary state")
		}
		unsearched, flagged := row["_contentUnsearched"]
		if flagged && (unsearched != true || !limited || p.Matches) {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared unsearched content")
		}
		receipt.limited, receipt.unsearched = limited, flagged
		if !validTraceRootEvidence(row) {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list root evidence")
		}
		preview, _ := row["ioPreview"].(map[string]any)
		if !validTracePreview(preview, row["rootObservationId"]) {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list preview")
		}
	} else if len(p.Row) > 0 && string(p.Row) != "{}" && string(p.Row) != "null" {
		// A source outside even the compact budget cannot prove Agent
		// membership. Persist no data and expose only a window-wide warning.
		row, err := tracePageJSON(string(p.Row))
		if err != nil || len(row) != 1 || row["_summaryUnavailable"] != true || len(p.Facets) > 0 || p.SortKey != "" {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid ineligible prepared row")
		}
		receipt.unavailable = true
	}
	for key, values := range p.Facets {
		if key != "env" && key != "scene" && key != "username" && key != "tags" || len(values) > 1000 {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared facet")
		}
		seen := map[string]bool{}
		for _, v := range values {
			if v == "" || len(v) > 1024 || seen[v] {
				return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared facet value")
			}
			seen[v] = true
		}
	}
	return nil
}

// Candidate discovery reads revision/scope indexes only. Envelope overlap can
// include a trace with a gap in this window; the worker marks it ineligible.
// Thus the final canonical window count is SUM(eligible), never candidate count.
func traceListCandidateWhere(org string, p traceListPrepareRequest) (string, []any) {
	where := "s.org_id=? AND s.space_id=? AND s.min_timestamp<? AND s.max_timestamp>=?"
	args := []any{org, p.SpaceID, p.To * 1000000, p.From * 1000000}
	if ids := p.targetIDs(); len(ids) > 0 {
		// Limit the manifest as well as the revision checks. An unrelated
		// unreadable source cannot invalidate an exact strict lookup.
		values := "(" + placeholders(len(ids)) + ")"
		where += " AND s.trace_id IN " + values + " AND BINARY s.trace_id IN " + values
		args = append(args, ids...)
		args = append(args, ids...)
	}
	physical := []string{}
	if p.User != "" {
		physical = append(physical, "BINARY s.user_id=BINARY ?")
		args = append(args, p.User)
	}
	if p.AgentProduct != "" {
		physical = append(physical, "BINARY s.agent_product=BINARY ?")
		args = append(args, p.AgentProduct)
	}
	if len(physical) > 0 {
		where += " AND (s.scope_valid=FALSE OR (" + strings.Join(physical, " AND ") + "))"
	}
	return where, args
}

// Top-level IDs and a normalized, bounded IN filter constrain the manifest.
// A traceId search keyword is a substring and must never take this path.
func (p traceListPrepareRequest) targetIDs() []any {
	if !p.TargetWindow {
		return nil
	}
	spec := p.QuerySpec
	id, valid := spec["trace_id"].(string)
	if !valid && spec["trace_id"] != nil {
		return nil
	}
	alias, valid := spec["traceId"].(string)
	if !valid && spec["traceId"] != nil {
		return nil
	}
	if id == "" {
		id = alias
	}
	if alias != "" && alias != id {
		return nil
	}
	if id != "" {
		return []any{id}
	}
	if _, ok := spec["trace_id"]; ok {
		return nil
	}
	if _, ok := spec["traceId"]; ok {
		return nil
	}
	filters, _ := spec["filters"].([]any)
	for _, raw := range filters {
		f, _ := raw.(map[string]any)
		if f["field"] != "trace_id" || f["op"] != "in" {
			continue
		}
		ids, _ := f["value"].([]any)
		if len(ids) < 2 || len(ids) > 200 {
			continue
		}
		seen := make(map[string]bool, len(ids))
		for _, value := range ids {
			key, _ := value.(string)
			if key == "" || seen[key] {
				return nil
			}
			seen[key] = true
		}
		return ids
	}
	return nil
}

func (s *oceanBaseStore) loadTraceListJob(ctx context.Context, tx *sql.Tx, org, space, id string, lock bool) (traceListJob, error) {
	var j traceListJob
	var raw string
	query := "SELECT request_json,state,reason,failure_code,maintenance_generation,candidate_count,prepared_count,cache_bytes,lease_token,lease_until,expires_at FROM " + s.readModelTable("trace_list_jobs") + " WHERE org_id=? AND space_id=? AND query_id=?"
	if lock {
		query += " FOR UPDATE"
	}
	err := tx.QueryRowContext(ctx, query, org, space, id).Scan(&raw, &j.State, &j.Reason, &j.FailureCode, &j.Generation, &j.Total, &j.Prepared, &j.Bytes, &j.Lease, &j.LeaseUntil, &j.Expires)
	if err == nil {
		d := json.NewDecoder(strings.NewReader(raw))
		d.UseNumber()
		err = d.Decode(&j.Request)
	}
	return j, err
}
func (s *oceanBaseStore) traceListSourcesCurrent(ctx context.Context, tx *sql.Tx, org, id string, j traceListJob) (bool, error) {
	where, args := traceListCandidateWhere(org, j.Request)
	var total, changed int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, args...).Scan(&total); err != nil {
		return false, err
	}
	if total != j.Total {
		return false, nil
	}
	query := "SELECT COUNT(*) FROM " + s.readModelTable("trace_list_rows") + " r LEFT JOIN " + s.readModelTable("trace_sources") + " s ON s.org_id=r.org_id AND s.space_id=r.space_id AND s.trace_id=r.trace_id WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND (s.trace_id IS NULL OR s.source_revision<>r.source_revision OR NOT (" + where + "))"
	values := append([]any{org, j.Request.SpaceID, id}, args...)
	if err := tx.QueryRowContext(ctx, query, values...).Scan(&changed); err != nil {
		return false, err
	}
	return changed == 0, nil
}

func (s *oceanBaseStore) traceListCovered(ctx context.Context, tx *sql.Tx, org, space string) (bool, error) {
	var covered bool
	err := tx.QueryRowContext(ctx, "SELECT complete FROM "+s.readModelTable("trace_projection_coverage")+" WHERE org_id=? AND space_id=?", org, space).Scan(&covered)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return covered, err
}

func (s *oceanBaseStore) traceListPrepare(ctx context.Context, org string, p traceListPrepareRequest) (any, error) {
	if err := validateTraceListPrepare(p); err != nil {
		return nil, err
	}
	if s.cfg.MaxQueryRange > 0 {
		if err := validateRange(p.From, p.To, s.cfg.MaxQueryRange); err != nil {
			return nil, err
		}
	}
	id, _ := traceListQueryID(p)
	if p.page != 0 {
		// A ready page proves both scope and freshness in its read snapshot.
		// Misses and stale jobs still enter the normal admission/repair path.
		page, err := s.traceListPage(ctx, org, p.SpaceID, id, p.page, p.limit)
		if err != nil {
			return nil, err
		}
		if result, ok := page.(map[string]any); ok && result["data"] != nil {
			return result, nil
		}
	}
	j := traceListJob{Request: p, State: "preparing"}
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	enabled, generation, err := ingest.LockProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return traceListFailure(id, j, 3035, "projection_maintenance_unavailable"), nil
	}
	j.Generation = generation
	covered, err := s.traceListCovered(ctx, tx, org, p.SpaceID)
	if err == nil && !covered {
		j.Reason = "historical_coverage_incomplete"
		return traceListEnvelope(id, j), nil
	}
	if err != nil {
		return nil, err
	}
	// A strict targeted request cannot succeed if one of its own sources
	// has a current refusal. Avoid a worker lease and a second raw read.
	if p.QuerySpec["allow_partial_summaries"] != true && len(p.targetIDs()) > 0 {
		ready, err := ingest.TraceSummaryLimitReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return nil, err
		}
		if ready {
			where, args := traceListCandidateWhere(org, p)
			var refused int
			err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+s.readModelTable("trace_sources")+" s WHERE "+where+" AND "+summaryLimitSQL+" LIMIT 1", append(args, generation)...).Scan(&refused)
			if err == nil {
				return traceListFailure(id, j, 3036, "source_metadata_payload_limit"), nil
			}
			if err != sql.ErrNoRows {
				return nil, err
			}
		}
	}
	now := time.Now().Unix()
	old, err := s.loadTraceListJob(ctx, tx, org, p.SpaceID, id, true)
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	exists := err == nil
	if exists {
		current := false
		if old.Generation == generation {
			current, err = s.traceListSourcesCurrent(ctx, tx, org, id, old)
			if err != nil {
				return nil, err
			}
		}
		if current && old.Expires > now {
			return traceListEnvelope(id, old), nil
		}
		if current && old.Expires > now-3600 && old.State != "ready" {
			if old.State == "failed" && old.Reason != "" {
				return traceListEnvelope(id, old), nil
			}
			return traceListFailure(id, old, 3036, "preparation_expired"), nil
		}
		j, err = s.refreshTraceListManifest(ctx, tx, org, id, old, generation, now+traceListPreparedIdleSeconds)
		if err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		return traceListEnvelope(id, j), nil
	}
	// Retain expired terminal results for one hour so retries cannot create a
	// permanently spinning pending state. Cleanup is bounded by eight jobs/space.
	if _, err = tx.ExecContext(ctx, "DELETE r FROM "+s.readModelTable("trace_list_rows")+" r JOIN "+s.readModelTable("trace_list_jobs")+" j ON j.org_id=r.org_id AND j.space_id=r.space_id AND j.query_id=r.query_id WHERE j.org_id=? AND j.space_id=? AND j.expires_at<?", org, p.SpaceID, now-3600); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable("trace_list_jobs")+" WHERE org_id=? AND space_id=? AND expires_at<?", org, p.SpaceID, now-3600); err != nil {
		return nil, err
	}
	var jobs int
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.readModelTable("trace_list_jobs")+" WHERE org_id=? AND space_id=?", org, p.SpaceID).Scan(&jobs); err != nil {
		return nil, err
	}
	if jobs >= traceListJobLimit {
		var evict string
		err = tx.QueryRowContext(ctx, "SELECT query_id FROM "+s.readModelTable("trace_list_jobs")+" WHERE org_id=? AND space_id=? AND (state<>'preparing' OR expires_at<=?) ORDER BY expires_at,created_at,query_id LIMIT 1 FOR UPDATE", org, p.SpaceID, now).Scan(&evict)
		if err == sql.ErrNoRows {
			j.Reason = "preparation_busy"
			j.FailureCode = 3037
			return traceListEnvelope(id, j), nil
		}
		if err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable("trace_list_rows")+" WHERE org_id=? AND space_id=? AND query_id=?", org, p.SpaceID, evict); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable("trace_list_jobs")+" WHERE org_id=? AND space_id=? AND query_id=?", org, p.SpaceID, evict); err != nil {
			return nil, err
		}
	}
	where, args := traceListCandidateWhere(org, p)
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, args...).Scan(&j.Total); err != nil {
		return nil, err
	}
	if j.Total > traceListPreparedCandidateLimit {
		j.State = "failed"
		j.Reason = "preparation_candidate_limit"
		j.FailureCode = 3036
	}
	if j.Total == 0 && j.State != "failed" {
		j.State = "ready"
	}
	raw, _ := json.Marshal(p)
	_, err = tx.ExecContext(ctx, "INSERT INTO "+s.readModelTable("trace_list_jobs")+" (org_id,space_id,query_id,projection_context,request_json,state,reason,failure_code,maintenance_generation,candidate_count,created_at,expires_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", org, p.SpaceID, id, p.ProjectionContext, string(raw), j.State, j.Reason, j.FailureCode, generation, j.Total, now, now+traceListPreparedIdleSeconds)
	if err != nil {
		return nil, err
	}
	if j.Total > 0 && j.State != "failed" {
		values := append([]any{id}, args...)
		_, err = tx.ExecContext(ctx, "INSERT INTO "+s.readModelTable("trace_list_rows")+" (org_id,space_id,query_id,trace_id,source_revision) SELECT s.org_id,s.space_id,?,s.trace_id,s.source_revision FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, values...)
		if err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return traceListEnvelope(id, j), nil
}

// Limit the indexed pending scan before checking scope and revision. A worker
// that abandoned a stale snapshot may be the only remaining reader of this job.
func (s *oceanBaseStore) traceListPending(ctx context.Context, tx *sql.Tx, org, id string, p traceListPrepareRequest, limit int, generation int64, limitsReady bool) ([]map[string]any, bool, error) {
	where, scope := traceListCandidateWhere(org, p)
	columns := "r.trace_id,r.source_revision,CASE WHEN s.dirty=FALSE AND s.scope_valid=TRUE THEN s.trace_id END AS reusable_id,CASE WHEN s.trace_id IS NULL THEN r.trace_id END AS obsolete"
	args := append([]any{org, p.SpaceID, id, limit}, scope...)
	if limitsReady {
		columns += ",CASE WHEN " + summaryLimitSQL + " THEN s.trace_id END AS limited_id"
		args = append([]any{generation}, args...)
	}
	query := "SELECT " + columns + " FROM (SELECT trace_id,source_revision FROM " + s.readModelTable("trace_list_rows") +
		" WHERE org_id=? AND space_id=? AND query_id=? AND prepared=FALSE ORDER BY trace_id LIMIT ?) r LEFT JOIN " + s.readModelTable("trace_sources") +
		" s ON s.trace_id=r.trace_id AND s.source_revision=r.source_revision AND " + where + " ORDER BY r.trace_id"
	rows, err := scanReadModelRows(ctx, tx, query, args...)
	if err != nil {
		return nil, false, err
	}
	reusable := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		if row["obsolete"] != nil {
			return nil, true, nil
		}
		// Driver text and binary protocols must expose the same integer
		// revision to a worker. Never attach a projection to a malformed ID.
		revision, err := asInt64(row["source_revision"])
		if err != nil || revision < 1 {
			return nil, false, errors.NewInternalf(errors.CodeInternal, "invalid manifest source revision")
		}
		row["source_revision"] = revision
		if row["limited_id"] != nil {
			row["summary_unavailable"] = true
		} else if row["reusable_id"] != nil {
			reusable = append(reusable, row)
		}
		delete(row, "obsolete")
		delete(row, "limited_id")
		delete(row, "reusable_id")
	}
	if err := s.traceListReuseProjections(ctx, tx, org, p, reusable, projectionBatchPayloadLimit-(128<<10)); err != nil {
		return nil, false, err
	}
	return rows, false, nil
}

func (s *oceanBaseStore) traceListWork(ctx context.Context, org, space, projection, worker string, limit int) (any, error) {
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	enabled, generation, err := ingest.LockProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return readModelUnsupported("projection_maintenance_unavailable"), nil
	}
	now := time.Now().Unix()
	// An abandoned manifest may be first in line even after its source
	// changed. Retire at most one space's worth of stale leases per poll.
	for attempt := 0; attempt < traceListJobLimit; attempt++ {
		job, stale, err := s.claimTraceListWork(ctx, tx, org, space, projection, worker, limit, generation, now)
		if err != nil {
			return nil, err
		}
		if stale {
			continue
		}
		if job != nil || attempt != 0 {
			if err = tx.Commit(); err != nil {
				return nil, err
			}
		}
		return map[string]any{"supported": true, "contract": traceListPreparedContract, "max_items": traceListPreparedBatchLimit, "job": job}, nil
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return map[string]any{"supported": true, "contract": traceListPreparedContract, "max_items": traceListPreparedBatchLimit, "job": nil}, nil
}

func (s *oceanBaseStore) claimTraceListWork(ctx context.Context, tx *sql.Tx, org, space, projection, worker string, limit int, generation, now int64) (any, bool, error) {
	var id string
	// Order by time of arrival or last service. Add the lease duration to
	// created_at to compare it with lease_until. Unclaimed jobs win ties,
	// but new arrivals cannot indefinitely overtake a waiting large job.
	query := "SELECT query_id FROM " + s.readModelTable("trace_list_jobs") +
		" WHERE org_id=? AND space_id=? AND projection_context=? AND state='preparing' AND maintenance_generation=? AND expires_at>? AND (lease_until<? OR worker_id=?)" +
		" ORDER BY CASE WHEN lease_until=0 THEN created_at+? ELSE lease_until END,lease_until,created_at,query_id LIMIT 1 FOR UPDATE"
	err := tx.QueryRowContext(ctx, query, org, space, projection, generation, now, now, worker, traceListPreparedLeaseSeconds).Scan(&id)
	if err == sql.ErrNoRows {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	j, err := s.loadTraceListJob(ctx, tx, org, space, id, false)
	if err != nil {
		return nil, false, err
	}
	var random [32]byte
	if _, err = rand.Read(random[:]); err != nil {
		return nil, false, err
	}
	token := hex.EncodeToString(random[:])
	if _, err = tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_jobs")+" SET lease_token=?,lease_until=?,worker_id=? WHERE org_id=? AND space_id=? AND query_id=?", token, now+traceListPreparedLeaseSeconds, worker, org, space, id); err != nil {
		return nil, false, err
	}
	limitsReady := false
	if j.Request.QuerySpec["allow_partial_summaries"] == true {
		limitsReady, err = ingest.TraceSummaryLimitReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return nil, false, err
		}
	}
	rows, stale, err := s.traceListPending(ctx, tx, org, id, j.Request, limit, generation, limitsReady)
	if err != nil {
		return nil, false, err
	}
	if stale && len(j.Request.targetIDs()) > 0 {
		// Retire abandoned exact lookups without renewing them. A request
		// for the same ID can refresh its manifest against the new revision.
		_, err = tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_jobs")+" SET expires_at=?,lease_until=0,lease_token='',worker_id='' WHERE org_id=? AND space_id=? AND query_id=?", now, org, space, id)
		return nil, true, err
	}
	if stale {
		j, err = s.refreshTraceListManifest(ctx, tx, org, id, j, generation, j.Expires)
		if err != nil {
			return nil, false, err
		}
		if j.State != "preparing" {
			return nil, true, nil
		}
		rows, stale, err = s.traceListPending(ctx, tx, org, id, j.Request, limit, generation, limitsReady)
		if err != nil {
			return nil, false, err
		}
		if stale {
			return nil, false, errors.NewInternalf(errors.CodeInternal, "prepared candidate manifest changed under maintenance lock")
		}
	}
	job := traceListScope(j.Request)
	job["summary_isolation"] = true
	if limitsReady {
		job["summary_limit_version"] = "v1"
	}
	job["scope"] = traceListScope(j.Request)
	job["query_spec"] = j.Request.QuerySpec
	job["query_id"] = id
	job["lease_token"] = token
	job["maintenance_generation"] = generation
	job["compact_nonmatch"] = true
	job["partial_summaries"] = j.Request.PartialSummaries
	job["candidates"] = rows
	return job, false, nil
}

// The maintenance fence and job lock cover the entire publication. Check all
// revisions before updating any row, including a possibly stale retry.
func (s *oceanBaseStore) traceListPublicationState(ctx context.Context, tx *sql.Tx, org string, p traceListPublishRequest) (map[string]bool, error) {
	args := []any{org, p.SpaceID, p.QueryID}
	revisions := make(map[string]int64, len(p.Rows))
	for _, row := range p.Rows {
		args = append(args, row.TraceID)
		revisions[row.TraceID] = row.SourceRevision
	}
	query := "SELECT r.trace_id,r.source_revision,r.prepared,s.source_revision FROM " + s.readModelTable("trace_list_rows") + " r JOIN " + s.readModelTable("trace_sources") + " s ON s.org_id=r.org_id AND s.space_id=r.space_id AND s.trace_id=r.trace_id WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND r.trace_id IN (" + placeholders(len(p.Rows)) + ")"
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	state := make(map[string]bool, len(p.Rows))
	for rows.Next() {
		var traceID string
		var revision, current int64
		var prepared bool
		if err := rows.Scan(&traceID, &revision, &prepared, &current); err != nil {
			return nil, err
		}
		if wanted, ok := revisions[traceID]; ok && wanted == revision && revision == current {
			state[traceID] = prepared
		}
	}
	return state, rows.Err()
}

func (s *oceanBaseStore) traceListPublish(ctx context.Context, org string, p traceListPublishRequest) (any, error) {
	if p.SpaceID == "" || len(p.SpaceID) > 255 || !projectionContextPattern.MatchString(p.QueryID) || p.LeaseToken == "" || len(p.LeaseToken) > 64 || p.MaintenanceGeneration < 1 || len(p.Rows) > traceListPreparedBatchLimit || len(p.Rows) == 0 && p.Failure == nil {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared publication")
	}
	if p.Failure != nil && (p.Failure.Code != 3035 && p.Failure.Code != 3036 || p.Failure.Reason == "" || len(p.Failure.Reason) > 255) {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared failure")
	}
	if p.Failure != nil && (!readModelTraceID.MatchString(p.Failure.TraceID) || p.Failure.SourceRevision < 1) {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared failure source")
	}
	coverage := make(map[string]preparedCoverage, len(p.Rows))
	for _, row := range p.Rows {
		var receipt preparedCoverage
		if err := validatePreparedRowWire(row, &receipt); err != nil {
			return nil, err
		}
		if _, seen := coverage[row.TraceID]; seen {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid duplicate prepared trace")
		}
		coverage[row.TraceID] = receipt
	}
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	enabled, generation, err := ingest.LockProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if !enabled || generation != p.MaintenanceGeneration {
		return readModelUnsupported("maintenance_generation_changed"), nil
	}
	j, err := s.loadTraceListJob(ctx, tx, org, p.SpaceID, p.QueryID, true)
	if err == sql.ErrNoRows {
		return readModelUnsupported("preparation_not_found"), nil
	}
	if err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	previousPrepared := j.Prepared
	if j.Generation != generation {
		return readModelUnsupported("maintenance_generation_changed"), nil
	}
	if j.State != "preparing" || j.Expires <= now || j.Lease != p.LeaseToken || j.LeaseUntil <= now {
		return readModelUnsupported("preparation_lease_expired"), nil
	}
	for _, row := range p.Rows {
		if err := coverage[row.TraceID].validate(row, j.Request.QuerySpec); err != nil {
			return nil, err
		}
	}
	if p.Failure != nil && p.Failure.TraceID != "" {
		var revision, current int64
		err = tx.QueryRowContext(ctx, "SELECT r.source_revision,s.source_revision FROM "+s.readModelTable("trace_list_rows")+" r JOIN "+s.readModelTable("trace_sources")+" s ON s.org_id=r.org_id AND s.space_id=r.space_id AND s.trace_id=r.trace_id WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND r.trace_id=?", org, p.SpaceID, p.QueryID, p.Failure.TraceID).Scan(&revision, &current)
		if err == sql.ErrNoRows || err == nil && (revision != p.Failure.SourceRevision || current != revision) {
			return readModelUnsupported("source_revision_changed"), nil
		}
		if err != nil {
			return nil, err
		}
	}
	if p.Failure != nil {
		j.State = "failed"
		j.Reason = p.Failure.Reason
		j.FailureCode = p.Failure.Code
	} else {
		state, stateErr := s.traceListPublicationState(ctx, tx, org, p)
		if stateErr != nil {
			return nil, stateErr
		}
		if len(state) != len(p.Rows) {
			return readModelUnsupported("source_revision_changed"), nil
		}
		// Check the final manifest before writing this batch. A previously
		// prepared source or the candidate set may have changed while the
		// pending rows remain current. Repair only the manifest on conflict.
		next := j.Prepared
		for _, prepared := range state {
			if !prepared {
				next++
			}
		}
		if next == j.Total {
			current, err := s.traceListSourcesCurrent(ctx, tx, org, p.QueryID, j)
			if err != nil {
				return nil, err
			}
			if !current {
				if _, err = s.refreshTraceListManifest(ctx, tx, org, p.QueryID, j, generation, j.Expires); err != nil {
					return nil, err
				}
				if err = tx.Commit(); err != nil {
					return nil, err
				}
				return readModelUnsupported("source_revision_changed"), nil
			}
		}
		// A selective filter can reject all rows in a lease. After
		// revision and scope checks, ordinary misses with the same encoded
		// size have identical writes. Partial and unknown rows stay separate.
		misses := make(map[int][]any)
		args := make([]any, 0, 8*len(p.Rows)+3)
		for _, row := range p.Rows {
			if row.SummaryState != "" {
				if err := validatePartialTraceRow(row, &j.Request); err != nil {
					return nil, err
				}
			}
			if state[row.TraceID] {
				continue
			}
			// Nonmatches still count toward progress and window eligibility.
			// After validation and CAS, retain only that envelope. Page and
			// facet queries never consume the discarded display data.
			if !row.Matches {
				row.Row, row.Facets, row.SortKey = nil, nil, ""
				// A refusal is a coverage receipt, not a proven negative.
				switch receipt := coverage[row.TraceID]; {
				case receipt.unsearched:
					row.Row = json.RawMessage(`{"_contentUnsearched":true}`)
				case receipt.unavailable:
					row.Row = json.RawMessage(`{"_summaryUnavailable":true}`)
				}
			}
			raw, _ := json.Marshal(row)
			if j.Bytes+int64(len(raw)) > traceListPreparedCacheLimit {
				j.State = "failed"
				j.Reason = "preparation_cache_limit"
				j.FailureCode = 3036
				break
			}
			if row.Eligible && !row.Matches && row.SummaryState == "" && len(row.Row) == 0 {
				misses[len(raw)] = append(misses[len(raw)], row.TraceID)
			} else if row.SummaryState == "" {
				facets, _ := json.Marshal(row.Facets)
				canonical := string(row.Row)
				if canonical == "" {
					canonical = "{}"
				}
				args = append(args, row.TraceID, row.SourceRevision, row.Eligible, row.Matches, row.SortKey, canonical, string(facets), len(raw))
			} else {
				var key, canonical, facets any
				if row.Matches {
					key, _ = hex.DecodeString(row.SortKey)
					canonical = string(row.Row)
					encoded, _ := json.Marshal(row.Facets)
					facets = string(encoded)
				}
				_, err = tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_rows")+" SET prepared=TRUE,eligible=?,matches_query=?,summary_state=?,sort_key=?,row_json=?,facets_json=?,encoded_bytes=? WHERE org_id=? AND space_id=? AND query_id=? AND trace_id=?", row.Eligible, row.Matches, row.SummaryState, key, canonical, facets, len(raw), org, p.SpaceID, p.QueryID, row.TraceID)
				if err != nil {
					return nil, err
				}
			}
			j.Prepared++
			j.Bytes += int64(len(raw))
		}
		if count := len(args) / 8; count > 0 {
			// Update only the existing, revision-checked manifest. Keep binary
			// sort keys in hex until assignment to avoid connection collation.
			values := "SELECT ? AS trace_id,? AS source_revision,? AS eligible,? AS matches_query,? AS sort_hex,? AS row_json,? AS facets_json,? AS encoded_bytes" +
				strings.Repeat(" UNION ALL SELECT ?,?,?,?,?,?,?,?", count-1)
			query := "UPDATE " + s.readModelTable("trace_list_rows") + " r JOIN (" + values + ") v ON v.trace_id=r.trace_id AND v.source_revision=r.source_revision" +
				" SET r.prepared=TRUE,r.eligible=v.eligible,r.matches_query=v.matches_query,r.sort_key=UNHEX(v.sort_hex),r.row_json=v.row_json,r.facets_json=v.facets_json,r.encoded_bytes=v.encoded_bytes" +
				" WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND r.prepared=FALSE"
			result, err := tx.ExecContext(ctx, query, append(args, org, p.SpaceID, p.QueryID)...)
			if err != nil {
				return nil, err
			}
			updated, err := result.RowsAffected()
			if err != nil {
				return nil, err
			}
			if updated != int64(count) {
				return readModelUnsupported("source_revision_changed"), nil
			}
		}
		for size, ids := range misses {
			args := append([]any{size, org, p.SpaceID, p.QueryID}, ids...)
			query := "UPDATE " + s.readModelTable("trace_list_rows") +
				" SET prepared=TRUE,eligible=TRUE,matches_query=FALSE,summary_state='',sort_key=NULL,row_json=NULL,facets_json=NULL,encoded_bytes=?" +
				" WHERE org_id=? AND space_id=? AND query_id=? AND trace_id IN (" + placeholders(len(ids)) + ")"
			if _, err = tx.ExecContext(ctx, query, args...); err != nil {
				return nil, err
			}
		}
		if j.Prepared == j.Total && j.State != "failed" {
			j.State = "ready"
		}
	}
	expires := j.Expires
	if j.Prepared > previousPrepared || p.Failure != nil {
		expires = now + traceListPreparedIdleSeconds
	}
	_, err = tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_jobs")+" SET state=?,reason=?,failure_code=?,prepared_count=?,cache_bytes=?,expires_at=?,lease_until=? WHERE org_id=? AND space_id=? AND query_id=?", j.State, j.Reason, j.FailureCode, j.Prepared, j.Bytes, expires, now+traceListPreparedLeaseSeconds, org, p.SpaceID, p.QueryID)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	result := traceListEnvelope(p.QueryID, j)
	result["published"] = true
	return result, nil
}
func (s *oceanBaseStore) traceListPage(ctx context.Context, org, space, id string, page, limit int) (any, error) {
	if space == "" || len(space) > 255 || !projectionContextPattern.MatchString(id) || page < 1 || page > 1000000 || limit < 1 || limit > 200 {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list page")
	}
	tx, err := s.beginReadModel(ctx, true)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	enabled, generation, err := ingest.ReadProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	j, err := s.loadTraceListJob(ctx, tx, org, space, id, false)
	if err == sql.ErrNoRows {
		return readModelUnsupported("preparation_not_found"), nil
	}
	if err != nil {
		return nil, err
	}
	if !enabled || generation != j.Generation {
		j.State = "preparing"
		j.Reason = "maintenance_generation_changed"
		return traceListEnvelope(id, j), nil
	}
	if j.Expires <= time.Now().Unix() && (j.State != "failed" || j.Reason == "") {
		return traceListFailure(id, j, 3036, "preparation_expired"), nil
	}
	if j.State != "ready" {
		return traceListEnvelope(id, j), nil
	}
	current, err := s.traceListSourcesCurrent(ctx, tx, org, id, j)
	if err != nil {
		return nil, err
	}
	if !current {
		j.State = "preparing"
		j.Reason = "source_revision_changed"
		return traceListEnvelope(id, j), nil
	}
	covered, err := s.traceListCovered(ctx, tx, org, space)
	if err != nil {
		return nil, err
	}
	if !covered {
		j.State = "preparing"
		j.Reason = "historical_coverage_incomplete"
		return traceListEnvelope(id, j), nil
	}
	table := s.readModelTable("trace_list_rows")
	scope := "org_id=? AND space_id=? AND query_id=?"
	args := []any{org, space, id}
	var partial, unknown int
	var facetBytes int64
	var total, windowTotal, prepared, unsearched int
	partialContent := j.Request.QuerySpec["allow_partial_content"] == true
	counts := "SELECT COALESCE(SUM(matches_query),0),COALESCE(SUM(eligible),0),COALESCE(SUM(prepared),0),COALESCE(SUM(OCTET_LENGTH(facets_json)),0),COALESCE(SUM(summary_state<>''),0),COALESCE(SUM(summary_state='unknown'),0)"
	dest := []any{&total, &windowTotal, &prepared, &facetBytes, &partial, &unknown}
	var missingSummary int
	allowSummaries := j.Request.QuerySpec["allow_partial_summaries"] == true
	if allowSummaries {
		counts += ",COALESCE(MAX(CASE WHEN prepared=TRUE AND eligible=FALSE AND JSON_UNQUOTE(JSON_EXTRACT(row_json,'$._summaryUnavailable'))='true' THEN 1 ELSE 0 END),0)"
		dest = append(dest, &missingSummary)
	}
	if partialContent {
		// Count across the verified window, never just the current page.
		// Keep the normal metadata path free of per-row JSON extraction.
		counts += ",COALESCE(SUM(CASE WHEN prepared=TRUE AND eligible=TRUE AND matches_query=FALSE AND JSON_UNQUOTE(JSON_EXTRACT(row_json,'$._contentUnsearched'))='true' THEN 1 ELSE 0 END),0)"
		dest = append(dest, &unsearched)
	}
	if err = tx.QueryRowContext(ctx, counts+" FROM "+table+" WHERE "+scope, args...).Scan(dest...); err != nil {
		return nil, err
	}
	if prepared != j.Total {
		return traceListFailure(id, j, 3035, "preparation_incomplete"), nil
	}
	directory := directoryPage{limit: limit, offset: (page - 1) * limit}
	if p, ok := j.Request.directoryParams(page, limit); ok && missingSummary > 0 {
		keys := "SELECT trace_id,JSON_UNQUOTE(JSON_EXTRACT(row_json,'$.start_time_unix_nano')) FROM " + table +
			" WHERE " + scope + " AND matches_query=TRUE ORDER BY sort_key ASC,BINARY trace_id ASC"
		directory, err = s.traceDirectoryPage(ctx, tx, org, p, generation, id, keys, args)
		if err != nil {
			return nil, err
		}
		total += directory.total
		windowTotal += directory.total
	}
	pageArgs := append(append([]any{}, args...), directory.limit, directory.offset)
	rows, err := scanReadModelRows(ctx, tx, "SELECT row_json,source_revision FROM "+table+" WHERE "+scope+" AND matches_query=TRUE ORDER BY sort_key ASC,BINARY trace_id ASC LIMIT ? OFFSET ?", pageArgs...)
	if err != nil {
		return nil, err
	}
	data := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		value, err := tracePageJSON(row["row_json"])
		if err != nil {
			return nil, err
		}
		value["sourceRevision"] = row["source_revision"]
		data = append(data, value)
	}
	facets, unavailable, err := traceListPageFacets(ctx, tx, table, args, total, facetBytes)
	if len(unavailable) > 0 && !j.Request.PartialSummaries {
		return traceListFailure(id, j, 3036, "facet_cardinality_exceeded"), nil
	}
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	result := traceListEnvelope(id, j)
	result["data"] = directory.merge(data)
	result["facets"] = facets
	meta := traceListScope(j.Request)
	meta["contract"] = traceListPreparedContract
	meta["queryContract"] = traceListPreparedContract
	meta["queryMode"] = "prepared_read_model"
	meta["complete"] = true
	meta["singleSnapshot"] = true
	meta["query_id"] = id
	meta["query_spec"] = j.Request.QuerySpec
	meta["scope"] = traceListScope(j.Request)
	meta["page"] = page
	meta["limit"] = limit
	meta["totalItems"] = total
	if directory.total > 0 {
		meta["directoryItems"] = directory.total
	}
	if allowSummaries {
		meta["summaryCoverageComplete"] = missingSummary == 0 && unknown == 0
	}
	meta["windowTotalItems"] = windowTotal
	if ids := j.Request.targetIDs(); len(ids) > 0 {
		// The count covers only this manifest. It cannot answer an
		// unfiltered window count request.
		if len(ids) == 1 {
			meta["windowTraceId"] = ids[0]
		} else {
			meta["windowTraceIds"] = ids
		}
	}
	if partialContent {
		meta["contentSearchComplete"] = unsearched == 0 && missingSummary == 0 && unknown == 0
		meta["unsearchedContentItems"] = unsearched
	}
	if len(unavailable) > 0 {
		meta["unavailableFacets"] = unavailable
	}
	if partial > 0 {
		meta["partialItems"] = partial
		meta["incompleteItems"] = unknown
	}
	meta["totalPages"] = (total + limit - 1) / limit
	meta["environmentSemantics"] = "root-span-resource-v1"
	meta["userIdentitySemantics"] = "trace-sdk-user-id-v1"
	result["meta"] = meta
	raw, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	if len(raw) > projectionBatchPayloadLimit {
		return traceListFailure(id, j, 3036, "preparation_page_payload_limit"), nil
	}
	return result, nil
}

// Count each dimension once per matching Trace. Publication rejects duplicate
// facet values. The read snapshot fixes both the row count and exact byte sum.
func traceListPageFacets(ctx context.Context, tx *sql.Tx, table string, args []any, matches int, facetBytes int64) (nativeFacets, []string, error) {
	var unavailable []string
	facets := nativeFacets{"env": {}, "scene": {}, "username": {}, "tags": {}}
	if matches <= 1024 && facetBytes <= 512<<10 {
		// A single cursor over compact metadata avoids four JSON_TABLE scans.
		// Keep larger jobs inside SQL to cap the database-to-service transfer.
		rows, err := tx.QueryContext(ctx, "SELECT facets_json FROM "+table+" WHERE org_id=? AND space_id=? AND query_id=? AND matches_query=TRUE", args...)
		if err != nil {
			return nil, nil, err
		}
		defer rows.Close()
		counts := map[string]map[string]int{"env": {}, "scene": {}, "username": {}, "tags": {}}
		for rows.Next() {
			var raw sql.RawBytes
			if err := rows.Scan(&raw); err != nil {
				return nil, nil, err
			}
			var fields map[string][]string
			if err := json.Unmarshal(raw, &fields); err != nil {
				return nil, nil, err
			}
			for key, values := range fields {
				valuesByKey, ok := counts[key]
				if !ok {
					return nil, nil, errors.NewInternalf(errors.CodeInternal, "invalid prepared facet")
				}
				// Stop retaining values for this dimension at its limit.
				// Keep counting the other dimensions in the same snapshot.
				if valuesByKey == nil {
					continue
				}
				for _, value := range values {
					valuesByKey[value]++
					if len(valuesByKey) >= 500 {
						counts[key] = nil
						unavailable = append(unavailable, key)
						break
					}
				}
			}
		}
		if err := rows.Err(); err != nil {
			return nil, nil, err
		}
		for key, byValue := range counts {
			for _, value := range slices.Sorted(maps.Keys(byValue)) {
				facets[key] = append(facets[key], nativeFacetValue{Value: value, Count: byValue[value]})
			}
		}
		slices.Sort(unavailable)
		return facets, unavailable, nil
	}
	for _, key := range []string{"env", "scene", "username", "tags"} {
		query := "SELECT j.value,COUNT(*) AS count FROM " + table + " r,JSON_TABLE(r.facets_json, '$." + key + "[*]' COLUMNS (value VARCHAR(1024) PATH '$')) j WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND r.matches_query=TRUE GROUP BY BINARY j.value,j.value ORDER BY BINARY j.value LIMIT 500"
		values, err := scanReadModelRows(ctx, tx, query, args...)
		if err != nil {
			return nil, nil, err
		}
		if len(values) >= 500 {
			unavailable = append(unavailable, key)
			continue
		}
		for _, v := range values {
			count, err := asInt64(v["count"])
			if err != nil {
				return nil, nil, err
			}
			facets[key] = append(facets[key], nativeFacetValue{Value: v["value"], Count: int(count)})
		}
	}

	slices.Sort(unavailable)
	return facets, unavailable, nil
}

func (h *handler) traceListPreparedAction(r *http.Request, ctx context.Context, org, action string) (any, error) {
	if action == "list-prepare" || action == "list-publish" {
		if r.Method != http.MethodPost {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list method")
		}
		if action == "list-prepare" {
			var p traceListPrepareRequest
			if err := decodeReadModelJSON(r, &p); err != nil {
				return nil, err
			}
			p.PartialSummaries = r.Header.Get("X-AIVision-Partial-Summaries") == "1"
			page, limit := r.Header.Get("X-AIVision-Prepared-Page"), r.Header.Get("X-AIVision-Prepared-Limit")
			if page != "" || limit != "" {
				var err error
				p.page, err = strconv.Atoi(page)
				if err != nil || p.page < 1 || p.page > 1000000 {
					return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list page")
				}
				p.limit, err = strconv.Atoi(limit)
				if err != nil || p.limit < 1 || p.limit > 200 {
					return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list limit")
				}
			}
			version := r.URL.Query()["target_window"]
			if len(version) > 0 && (len(version) != 1 || version[0] != "v1") {
				return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid target_window version")
			}
			p.TargetWindow = len(version) > 0
			directory := r.URL.Query()["allow_directory_rows"]
			if len(directory) > 0 && (len(directory) != 1 || directory[0] != "true") {
				return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid allow_directory_rows")
			}
			p.AllowDirectoryRows = len(directory) > 0
			return h.backend.traceListPrepare(ctx, org, p)
		}
		var p traceListPublishRequest
		if err := decodeReadModelJSON(r, &p); err != nil {
			return nil, err
		}
		return h.backend.traceListPublish(ctx, org, p)
	}
	if r.Method != http.MethodGet {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list method")
	}
	q := r.URL.Query()
	allowed := map[string]bool{"space_id": true}
	if action == "list-page" {
		for _, v := range []string{"query_id", "page", "limit"} {
			allowed[v] = true
		}
	} else {
		for _, v := range []string{"projection_context", "worker_id", "limit"} {
			allowed[v] = true
		}
	}
	for k, v := range q {
		if !allowed[k] || len(v) != 1 {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list parameter: %s", k)
		}
	}
	if action == "list-page" {
		page, limit := 1, 20
		var err error
		if q.Get("page") != "" {
			page, err = strconv.Atoi(q.Get("page"))
			if err != nil {
				return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid page")
			}
		}
		if q.Get("limit") != "" {
			limit, err = strconv.Atoi(q.Get("limit"))
			if err != nil {
				return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid limit")
			}
		}
		return h.backend.traceListPage(ctx, org, q.Get("space_id"), q.Get("query_id"), page, limit)
	}
	limit := 1
	if q.Get("limit") != "" {
		limit, _ = strconv.Atoi(q.Get("limit"))
	}
	if q.Get("space_id") == "" || len(q.Get("space_id")) > 255 || !projectionContextPattern.MatchString(q.Get("projection_context")) || q.Get("worker_id") == "" || len(q.Get("worker_id")) > 255 || limit < 1 || limit > traceListPreparedBatchLimit {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared worker request")
	}
	return h.backend.traceListWork(ctx, org, q.Get("space_id"), q.Get("projection_context"), q.Get("worker_id"), limit)
}

func traceListQueryNeedsContent(spec map[string]any) bool {
	if value, ok := spec["input_keyword"].(string); ok && value != "" {
		return true
	}
	searchType, present := spec["searchType"]
	if !present {
		searchType = spec["search_type"]
	}
	if value, ok := spec["keyword"].(string); ok && value != "" && (searchType == "input" || searchType == "output") {
		return true
	}
	// The worker sends normalized filter objects. Inspect exact field names:
	// Token metadata and predicate values can contain "input" or "result"
	// without requiring full IO. Keep preview/content requirements aligned with
	// the consumer; any-observation tool predicates still require raw sources.
	filters, _ := spec["filters"].([]any)
	for _, item := range filters {
		filter, _ := item.(map[string]any)
		field, _ := filter["field"].(string)
		switch field {
		case "attributes.gen_ai.input.messages", "attributes.gen_ai.output.messages", "ioPreview",
			"attributes.gen_ai.tool.call.arguments", "attributes.gen_ai.tool.call.result":
			return true
		}
	}
	return false
}

// Match the worker's observation gate before selecting any display data.
// A single-span Trace has only one observation to test for model predicates.
func traceListProjectionFilters(spec map[string]any, indexedTopics bool) (full, hasModel, modelEquality, raw bool) {
	// Content predicates may match a child span even when the root IO is complete.
	if _, content := spec["_allow_sensitive_media"]; content && !indexedTopics {
		return false, false, false, true
	}
	filters, _ := spec["filters"].([]any)
	for _, item := range filters {
		filter, _ := item.(map[string]any)
		field, _ := filter["field"].(string)
		switch field {
		case "attributes.gen_ai.input.messages", "attributes.gen_ai.output.messages", "ioPreview":
			full = true
		case "attributes.gen_ai.request.model":
			name, _ := filter["value"].(string)
			modelEquality = !hasModel && filter["op"] == "=" && name != ""
			hasModel = true
		case "attributes.gen_ai.usage.input_tokens", "attributes.gen_ai.usage.output_tokens",
			"attributes.gen_ai.usage.total_tokens", "attributes.langfuse.trace.tags":
			// Canonical Trace fields even though their names start with attributes.
		default:
			if strings.HasPrefix(field, "attributes.") || strings.HasPrefix(field, "resource.attributes.") {
				return false, false, false, true
			}
		}
	}
	return full, hasModel, modelEquality, false
}

// The publisher and query normalizer both use Python's str.lower(). Binary
// LOCATE keeps percent, underscore and Unicode literal. Only the two root IO
// clauses are proven here. Python still evaluates every other predicate.
func traceListKeywordPredicate(spec map[string]any) (string, []any) {
	searchType, present := spec["searchType"]
	if !present {
		searchType = spec["search_type"]
	}
	var conditions []string
	var args []any
	if value, ok := spec["keyword"].(string); ok && value != "" && (searchType == "input" || searchType == "output") {
		column := "input_text"
		if searchType == "output" {
			column = "output_text"
		}
		conditions = append(conditions, "LOCATE(BINARY ?,BINARY p."+column+")>0")
		args = append(args, value)
	}
	if value, ok := spec["input_keyword"].(string); ok && value != "" {
		conditions = append(conditions, "LOCATE(BINARY ?,BINARY p.input_text)>0")
		args = append(args, value)
	}
	return strings.Join(conditions, " AND "), args
}

// Metadata contains synthetic nulls for absent keys. Only the original key
// set can distinguish an absent legacy flag from an invalid explicit null.
func traceListKeywordComplete(row map[string]any, keys string) bool {
	var original []string
	if json.Unmarshal([]byte(keys), &original) != nil ||
		!slices.Contains(original, "attributes.gen_ai.input.messages") ||
		!slices.Contains(original, "attributes.gen_ai.output.messages") {
		return false
	}
	if slices.Contains(original, "_contentComplete") {
		return row["_contentComplete"] == true
	}
	return row["_contentComplete"] == nil
}

// Read one batch of clean projections in two statements under the maintenance
// fence. Both stages bind each Trace to its manifest revision and require the
// entire source to lie inside the window. All misses retain the raw fallback.
func (s *oceanBaseStore) traceListReuseProjections(ctx context.Context, tx *sql.Tx, org string, p traceListPrepareRequest, candidates []map[string]any, budget int64) error {
	allowMedia, topics := p.QuerySpec["_allow_sensitive_media"].(bool)
	full, hasModel, modelEquality, raw := traceListProjectionFilters(p.QuerySpec, topics)
	if raw || len(candidates) == 0 || budget <= 0 {
		return nil
	}
	if ready, err := ingest.TraceProjectionSummaryColumnsReady(ctx, tx, s.cfg.TablePrefix); err != nil || !ready {
		return err
	}
	if topics {
		if ready, err := ingest.TraceProjectionTopicsReady(ctx, tx, s.cfg.TablePrefix); err != nil || !ready {
			return err
		}
	}
	keyword, keywordArgs := traceListKeywordPredicate(p.QuerySpec)
	if !full && keyword != "" {
		ready, err := ingest.TraceProjectionRowKeysReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return err
		}
		full = !ready
	}
	column := "p." + ingest.TraceProjectionMetadataColumn
	maxBytes := int64(traceListPreparedRowLimit)
	if full {
		column = "p." + ingest.TraceProjectionContentColumn
		maxBytes = 2 << 20
		keyword, keywordArgs = "", nil
	}
	rootSize, rootColumns := rootEvidenceSQL(!full)
	sizeSQL := "OCTET_LENGTH(" + column + ")+OCTET_LENGTH(p.preview_json)+OCTET_LENGTH(p.agent_uuid)+OCTET_LENGTH(p.space_id)+100" + rootSize
	columns := "p.agent_uuid,p.space_id," + column + ",p.preview_json" + rootColumns
	from := " FROM " + s.readModelTable("trace_projections") + " p JOIN " + s.readModelTable("trace_sources") + " s ON s.org_id=p.org_id AND s.space_id=p.space_id AND s.trace_id=p.trace_id"
	where := " WHERE p.org_id=? AND p.space_id=? AND p.projection_context=? AND p.semantics_version=1 AND s.source_revision=p.source_revision AND s.dirty=FALSE AND s.scope_valid=TRUE"
	scope := []any{org, p.SpaceID, p.ProjectionContext}
	if p.User != "" {
		where += " AND BINARY s.user_id=BINARY ?"
		scope = append(scope, p.User)
	}
	if p.AgentProduct != "" {
		where += " AND BINARY s.agent_product=BINARY ?"
		scope = append(scope, p.AgentProduct)
	}
	where += " AND s.min_timestamp>=? AND s.max_timestamp<?"
	scope = append(scope, p.From*1000000, p.To*1000000)
	if topics {
		// One stale or boundary-crossing Trace must not force a raw scan of
		// every other Trace. Reuse only whole, current revision proofs.
		where += " AND p." + ingest.TraceProjectionTopicsMaskColumn + ">=0"
		sizeSQL += "+OCTET_LENGTH(p." + ingest.TraceProjectionTopicsSourcesColumn + ")+64"
		columns += ",p." + ingest.TraceProjectionTopicsMaskColumn + ",p." + ingest.TraceProjectionTopicsSourcesColumn
	}
	indexedModels := false
	if modelEquality {
		var err error
		indexedModels, err = ingest.TraceProjectionModelsReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return err
		}
	}
	if indexedModels {
		// Only a complete set from the same whole Trace proves a child
		// Span match or exclusion. Keep legacy single-Span proofs usable.
		const models = "p." + ingest.TraceProjectionModelsColumn
		where += " AND (p.node_count=1 OR " + models + " IS NOT NULL)"
		sizeSQL += "+COALESCE(OCTET_LENGTH(" + models + "),0)+32"
		columns += "," + models
	} else if hasModel {
		where += " AND p.node_count=1"
	}
	if keyword != "" {
		sizeSQL += "+OCTET_LENGTH(p." + ingest.TraceProjectionRowKeysColumn + ")"
		columns += ",p." + ingest.TraceProjectionRowKeysColumn + ",(" + keyword + ")"
		where += " AND OCTET_LENGTH(p.input_text)+OCTET_LENGTH(p.output_text)<=2097152"
	}
	// Repeat the measured widths with the selected revisions. A changed
	// row falls back to the worker without consuming the rest of the budget.
	sizes := map[string]int64{}
	query := func(selectSQL string, batch []map[string]any, args []any, bindSize bool) (string, []any) {
		args = append(args, scope...)
		fields, tuple := "p.trace_id,p.source_revision", "(?,?),"
		if bindSize {
			fields += "," + sizeSQL
			tuple = "(?,?,?),"
		}
		for _, item := range batch {
			args = append(args, item["trace_id"], item["source_revision"])
			if bindSize {
				id, _ := item["trace_id"].(string)
				args = append(args, sizes[id])
			}
		}
		pairs := strings.TrimSuffix(strings.Repeat(tuple, len(batch)), ",")
		return "SELECT p.trace_id," + selectSQL + from + where + " AND (" + fields + ") IN (" + pairs + ")", args
	}
	check, args := query(sizeSQL+" AS size", candidates, nil, false)
	if err := scanReadModelRowsEach(ctx, tx, check, args, func(values map[string]any) error {
		size, err := asInt64(values["size"])
		if err != nil {
			return err
		}
		id, _ := values["trace_id"].(string)
		sizes[id] = size
		return nil
	}); err != nil {
		return err
	}
	// Reserve persisted bytes in manifest order, independent of SQL row order.
	remaining := budget
	selected := make([]map[string]any, 0, len(candidates))
	byID := make(map[string]map[string]any, len(candidates))
	for _, item := range candidates {
		id, _ := item["trace_id"].(string)
		size := sizes[id]
		if size > 0 && size <= maxBytes && size <= remaining {
			selected = append(selected, item)
			byID[id] = item
			remaining -= size
		}
	}
	if len(selected) == 0 {
		return nil
	}
	fetch, args := query(columns, selected, keywordArgs, true)
	rows, err := tx.QueryContext(ctx, fetch, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, agent, space, document, preview, keys string
		var matched bool
		dest := []any{&id, &agent, &space, &document, &preview}
		var rootEvidence any
		if !full {
			dest = append(dest, &rootEvidence)
		}
		var topicMask int64
		var topicJSON string
		if topics {
			dest = append(dest, &topicMask, &topicJSON)
		}
		var modelJSON sql.NullString
		if indexedModels {
			dest = append(dest, &modelJSON)
		}
		if keyword != "" {
			dest = append(dest, &keys, &matched)
		}
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		item := byID[id]
		row, err := projectionPageRow(document, rootEvidence)
		if err != nil || item == nil || row["trace_id"] != id {
			continue
		}
		// Legacy payloads could override the resource fields in the display
		// document. A consistent foreign Agent still proves exclusion without
		// loading its Spans. An ambiguous identity needs the original source.
		if strings.TrimSpace(agent) == "" || row["resource.attributes.aivision.agent.id"] != agent ||
			space != p.SpaceID || row["resource.attributes.aivision.space.id"] != space {
			continue
		}
		if full {
			delete(row, "_contentIndexV1")
			_, input := row["attributes.gen_ai.input.messages"]
			_, output := row["attributes.gen_ai.output.messages"]
			if complete, present := row["_contentComplete"]; !input || !output || (present || p.QuerySpec["allow_partial_content"] == true) && complete != true {
				continue
			}
		} else if keyword != "" {
			if !traceListKeywordComplete(row, keys) || p.QuerySpec["allow_partial_content"] == true && row["_contentComplete"] != true {
				continue
			}
			row["_contentComplete"] = true
		}
		if topics {
			sources, ok := decodeTopicSources(topicJSON, topicMask)
			if !ok {
				continue
			}
			if !allowMedia {
				sources = slices.DeleteFunc(sources, func(item any) bool { return item.(map[string]any)["direction"] != nil })
			}
			row["_visibleTopicsV1"] = sources
			row["_topicsAllowMedia"] = allowMedia
		}
		if modelJSON.Valid {
			models, ok := decodeObservationModels(modelJSON.String)
			if !ok {
				continue
			}
			row["_observationModelsV1"] = models
		}
		io, err := tracePageJSON(preview)
		if err != nil || io == nil {
			continue
		}
		row["ioPreview"] = io
		row["sourceRevision"] = item["source_revision"]
		encoded, err := json.Marshal(row)
		if err != nil {
			return err
		}
		// HTML/control escaping can expand stored text on the wire.
		size := int64(len(encoded)) + 100
		if size > maxBytes || size > budget {
			continue
		}
		budget -= size
		item["projection"] = row
		item["projection_content_complete"] = full
		if keyword != "" {
			item["projection_keyword_match"] = matched
		}
	}
	return rows.Err()
}

// Revisions change independently: retain completed summaries for unaffected
// candidates instead of restarting the entire frozen window on every ingest.
// The caller holds the maintenance fence and job lock, so the metadata manifest
// cannot race a tracked raw mutation while it is reconciled.
func (s *oceanBaseStore) refreshTraceListManifest(ctx context.Context, tx *sql.Tx, org, id string, j traceListJob, generation, expires int64) (traceListJob, error) {
	where, args := traceListCandidateWhere(org, j.Request)
	var count int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, args...).Scan(&count); err != nil {
		return j, err
	}
	// Revisions are only comparable within a maintenance generation. Clear
	// the old proof even if this refresh cannot admit a replacement manifest.
	generationChanged := j.Generation != generation
	if generationChanged {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable("trace_list_rows")+" WHERE org_id=? AND space_id=? AND query_id=?", org, j.Request.SpaceID, id); err != nil {
			return j, err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_jobs")+" SET lease_token='',lease_until=0,worker_id='' WHERE org_id=? AND space_id=? AND query_id=?", org, j.Request.SpaceID, id); err != nil {
			return j, err
		}
		j.Lease, j.LeaseUntil = "", 0
		j.Prepared, j.Bytes = 0, 0
	}
	j.Generation = generation
	j.State = "preparing"
	j.Reason = ""
	j.FailureCode = 0
	if count > traceListPreparedCandidateLimit {
		j.State = "failed"
		j.Reason = "preparation_candidate_limit"
		j.FailureCode = 3036
		j.Total = count
	} else {
		if !generationChanged {
			// Re-evaluate only degraded proofs on expiry. An unchanged source
			// can have a newly available projection or a recovered worker budget.
			retryPartial := ""
			if j.Request.PartialSummaries && j.Expires <= time.Now().Unix() {
				retryPartial = "r.summary_state<>'' OR "
			}
			query := "DELETE r FROM " + s.readModelTable("trace_list_rows") + " r LEFT JOIN " + s.readModelTable("trace_sources") + " s ON s.org_id=r.org_id AND s.space_id=r.space_id AND s.trace_id=r.trace_id WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND (" + retryPartial + "s.trace_id IS NULL OR s.source_revision<>r.source_revision OR NOT (" + where + "))"
			values := append([]any{org, j.Request.SpaceID, id}, args...)
			if _, err := tx.ExecContext(ctx, query, values...); err != nil {
				return j, err
			}
		}
		values := append([]any{id}, args...)
		if _, err := tx.ExecContext(ctx, "INSERT IGNORE INTO "+s.readModelTable("trace_list_rows")+" (org_id,space_id,query_id,trace_id,source_revision) SELECT s.org_id,s.space_id,?,s.trace_id,s.source_revision FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, values...); err != nil {
			return j, err
		}
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(SUM(prepared),0),COALESCE(SUM(encoded_bytes),0) FROM "+s.readModelTable("trace_list_rows")+" WHERE org_id=? AND space_id=? AND query_id=?", org, j.Request.SpaceID, id).Scan(&j.Total, &j.Prepared, &j.Bytes); err != nil {
			return j, err
		}
		if j.Total != count {
			return j, errors.NewInternalf(errors.CodeInternal, "prepared candidate manifest mismatch")
		}
		if j.Prepared == j.Total {
			j.State = "ready"
		}
	}
	j.Expires = expires
	_, err := tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_jobs")+" SET state=?,reason=?,failure_code=?,maintenance_generation=?,candidate_count=?,prepared_count=?,cache_bytes=?,expires_at=? WHERE org_id=? AND space_id=? AND query_id=?", j.State, j.Reason, j.FailureCode, j.Generation, j.Total, j.Prepared, j.Bytes, j.Expires, org, j.Request.SpaceID, id)
	return j, err
}
