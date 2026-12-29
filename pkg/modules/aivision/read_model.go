package aivision

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/ingest"
	"io"
	"math"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const traceReadModelContract = "native-trace-read-model-v1"
const traceMetricsSupplementVersion = "native-trace-metrics-v1"

var projectionContextPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var readModelTraceID = regexp.MustCompile(`^[0-9a-f]{1,32}$`)

func readModelRequestTimeout(action string, queryTimeout time.Duration) time.Duration {
	if action == "maintenance/resume" {
		return ingest.ProjectionRecoveryTimeout
	}
	return queryTimeout
}

type traceProjection struct {
	ProjectionContext     string          `json:"projection_context"`
	SpaceID               string          `json:"space_id"`
	TraceID               string          `json:"trace_id"`
	SourceRevision        int64           `json:"source_revision"`
	MaintenanceGeneration int64           `json:"maintenance_generation"`
	SemanticsVersion      int             `json:"semantics_version"`
	AgentUUID             string          `json:"agent_uuid"`
	AgentProduct          string          `json:"agent_product"`
	UserID                string          `json:"user_id"`
	Period                int64           `json:"period"`
	Duration              *float64        `json:"duration"`
	Status                int             `json:"status"`
	NodeCount             int64           `json:"node_count"`
	Environment           *string         `json:"environment"`
	Scene                 string          `json:"scene"`
	SceneValues           []string        `json:"scene_values"`
	Username              *string         `json:"username"`
	SessionID             string          `json:"session_id"`
	Name                  string          `json:"name"`
	Model                 string          `json:"model"`
	SearchText            string          `json:"search_text"`
	InputText             string          `json:"input_text"`
	OutputText            string          `json:"output_text"`
	Tags                  []string        `json:"tags"`
	Row                   json.RawMessage `json:"row"`
	Preview               json.RawMessage `json:"preview"`
}

func validateTraceProjection(p traceProjection) error {
	if !projectionContextPattern.MatchString(p.ProjectionContext) || p.SpaceID == "" || len(p.SpaceID) > 255 || !readModelTraceID.MatchString(p.TraceID) || p.SourceRevision < 1 || p.MaintenanceGeneration < 1 || p.SemanticsVersion != 1 || p.AgentUUID == "" || len(p.AgentUUID) > 255 {
		return fmt.Errorf("invalid projection scope, revision or semantics_version")
	}
	if p.Period < 0 || p.Period > math.MaxInt64/1000000 || p.Duration != nil && (*p.Duration < 0 || math.IsNaN(*p.Duration) || math.IsInf(*p.Duration, 0)) || p.NodeCount < 0 || p.NodeCount > 9007199254740991 {
		return fmt.Errorf("invalid projection summary")
	}
	for _, s := range []string{p.AgentProduct, p.UserID, p.Scene, p.SessionID, p.Model} {
		if len(s) > 255 {
			return fmt.Errorf("invalid projection dimension length")
		}
	}
	for _, value := range []*string{p.Username, p.Environment} {
		if value != nil && len(*value) > 255 {
			return fmt.Errorf("invalid projection dimension length")
		}
	}
	if len(p.Name) > 512 || p.Status < 0 || p.Status > 2 || len(p.Tags) > 1000 || len(p.SceneValues) > 1000 {
		return fmt.Errorf("invalid projection dimensions")
	}
	row, rowErr := tracePageJSON(string(p.Row))
	preview, previewErr := tracePageJSON(string(p.Preview))
	if rowErr != nil || row == nil || previewErr != nil || preview == nil {
		return fmt.Errorf("invalid projection JSON object")
	}
	if row["trace_id"] != p.TraceID {
		return fmt.Errorf("invalid canonical trace identity")
	}
	if _, _, err := projectionTimes(p); err != nil {
		return err
	}
	if !validTraceRootEvidence(row) {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid projection root evidence")
	}
	if _, present := row["root_status"]; present && row["status_code"] != json.Number(strconv.Itoa(p.Status)) {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "projection status differs from root evidence")
	}
	if !validTracePreview(preview, row["rootObservationId"]) {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid projection preview contract")
	}
	// Publishers may duplicate the preview in the canonical row. Do not
	// persist conflicting v2 provenance in the two representations.
	if embedded, present := row["ioPreview"]; present {
		duplicate, _ := embedded.(map[string]any)
		if (preview["version"] == "native-trace-preview-v2" || duplicate["version"] == "native-trace-preview-v2") && !reflect.DeepEqual(duplicate, preview) {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "inconsistent projection preview")
		}
	}

	if topics, present := row["_contentIndexV1"]; present {
		if err := validateTopicIndex(topics); err != nil {
			return err
		}
		// A single-Span equality can compare the typed model directly only
		// when it is equivalent to the complete observation set.
		if models, ok := topics.(map[string]any)["models"].([]any); ok && p.NodeCount == 1 {
			if len(models) > 1 || len(models) == 0 && p.Model != "" || len(models) == 1 && models[0] != p.Model {
				return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid single-Span model projection")
			}
		}
	}
	if _, ok := row["spans"]; ok {
		return fmt.Errorf("invalid projection: spans are not a canonical row")
	}
	if complete, present := row["_contentComplete"]; present {
		if _, ok := complete.(bool); !ok {
			return fmt.Errorf("invalid projection content completeness")
		}
	}
	if unavailable, present := row["_bodyUnavailable"]; present {
		if _, ok := unavailable.(bool); !ok || row["_contentComplete"] != false {
			return fmt.Errorf("invalid projection body unavailability")
		}
	}
	if previews, present := row["_operation_previews"]; present {
		values, ok := previews.(map[string]any)
		if !ok || int64(len(values)) > p.NodeCount {
			return fmt.Errorf("invalid projection operation previews")
		}
		for id, value := range values {
			preview, ok := value.(map[string]any)
			if id == "" || len(id) > 255 || !ok || validateOperationPreview(preview) != nil {
				return fmt.Errorf("invalid projection operation preview")
			}
		}
	}
	for _, tag := range append(append([]string{}, p.Tags...), p.SceneValues...) {
		if len(tag) > 1024 {
			return fmt.Errorf("invalid projection tag")
		}
	}
	return nil
}

func projectionTimes(p traceProjection) (uint64, any, error) {
	row, err := tracePageJSON(string(p.Row))
	if err != nil {
		return 0, nil, err
	}
	start, err := strconv.ParseUint(fmt.Sprint(row["start_time_unix_nano"]), 10, 64)
	if err != nil || int64(start/1000000) != p.Period {
		return 0, nil, fmt.Errorf("invalid canonical start timestamp")
	}
	var end any
	if value := row["end_time_unix_nano"]; value != nil {
		parsed, err := strconv.ParseUint(fmt.Sprint(value), 10, 64)
		if err != nil {
			return 0, nil, fmt.Errorf("invalid canonical end timestamp")
		}
		end = parsed
	}
	return start, end, nil
}
func (s *oceanBaseStore) readModelTable(suffix string) string {
	return "`" + s.cfg.TablePrefix + "_" + suffix + "`"
}
func readModelUnsupported(reason string) map[string]any {
	return map[string]any{"supported": false, "reason": reason}
}
func (s *oceanBaseStore) readModelUnavailable() string {
	if s.db == nil {
		return "transactional_store_unavailable"
	}
	return ""
}

func (h *handler) ReadModel(w http.ResponseWriter, r *http.Request) {
	org, ok := h.organization(w, r)
	if !ok {
		return
	}
	action := strings.TrimPrefix(r.URL.Path, "/api/v1/ai-vision/traces/read-model/")
	if action == "capabilities" {
		if r.Method != http.MethodGet {
			methodNotAllowed(w, http.MethodGet)
			return
		}
		if r.URL.RawQuery != "" {
			writeAPIError(w, http.StatusBadRequest, "bad_data", "capabilities does not accept query parameters")
			return
		}
		// This describes the server protocol, independently of database health
		// or optional schema readiness. Actual readers retain their own gates.
		writeJSON(w, http.StatusOK, map[string]any{"supported": true, "contract": "native-trace-performance-capabilities-v1", "content_projection": "native-trace-content-v1", "operation_facts": true, "partial_statistics": true, "source_pages": true, "prepared_list": true, "prepared_content_sources": true, "trace_topics_v1": true, "trace_models_v1": true})
		return
	}
	if reason := h.backend.readModelUnavailable(); reason != "" {
		writeJSON(w, 200, readModelUnsupported(reason))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readModelRequestTimeout(action, h.cfg.QueryTimeout))
	defer cancel()
	trialPage := h.trialAdmission && action == "page"
	slot := spanQueryResponse{ResponseWriter: w}
	switch action {
	case "list-prepare", "list-page", "list-work", "list-publish", "list-metadata", "source-page", "page", "window", "metrics-window", "metrics-aggregate", "operation-page", "batch-snapshot", "sessions/page", "sessions/recovery", "snapshot":
		// A page is classified after validation, before entering the store.
		if trialPage {
			break
		}
		if h.trialAdmission && (action == "list-page" || action == "list-work" || action == "batch-snapshot") {
			class := &bulkReads
			if action == "list-page" {
				class = &interactiveReads
			} else if h.scheduled {
				class = &projectionReads
			}
			if !h.admitTrace(ctx, &slot, class) {
				return
			}
			defer slot.release()
			break
		}
		if !acquireTraceQuery(w) {
			return
		}
		defer releaseTraceQuery()
	}
	var result any
	var err error
	switch action {
	case "list-prepare", "list-page", "list-work", "list-publish":
		result, err = h.traceListPreparedAction(r, ctx, org, action)
		if h.trialAdmission && action == "list-page" && err == nil {
			w = &smallTraceResponse{slot: &slot}
		}
	case "list-metadata":
		if r.Method != http.MethodGet {
			methodNotAllowed(w, http.MethodGet)
			return
		}
		result, err = h.traceListMetadata(ctx, org, r)
	case "source-page":
		if r.Method != http.MethodGet {
			methodNotAllowed(w, http.MethodGet)
			return
		}
		for key, values := range r.URL.Query() {
			if (key != "space_id" && key != "trace_id" && key != "cursor") || len(values) != 1 {
				err = fmt.Errorf("invalid source page parameter: %s", key)
				break
			}
		}
		if err == nil {
			result, err = h.backend.traceSourcePage(ctx, org, r.URL.Query().Get("space_id"), r.URL.Query().Get("trace_id"), r.URL.Query().Get("cursor"))
		}
	case "operation-page":
		if r.Method != http.MethodGet {
			methodNotAllowed(w, http.MethodGet)
			return
		}
		var p nativeListParams
		var limit int
		p, limit, err = h.operationPageParams(r)
		if err == nil {
			result, err = h.backend.traceOperationPage(ctx, org, p, limit)
		}
	case "metrics-aggregate":
		if r.Method != http.MethodGet {
			methodNotAllowed(w, http.MethodGet)
			return
		}
		var p nativeListParams
		var bucket, group string
		p, bucket, group, err = h.statisticsParams(r)
		if err == nil {
			result, err = h.backend.traceMetricsAggregate(ctx, org, p, bucket, group)
		}
	case "batch-snapshot", "batch-publish":
		method := http.MethodGet
		if action == "batch-publish" {
			method = http.MethodPost
		}
		if r.Method != method {
			methodNotAllowed(w, method)
			return
		}
		if action == "batch-snapshot" {
			result, err = h.projectionBatchSnapshot(r, ctx, org)
			break
		}
		var body struct {
			Projections []traceProjection `json:"projections"`
		}
		if err = decodeReadModelJSON(r, &body); err == nil {
			// Admit once before the first transaction. Never wait with a
			// maintenance fence held or reject between committed chunks.
			if h.scheduled {
				if !h.admitTrace(ctx, &slot, &projectionWrites) {
					return
				}
				defer slot.release()
			}
			result, err = h.backend.publishTraceBatch(ctx, org, body.Projections)
		}
	case "window", "metrics-window":
		if r.Method != http.MethodGet {
			methodNotAllowed(w, http.MethodGet)
			return
		}
		var p nativeListParams
		var raw bool
		p, raw, err = h.traceWindowParams(r)
		if err == nil {
			if p.AgentUUID != "" {
				switch r.Header.Get("X-AIVision-Pricing-Inventory") {
				case "1":
					p.PricingInventory = pricingGroups
					if r.Header.Get("X-AIVision-Pricing-Representation") == "mixed-v1" {
						p.PricingInventory = pricingMixed
					}
				case "observations":
					p.PricingInventory = pricingObservations
				}
			}
			if action == "metrics-window" {
				result, err = h.backend.traceMetricsWindow(ctx, org, p, raw)
			} else {
				result, err = h.backend.traceWindow(ctx, org, p, raw)
			}
		}
	case "maintenance/resume":
		if r.Method != http.MethodPost {
			methodNotAllowed(w, http.MethodPost)
			return
		}
		if !projectionResumeOperatorAuthorized(r) {
			writeAPIError(w, http.StatusForbidden, "forbidden", "deployment operator authorization required")
			return
		}
		if !ingest.ProjectionMaintenanceEnabled() {
			result = readModelUnsupported("projection_maintenance_disabled")
		} else {
			err = ingest.ResumeProjectionMaintenance(ctx, h.backend.db, h.backend.cfg.TablePrefix)
			if err == nil {
				result = map[string]any{"supported": true, "resumed": true}
				// Restore existing statistics before optional content work can
				// consume the shared operator-request deadline.
				if optionalErr := ingest.InitializeTraceStatistics(ctx, h.backend.db, h.backend.cfg.TablePrefix); optionalErr != nil && h.logger != nil {
					h.logger.Warn("optional statistics initialization after maintenance resume failed; complete metrics fallback retained", "error", optionalErr)
				}
				if optionalErr := ingest.InitializeTraceContentColumn(ctx, h.backend.db, h.backend.cfg.TablePrefix); optionalErr != nil && h.logger != nil {
					h.logger.Warn("optional content coverage initialization after maintenance resume failed; JSON coverage retained", "error", optionalErr)
				}
				if optionalErr := ingest.InitializeTraceProjectionSummaries(ctx, h.backend.db, h.backend.cfg.TablePrefix); optionalErr != nil && h.logger != nil {
					h.logger.Warn("projection summary initialization after maintenance resume failed; list queries remain unavailable", "error", optionalErr)
				}
			}
		}
	case "sessions/page":
		var p sessionReadModelParams
		p, err = h.sessionReadModelParams(r)
		if err == nil {
			result, err = h.backend.sessionReadModelPage(ctx, org, p)
		}
	case "sessions/recovery":
		h.serveSessionRecovery(ctx, w, r, org)
		return
	case "publish":
		var p traceProjection
		if err = decodeReadModelJSON(r, &p); err == nil {
			err = validateTraceProjection(p)
		}
		if err == nil {
			if h.scheduled {
				if !h.admitTrace(ctx, &slot, &projectionWrites) {
					return
				}
				defer slot.release()
			}
			result, err = h.backend.publishTraceProjection(ctx, org, p)
		}
	case "backfill":
		var p struct {
			SpaceID string `json:"space_id"`
			Limit   int    `json:"limit"`
		}
		err = decodeReadModelJSON(r, &p)
		if err == nil && (p.SpaceID == "" || len(p.SpaceID) > 255 || p.Limit < 1 || p.Limit > 500) {
			err = fmt.Errorf("invalid backfill scope or limit")
		}
		if err == nil {
			if h.scheduled {
				if !h.admitTrace(ctx, &slot, &projectionWrites) {
					return
				}
				defer slot.release()
			}
			result, err = h.backend.backfillTraceSources(ctx, org, p.SpaceID, p.Limit)
		}
	case "snapshot", "dirty":
		// Only the admin projector route can persist a capacity decision.
		// The reader's GET (including metadata_only) remains side-effect free.
		if action == "snapshot" && r.Method == http.MethodPost {
			var request struct {
				SpaceID      string `json:"space_id"`
				TraceID      string `json:"trace_id"`
				MetadataOnly bool   `json:"metadata_only"`
			}
			if err = decodeReadModelJSON(r, &request); err != nil || r.URL.RawQuery != "" ||
				request.SpaceID == "" || len(request.SpaceID) > 255 || !readModelTraceID.MatchString(request.TraceID) || !request.MetadataOnly {
				err = errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid compact snapshot request")
				break
			}
			result, err = h.backend.readSourceSnapshot(ctx, org, request.SpaceID, request.TraceID, true, true)
			break
		}
		if r.Method != http.MethodGet {
			methodNotAllowed(w, http.MethodGet)
			return
		}
		space := r.URL.Query().Get("space_id")
		trace := r.URL.Query().Get("trace_id")
		if space == "" || len(space) > 255 {
			err = fmt.Errorf("invalid space_id")
			break
		}
		if action == "snapshot" {
			if !readModelTraceID.MatchString(trace) {
				err = fmt.Errorf("invalid trace_id")
				break
			}
			metadataOnly := false
			if values, present := r.URL.Query()["metadata_only"]; present {
				if len(values) != 1 || values[0] != "true" {
					err = fmt.Errorf("metadata_only must be true")
					break
				}
				metadataOnly = true
			}
			result, err = h.backend.traceSourceSnapshot(ctx, org, space, trace, metadataOnly)
		} else {
			limit := 100
			if raw := r.URL.Query().Get("limit"); raw != "" {
				limit, _ = strconv.Atoi(raw)
			}
			if limit < 1 || limit > 500 {
				err = fmt.Errorf("invalid dirty limit")
				break
			}
			requiredSupplement := ""
			if values, present := r.URL.Query()["required_supplement"]; present {
				if len(values) != 1 || values[0] != traceMetricsSupplementVersion {
					err = fmt.Errorf("invalid required_supplement version")
					break
				}
				requiredSupplement = values[0]
			}
			projectionContext := r.URL.Query().Get("projection_context")
			if !projectionContextPattern.MatchString(projectionContext) {
				writeJSON(w, 200, readModelUnsupported("projection_context_required"))
				return
			}
			after := r.URL.Query().Get("after_trace_id")
			if after != "" && !readModelTraceID.MatchString(after) {
				err = fmt.Errorf("invalid after_trace_id")
				break
			}
			requiredStatistics := ""
			if values, present := r.URL.Query()["required_statistics"]; present {
				if len(values) != 1 || values[0] != traceStatisticsVersion {
					err = fmt.Errorf("invalid required_statistics version")
					break
				}
				requiredStatistics = values[0]
			}
			requiredPricing := r.URL.Query()["required_pricing"]
			if len(requiredPricing) > 0 && (len(requiredPricing) != 1 || requiredPricing[0] != pricingInventoryContract) {
				err = errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid required_pricing version")
				break
			}
			requirePricing := len(requiredPricing) > 0
			topics, requested := r.URL.Query()["required_topics"]
			if requested && (len(topics) != 1 || topics[0] != "v1") {
				err = errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid required_topics version")
				break
			}
			body := r.URL.Query()["required_body_coverage"]
			if len(body) > 0 && (len(body) != 1 || body[0] != "v1") {
				err = errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid required_body_coverage version")
				break
			}
			summary := r.URL.Query()["required_summary_limit"]
			if len(summary) > 0 && (len(summary) != 1 || summary[0] != "v1") {
				err = errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid required_summary_limit version")
				break
			}
			if h.scheduled {
				if !h.admitTrace(ctx, &slot, &projectionReads) {
					return
				}
				defer slot.release()
			}
			result, err = h.backend.dirtyTraceSources(ctx, org, space, projectionContext, after, limit, requiredSupplement, requiredStatistics, requirePricing, dirtySourceOptions{topics: requested, scheduled: h.scheduled, bodyCoverage: len(body) > 0, summaryLimits: len(summary) > 0})
		}
	case "page":
		allowed := map[string]bool{}
		for _, key := range []string{"from", "to", "space_id", "agent_uuid", "agent_product", "user", "page", "limit", "orderBy", "order_by", "filters", "keyword", "searchType", "search_type", "input_keyword", "tags", "env", "scene", "username", "trace_id", "projection_context", "metadata_only", "token_nulls_last", "topic_filter_v1", "model_filter_v1", "allow_partial_content", "allow_partial_summaries", "allow_pending_summaries", "allow_directory_rows"} {
			allowed[key] = true
		}
		for key := range r.URL.Query() {
			if !allowed[key] {
				writeJSON(w, 200, readModelUnsupported("unsupported_parameter:"+key))
				return
			}
		}
		var p nativeListParams
		p, err = h.nativeParams(r)
		if err == nil {
			q := r.URL.Query()
			if values, present := q["metadata_only"]; present {
				if len(values) != 1 || (values[0] != "true" && values[0] != "false") {
					err = fmt.Errorf("metadata_only must be true or false")
				} else {
					p.MetadataOnly = values[0] == "true"
				}
			}
			if values, present := q["model_filter_v1"]; present {
				if len(values) != 1 || values[0] == "" || len(values[0]) > 255 || !p.MetadataOnly || p.To-p.From > 31*24*60*60*1000 {
					writeJSON(w, 200, readModelUnsupported("invalid_model_filter"))
					return
				}
				p.ObservationModel = values[0]
			}
			if values, present := q["topic_filter_v1"]; present {
				if len(values) != 1 || !p.MetadataOnly || p.To-p.From > 31*24*60*60*1000 {
					writeJSON(w, 200, readModelUnsupported("invalid_topic_filter"))
					return
				}
				p.Topics, err = parseTopicFilter(values[0])
				if err != nil {
					break
				}
			}
			if values, present := q["allow_partial_content"]; present {
				if len(values) != 1 || values[0] != "true" {
					writeJSON(w, 200, readModelUnsupported("invalid_allow_partial_content"))
					return
				}
				p.AllowPartialContent = true
			}
			if values, present := q["allow_partial_summaries"]; present {
				if len(values) != 1 || values[0] != "true" {
					writeJSON(w, 200, readModelUnsupported("invalid_allow_partial_summaries"))
					return
				}
				p.AllowPartialSummaries = true
			}
			if values, present := q["allow_pending_summaries"]; present {
				if len(values) != 1 || values[0] != "true" {
					writeJSON(w, 200, readModelUnsupported("invalid_allow_pending_summaries"))
					return
				}
				p.AllowPendingSummaries = true
			}
			if values, present := q["allow_directory_rows"]; present {
				if len(values) != 1 || values[0] != "true" {
					writeJSON(w, 200, readModelUnsupported("invalid_allow_directory_rows"))
					return
				}
				p.AllowDirectoryRows = true
			}
			if values, present := q["token_nulls_last"]; present {
				if len(values) != 1 || values[0] != "true" {
					writeJSON(w, 200, readModelUnsupported("invalid_token_nulls_last"))
					return
				}
				p.TokenNullsLast = true
			}
			p.ProjectionContext = q.Get("projection_context")
			p.AgentUUID = q.Get("agent_uuid")
			p.TraceID = q.Get("trace_id")
			p.Keyword = q.Get("keyword")
			p.InputKeyword = q.Get("input_keyword")
			p.Env = q.Get("env")
			p.Scene = q.Get("scene")
			p.Username = q.Get("username")
			if raw := q.Get("filters"); raw != "" {
				d := json.NewDecoder(strings.NewReader(raw))
				d.UseNumber()
				err = d.Decode(&p.Filters)
			}
			if values, exists := q["tags"]; exists {
				p.Tags = values
				if len(values) == 1 && strings.HasPrefix(strings.TrimSpace(values[0]), "[") {
					err = json.Unmarshal([]byte(values[0]), &p.Tags)
				}
			}
			if err == nil {
				if trialPage {
					if !h.admitTrace(ctx, &slot, pageClass(p)) {
						return
					}
					defer slot.release()
				}
				p.scheduledSQL = h.backend.scheduledSQL
				result, err = h.backend.readModelPage(ctx, org, p)
				if trialPage && p.MetadataOnly && err == nil {
					w = &smallTraceResponse{slot: &slot}
				}
			}
		}
	default:
		http.NotFound(w, r)
		return
	}
	if h.scheduled {
		switch slot.classSlots {
		case projectionReads.active:
			// Snapshot rendering may be expensive. Keep bounding responses by
			// class, without charging a shared database slot after the read.
			slot.releaseQuery()
		case projectionWrites.active:
			// Only small receipts can leave the publication lane early.
			if err == nil {
				w = &smallTraceResponse{slot: &slot}
			} else {
				slot.release()
			}
		}
	}
	if err != nil {
		h.writeBackendError(w, err)
		return
	}
	writeJSON(w, 200, result)
}
func decodeReadModelJSON(r *http.Request, v any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, (16<<20)+1))
	if err != nil || len(body) > 16<<20 {
		return fmt.Errorf("invalid read model payload size")
	}
	d := json.NewDecoder(strings.NewReader(string(body)))
	d.DisallowUnknownFields()
	d.UseNumber()
	if err := d.Decode(v); err != nil {
		return fmt.Errorf("invalid read model payload: %w", err)
	}
	var trailing any
	if d.Decode(&trailing) != io.EOF {
		return fmt.Errorf("invalid trailing JSON")
	}
	return nil
}
func (s *oceanBaseStore) beginReadModel(ctx context.Context, readOnly bool) (*sql.Tx, error) {
	isolation := sql.LevelReadCommitted
	if readOnly {
		isolation = sql.LevelRepeatableRead
	}
	return s.db.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: readOnly})
}

func scanReadModelRows(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]map[string]any, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	result := []map[string]any{}
	for rows.Next() {
		values := make([]any, len(columns))
		refs := make([]any, len(columns))
		for i := range values {
			refs[i] = &values[i]
		}
		if err := rows.Scan(refs...); err != nil {
			return nil, err
		}
		row := map[string]any{}
		for i, c := range columns {
			v := values[i]
			if b, ok := v.([]byte); ok {
				v = string(b)
			}
			row[c] = v
		}
		result = append(result, row)
	}
	return result, rows.Err()
}
func (s *oceanBaseStore) traceSourceSnapshot(ctx context.Context, org, space, trace string, compact bool) (any, error) {
	return s.readSourceSnapshot(ctx, org, space, trace, compact, false)
}

func (s *oceanBaseStore) readSourceSnapshot(ctx context.Context, org, space, trace string, compact, recordLimit bool) (any, error) {
	scope := "org_id=? AND space_id=? AND trace_id=?"
	args := []any{org, space, trace}
	if compact {
		scope = "org_id=? AND BINARY org_id=BINARY ? AND space_id=? AND BINARY space_id=BINARY ? AND trace_id=? AND BINARY trace_id=BINARY ?"
		args = []any{org, org, space, space, trace, trace}
	}
	tx, err := s.beginReadModel(ctx, true)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	enabled, generation, err := ingest.ReadProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return readModelUnsupported("projection_maintenance_unavailable"), nil
	}
	var revision, min, max int64
	var sourceUser, sourceProduct string
	var scopeValid bool
	err = tx.QueryRowContext(ctx, "SELECT source_revision,min_timestamp,max_timestamp,user_id,agent_product,scope_valid FROM "+s.readModelTable("trace_sources")+" WHERE "+scope, args...).Scan(&revision, &min, &max, &sourceUser, &sourceProduct, &scopeValid)
	if err == sql.ErrNoRows {
		return readModelUnsupported("source_not_enrolled"), nil
	}
	if err != nil {
		return nil, err
	}
	if compact && !scopeValid {
		return readModelUnsupported("source_scope_unprojectable"), nil
	}
	if compact && revision < 1 {
		return nil, fmt.Errorf("invalid source revision")
	}
	var count, sourceBytes, maxSpanBytes int64
	var bodyUnavailable bool
	capacity := func() (any, error) {
		if !compact {
			return readModelUnsupported("source_snapshot_payload_limit"), nil
		}
		// A transient raw read failure can also prompt a compact attempt.
		// If the full paginated source is still readable, let the worker retry.
		if recordLimit && (count > 100000 || bodyUnavailable) {
			// Never hold a large read snapshot while waiting on the writer.
			// Revalidate both fences before recording an independently measured limit.
			if err := tx.Commit(); err != nil {
				return nil, err
			}
			if _, err := ingest.RecordTraceSummaryLimit(ctx, s.db, s.cfg.TablePrefix, org, space, trace, generation, revision); err != nil {
				return nil, err
			}
		}
		return readModelUnsupported("source_metadata_payload_limit"), nil
	}
	sizeQuery := func(size string) string {
		return "SELECT COUNT(*),COALESCE(SUM(" + size + "),0),COALESCE(MAX(" + size + "),0) FROM " + s.tracesTable() + " WHERE " + scope
	}
	err = tx.QueryRowContext(ctx, sizeQuery(nativeSpanSourceBytesSQL()), args...).Scan(&count, &sourceBytes, &maxSpanBytes)
	if err != nil {
		return nil, err
	}
	if compact && count > 100000 {
		return capacity()
	}
	if count == 0 || count > 100000 {
		return readModelUnsupported("source_empty_or_too_large"), nil
	}
	projection, contract := nativeSpanProjection, "native-trace-source-v1"
	limitReason := "source_snapshot_payload_limit"
	// Only a deterministic refusal by the source-page byte guards can
	// certify an unavailable body at this revision. A compact request
	// by itself does not mean that paged source retrieval would fail.
	bodyUnavailable = sourcePageRawBytesExceeded(sourceBytes, maxSpanBytes)
	if compact {
		limitReason = "source_metadata_payload_limit"
		// A Trace can exceed the raw transport limit while containing only a
		// few KiB of evidence. Bound the DB work separately from Go's budget.
		if sourceBytes < 0 || maxSpanBytes < 0 {
			return readModelUnsupported("source_snapshot_incomplete"), nil
		}
		if sourceBytes > traceWindowSourceByteLimit {
			return capacity()
		}
		if sourceBytes > sourcePageTraceByteLimit {
			ok, err := s.canStripHistoricalBodies(ctx, tx, scope, args)
			if err != nil {
				return nil, err
			}
			if !ok {
				return capacity()
			}
		}
		attributes, payload := historicalSourceMetadataSQL()
		var measuredCount int64
		if err = tx.QueryRowContext(ctx, sizeQuery(spanSourceBytesSQL(attributes, payload)), args...).Scan(&measuredCount, &sourceBytes, &maxSpanBytes); err != nil {
			return nil, err
		}
		if measuredCount != count || sourceBytes < 0 || maxSpanBytes < 0 {
			return readModelUnsupported("source_snapshot_incomplete"), nil
		}
		projection = nativeSpanProjectionCore + "," + attributes + " AS attributes,events,links," + payload + " AS payload"
		contract = "native-trace-source-metadata-v2"
	}
	if sourceBytes > projectionBatchPayloadLimit || maxSpanBytes > traceSpanSourceByteLimit {
		return capacity()
	}
	rows := []map[string]any{}
	wireBytes := 0
	err = scanReadModelRowsEach(ctx, tx, "SELECT "+projection+", "+nativeSpanRevision+" FROM "+s.tracesTable()+" AS trace_span WHERE "+scope+" ORDER BY timestamp,span_id", args, func(row map[string]any) error {
		if err := decodeWindowSpan(row); err != nil {
			return tracePageUnsupported{"source_json_invalid"}
		}
		if err := compactNativeSpan(row); err != nil {
			return err
		}
		size, err := encodedSpanBytes(row)
		if err != nil {
			return err
		}
		wireBytes += size
		if wireBytes > projectionBatchPayloadLimit-4096 {
			return tracePageUnsupported{limitReason}
		}
		rows = append(rows, row)
		return nil
	})
	if unsupported, ok := err.(tracePageUnsupported); ok {
		if unsupported.reason == limitReason {
			return capacity()
		}
		return readModelUnsupported(unsupported.reason), nil
	}
	if err != nil {
		return nil, err
	}
	if int64(len(rows)) != count {
		return readModelUnsupported("source_snapshot_incomplete"), nil
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	result := map[string]any{"supported": true, "source_user_id": sourceUser, "source_agent_product": sourceProduct, "scope_valid": scopeValid, "contract": contract, "trace_id": trace, "source_revision": revision, "maintenance_generation": generation, "span_count": count, "min_timestamp": strconv.FormatInt(min, 10), "max_timestamp": strconv.FormatInt(max, 10), "complete": true, "spans": rows}
	if compact {
		result["body_unavailable"] = bodyUnavailable
	}
	return result, nil
}

type dirtySourceOptions struct {
	topics, bodyCoverage, summaryLimits, scheduled bool
}

func (s *oceanBaseStore) dirtyTraceSources(ctx context.Context, org, space, projectionContext, after string, limit int, requiredSupplement, requiredStatistics string, requirePricing bool, options ...dirtySourceOptions) (any, error) {
	if requiredSupplement != "" && requiredSupplement != traceMetricsSupplementVersion {
		return nil, fmt.Errorf("invalid required_supplement version")
	}
	tx, err := s.beginReadModel(ctx, true)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	enabled, generation, err := ingest.ReadProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	} else if !enabled {
		return readModelUnsupported("projection_maintenance_unavailable"), nil
	}
	statisticsReady := false
	if requiredStatistics != "" {
		if requiredStatistics != traceStatisticsVersion {
			return nil, fmt.Errorf("invalid required_statistics version")
		}
		statisticsReady, err = s.projectorStatisticsReady(ctx, tx)
		if err != nil {
			return nil, err
		}
	}
	if requiredSupplement != "" && !statisticsReady {
		ready, err := ingest.TraceProjectionMetricsVersionReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return nil, err
		}
		if !ready {
			return readModelUnsupported("projection_metrics_version_unavailable"), nil
		}
	}
	join := ""
	if statisticsReady {
		join = " LEFT JOIN " + s.readModelTable("trace_statistics") + " t ON t.org_id=p.org_id AND t.space_id=p.space_id AND t.trace_id=p.trace_id"
	}
	query := "SELECT s.trace_id,s.source_revision FROM " + s.readModelTable("trace_sources") + " s LEFT JOIN " + s.readModelTable("trace_projections") + " p ON p.org_id=s.org_id AND p.space_id=s.space_id AND p.trace_id=s.trace_id" + join + " WHERE s.org_id=? AND s.space_id=? AND (s.scope_valid=FALSE OR s.dirty=TRUE OR p.trace_id IS NULL OR p.source_revision<>s.source_revision OR p.semantics_version<>1 OR p.projection_context<>?"
	args := []any{org, space, projectionContext}
	if statisticsReady {
		query += " OR t.trace_id IS NULL OR t.source_revision<>p.source_revision OR BINARY t.projection_context<>BINARY p.projection_context OR p.statistics_receipt_v1 IS NULL OR BINARY t.receipt<>BINARY p.statistics_receipt_v1"
	} else if requiredSupplement != "" {
		// Supplements can be populated incrementally without invalidating ready
		// Trace/Session summaries or changing their source revisions. COALESCE
		// includes absent JSON paths; JSON null also differs from the version.
		query += " OR BINARY COALESCE(p.metrics_version_v1,'')<>BINARY ?"
		args = append(args, requiredSupplement)
	}
	topicsReady := false
	if len(options) > 0 && options[0].topics {
		topicsReady, err = ingest.TraceProjectionTopicsReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return nil, err
		}
		if topicsReady {
			query += " OR p." + ingest.TraceProjectionTopicsMaskColumn + " IS NULL"
		}
	}
	if requirePricing {
		// A present JSON null is a deliberate precision/size decline. It must
		// not put a source back in the projector's dirty queue on every sweep.
		var ready bool
		if len(options) > 0 && options[0].scheduled {
			ready, err = ingest.TraceProjectorWindowReady(ctx, tx, s.cfg.TablePrefix)
		} else {
			ready, err = ingest.TraceProjectionMetricsWindowColumnsReady(ctx, tx, s.cfg.TablePrefix)
		}
		if err != nil {
			return nil, err
		}
		if ready {
			query += " OR JSON_CONTAINS(p." + ingest.TraceProjectionRowKeysColumn + ",JSON_QUOTE('_pricingInventoryV1'))=0"
			// Upgrade only unproven projections from older publishers. Both
			// true (source cap) and false (ordinary projection cut) are receipts.
			// Never rescan raw bodies or decode every row_json on an idle sweep.
			if len(options) > 0 && options[0].bodyCoverage {
				contentReady, err := ingest.TraceContentColumnReady(ctx, tx, s.cfg.TablePrefix)
				if err != nil {
					return nil, err
				}
				if contentReady {
					query += " OR JSON_CONTAINS(p." + ingest.TraceProjectionRowKeysColumn + ",JSON_QUOTE('_contentComplete'))=0"
					query += " OR (p." + ingest.TraceContentCompleteColumn + "=0 AND JSON_CONTAINS(p." + ingest.TraceProjectionRowKeysColumn + ",JSON_QUOTE('_bodyUnavailable'))=0)"
				}
			}
		} else {
			query += " OR JSON_CONTAINS_PATH(p.row_json,'one','$._pricingInventoryV1')=0"
		}
	}
	query += ")"
	// Keep the same summary exclusions, cursor comparison, binary order
	// and lookahead for the source prefix and the full reconciliation scan.
	suffix := ""
	var suffixArgs []any
	limitsReady := false
	if len(options) > 0 && options[0].summaryLimits {
		limitsReady, err = ingest.TraceSummaryLimitReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return nil, err
		}
		if limitsReady {
			suffix += " AND NOT (" + summaryLimitSQL + ")"
			suffixArgs = append(suffixArgs, generation)
		}
	}
	suffix += " AND s.trace_id>? ORDER BY BINARY s.trace_id LIMIT ?"
	suffixArgs = append(suffixArgs, after, limit+1)
	var rows []map[string]any
	if s.isolatedSQL && statisticsReady {
		// Read the first *unfiltered* source keys after exclusions. The
		// projection and statistics joins cannot remove an invalid-scope or
		// dirty key. A single clean key (including the lookahead) makes this
		// proof inconclusive: it may be stale for any of the other reasons.
		// Reconcile the entire page from the original cursor in this snapshot.
		probe := "SELECT s.trace_id,s.source_revision,(s.scope_valid=FALSE OR s.dirty=TRUE) AS source_pending FROM " + s.readModelTable("trace_sources") + " s WHERE s.org_id=? AND s.space_id=?" + suffix
		rows, err = scanReadModelRows(ctx, tx, probe, append([]any{org, space}, suffixArgs...)...)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			pending, e := asInt64(row["source_pending"])
			if e != nil || pending != 1 {
				rows = nil
				break
			}
			delete(row, "source_pending")
		}
	}
	if rows == nil {
		rows, err = scanReadModelRows(ctx, tx, query+suffix, append(args, suffixArgs...)...)
		if err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}
	cursor := ""
	if len(rows) > 0 {
		cursor = fmt.Sprint(rows[len(rows)-1]["trace_id"])
	}
	result := map[string]any{"supported": true, "data": rows, "has_more": hasMore, "next_cursor": cursor}
	if limitsReady {
		result["summary_limit_version"] = "v1"
	}
	if requiredSupplement != "" {
		result["required_supplement"] = requiredSupplement
	}
	if topicsReady {
		result["required_topics"] = "v1"
	}
	if statisticsReady {
		result["required_statistics"] = traceStatisticsVersion
	}
	return result, nil
}
func (s *oceanBaseStore) publishTraceProjection(ctx context.Context, org string, p traceProjection) (any, error) {
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	fence, err := ingest.BeginProjectionWrite(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	enabled, generation := fence.State()
	if !enabled {
		return readModelUnsupported("projection_maintenance_unavailable"), nil
	}
	writer := projectionWriter{tx: tx}
	if s.traceDeletionEnabled && fence.Optimistic() && p.MaintenanceGeneration == generation {
		writer.deletionLocks, err = fence.LockTargets(ctx, org, []ingest.TraceProjectionTarget{{SpaceID: p.SpaceID, AgentID: p.AgentUUID, TraceID: p.TraceID}})
		if err != nil {
			return nil, err
		}
	}
	receipt, err := s.publishTraceProjectionInTx(ctx, &writer, org, p, generation)
	if err != nil {
		return nil, err
	}
	if receipt["published"] != true {
		return receipt, nil
	}
	if err := fence.Commit(ctx); err != nil {
		return nil, err
	}
	return receipt, nil
}

// The caller must validate the maintenance fence in this write transaction.
// Single and batch publication use the identical source scope/revision CAS.
func (s *oceanBaseStore) publishTraceProjectionInTx(ctx context.Context, w *projectionWriter, org string, p traceProjection, generation int64, statisticsCapability ...bool) (map[string]any, error) {
	if p.MaintenanceGeneration != generation {
		return readModelUnsupported("maintenance_generation_changed"), nil
	}
	if s.traceDeletionEnabled {
		var allowed bool
		if w.deletionLocks != nil {
			target := ingest.TraceProjectionTarget{SpaceID: p.SpaceID, AgentID: p.AgentUUID, TraceID: p.TraceID}
			allowed = w.deletionLocks.Allows(w.tx, s.cfg.TablePrefix, org, target, p.SourceRevision)
		} else {
			var err error
			allowed, err = ingest.TraceProjectionWriteAllowed(ctx, w.tx, s.cfg.TablePrefix, org, p.SpaceID, p.AgentUUID, p.TraceID, p.SourceRevision)
			if err != nil {
				return nil, err
			}
		}
		if !allowed {
			return readModelUnsupported("trace_deletion_fence_changed"), nil
		}
	}
	var revision int64
	var sourceUser, sourceProduct string
	var scopeValid bool
	err := w.source(ctx, "SELECT source_revision,user_id,agent_product,scope_valid FROM "+s.readModelTable("trace_sources")+" WHERE org_id=? AND space_id=? AND trace_id=? FOR UPDATE", org, p.SpaceID, p.TraceID, &revision, &sourceUser, &sourceProduct, &scopeValid)
	if err == sql.ErrNoRows {
		return readModelUnsupported("source_not_enrolled"), nil
	}
	if err != nil {
		return nil, err
	}
	if !scopeValid || p.UserID != sourceUser || p.AgentProduct != sourceProduct {
		return readModelUnsupported("source_scope_unprojectable"), nil
	}
	if revision != p.SourceRevision {
		return readModelUnsupported("source_revision_changed"), nil
	}
	scenes, _ := json.Marshal(p.SceneValues)
	if p.SceneValues == nil {
		scenes = []byte("[]")
	}
	tags, _ := json.Marshal(p.Tags)
	if p.Tags == nil {
		tags = []byte("[]")
	}
	startNS, endNS, err := projectionTimes(p)
	if err != nil {
		return nil, err
	}
	columns := []string{"source_revision", "semantics_version", "projection_context", "start_ns", "end_ns", "agent_uuid", "agent_product", "user_id", "period", "duration", "status", "node_count", "environment", "scene", "scene_values_json", "username", "session_id", "name", "model", "search_text", "input_text", "output_text", "tags_json", "row_json", "preview_json"}
	args := []any{org, p.SpaceID, p.TraceID, p.SourceRevision, p.SemanticsVersion, p.ProjectionContext, startNS, endNS, p.AgentUUID, p.AgentProduct, p.UserID, p.Period, p.Duration, p.Status, p.NodeCount, p.Environment, p.Scene, string(scenes), p.Username, p.SessionID, p.Name, p.Model, p.SearchText, p.InputText, p.OutputText, string(tags), string(p.Row), string(p.Preview)}
	updates := []string{}
	for _, column := range columns {
		updates = append(updates, column+"=VALUES("+column+")")
	}
	query := "INSERT INTO " + s.readModelTable("trace_projections") + " (org_id,space_id,trace_id," + strings.Join(columns, ",") + ") VALUES (" + strings.TrimSuffix(strings.Repeat("?,", len(args)), ",") + ") ON DUPLICATE KEY UPDATE " + strings.Join(updates, ",")
	if err := w.exec(ctx, query, args...); err != nil {
		return nil, err
	}
	if err := s.publishStatistics(ctx, w, org, p, statisticsCapability...); err != nil {
		return nil, err
	}
	if w.stmts != nil {
		w.published = append(w.published, p.SpaceID, p.TraceID, p.SourceRevision)
	} else if _, err := w.tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_sources")+" SET dirty=FALSE WHERE org_id=? AND space_id=? AND trace_id=? AND source_revision=?", org, p.SpaceID, p.TraceID, p.SourceRevision); err != nil {
		return nil, err
	}
	return map[string]any{"supported": true, "published": true, "source_revision": revision, "maintenance_generation": generation}, nil
}

const traceBackfillChunkLimit = 25
const traceBackfillWorkBudget = 2 * time.Second

type traceBackfillProgress struct {
	after      string
	complete   bool
	enrolled   int
	generation int64
}

func (p traceBackfillProgress) response() map[string]any {
	return map[string]any{"supported": true, "after_trace_id": p.after, "complete": p.complete, "enrolled": p.enrolled}
}

// A completed coverage cursor is a read-only fact in the same RR snapshot as
// the maintenance fence. Empty worker polls need not queue behind raw writers.
func (s *oceanBaseStore) completedTraceBackfill(ctx context.Context, org, space string) (traceBackfillProgress, string, error) {
	progress := traceBackfillProgress{}
	tx, err := s.beginReadModel(ctx, true)
	if err != nil {
		return progress, "", err
	}
	defer tx.Rollback()
	enabled, generation, err := ingest.ReadProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return progress, "", err
	}
	if !enabled {
		return progress, "projection_maintenance_unavailable", nil
	}
	progress.generation = generation
	err = tx.QueryRowContext(ctx, "SELECT after_trace_id,complete FROM "+s.readModelTable("trace_projection_coverage")+" WHERE org_id=? AND space_id=?", org, space).Scan(&progress.after, &progress.complete)
	if err == sql.ErrNoRows {
		return progress, "", nil
	}
	if err != nil {
		return progress, "", err
	}
	if progress.complete {
		err = tx.Commit()
	}
	return progress, "", err
}

func (s *oceanBaseStore) backfillTraceSources(ctx context.Context, org, space string, limit int) (any, error) {
	if limit < 1 || limit > 500 {
		return nil, fmt.Errorf("invalid backfill limit")
	}
	started := time.Now()
	progress, reason, err := s.completedTraceBackfill(ctx, org, space)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		return readModelUnsupported(reason), nil
	}
	for !progress.complete && progress.enrolled < limit {
		chunkLimit := limit - progress.enrolled
		if chunkLimit > traceBackfillChunkLimit {
			chunkLimit = traceBackfillChunkLimit
		}
		chunk, reason, err := s.backfillTraceSourceChunk(ctx, org, space, progress.generation, chunkLimit)
		if err != nil {
			return nil, err
		}
		if reason != "" {
			return readModelUnsupported(reason), nil
		}
		progress.after, progress.complete = chunk.after, chunk.complete
		progress.enrolled += chunk.enrolled
		// Only committed work is reported. The budget is checked outside the
		// transaction, so a cursor can never jump past rolled-back sources.
		if time.Since(started) >= traceBackfillWorkBudget {
			break
		}
	}
	return progress.response(), nil
}

func (s *oceanBaseStore) backfillTraceSourceChunk(ctx context.Context, org, space string, generation int64, limit int) (traceBackfillProgress, string, error) {
	progress := traceBackfillProgress{generation: generation}
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return progress, "", err
	}
	defer tx.Rollback()
	enabled, currentGeneration, err := ingest.LockProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return progress, "", err
	}
	if !enabled {
		return progress, "projection_maintenance_unavailable", nil
	}
	if currentGeneration != generation {
		return progress, "maintenance_generation_changed", nil
	}
	coverage := s.readModelTable("trace_projection_coverage")
	if _, err := tx.ExecContext(ctx, "INSERT IGNORE INTO "+coverage+" (org_id,space_id) VALUES (?,?)", org, space); err != nil {
		return progress, "", err
	}
	if err := tx.QueryRowContext(ctx, "SELECT after_trace_id,complete FROM "+coverage+" WHERE org_id=? AND space_id=? FOR UPDATE", org, space).Scan(&progress.after, &progress.complete); err != nil {
		return progress, "", err
	}
	if !progress.complete {
		rows, err := scanReadModelRows(ctx, tx, "SELECT trace_id,MIN(timestamp) AS min_timestamp,MAX(timestamp) AS max_timestamp,MIN(user_id) AS user_id,MIN(agent_product) AS agent_product,(COUNT(DISTINCT BINARY user_id)=1 AND MIN(user_id)<>'' AND COUNT(DISTINCT BINARY agent_product)=1 AND MIN(agent_product)<>'') AS scope_valid FROM "+s.tracesTable()+" WHERE org_id=? AND space_id=? AND trace_id>? GROUP BY trace_id ORDER BY trace_id LIMIT ?", org, space, progress.after, limit)
		if err != nil {
			return progress, "", err
		}
		// Ingest and publication take this same fence before changing source
		// revisions. Validate the complete bounded page, then lock/upsert all of
		// its sources in one statement instead of two round trips per Trace.
		values := make([]any, 0, len(rows)*8)
		placeholders := make([]string, 0, len(rows))
		after := progress.after
		for _, row := range rows {
			id := fmt.Sprint(row["trace_id"])
			if !readModelTraceID.MatchString(id) || id <= after {
				return progress, "", fmt.Errorf("invalid historical trace_id")
			}
			min, minErr := asInt64(row["min_timestamp"])
			max, maxErr := asInt64(row["max_timestamp"])
			user, userOK := row["user_id"].(string)
			product, productOK := row["agent_product"].(string)
			valid, validOK := row["scope_valid"].(bool)
			if !validOK {
				value, err := asInt64(row["scope_valid"])
				validOK = err == nil && (value == 0 || value == 1)
				valid = value == 1
			}
			if minErr != nil || maxErr != nil || min < 0 || max < min || !userOK || !productOK || !validOK {
				return progress, "", fmt.Errorf("invalid historical trace summary")
			}
			placeholders = append(placeholders, "(?,?,?,1,?,?,?,?,?,TRUE)")
			values = append(values, org, space, id, min, max, user, product, valid)
			after = id
		}
		if len(rows) > 0 {
			// New sources begin at revision 1, exactly matching the former
			// revision-0 placeholder plus increment. Existing sources advance
			// exactly once; stale publishers still fail their revision CAS.
			query := "INSERT INTO " + s.readModelTable("trace_sources") + " (org_id,space_id,trace_id,source_revision,min_timestamp,max_timestamp,user_id,agent_product,scope_valid,dirty) VALUES " + strings.Join(placeholders, ",") + " ON DUPLICATE KEY UPDATE source_revision=source_revision+1,dirty=TRUE,min_timestamp=VALUES(min_timestamp),max_timestamp=VALUES(max_timestamp),user_id=VALUES(user_id),agent_product=VALUES(agent_product),scope_valid=VALUES(scope_valid)"
			if _, err := tx.ExecContext(ctx, query, values...); err != nil {
				return progress, "", err
			}
			if s.traceDeletionEnabled {
				traceIDs := make([]string, 0, len(rows))
				for _, row := range rows {
					traceIDs = append(traceIDs, fmt.Sprint(row["trace_id"]))
				}
				if err := ingest.RepairTraceProjectionRevisionFloors(ctx, tx, s.cfg.TablePrefix, org, space, traceIDs); err != nil {
					return progress, "", err
				}
			}
			progress.after, progress.enrolled = after, len(rows)
		}
		progress.complete = len(rows) < limit
		if _, err := tx.ExecContext(ctx, "UPDATE "+coverage+" SET after_trace_id=?,complete=? WHERE org_id=? AND space_id=?", progress.after, progress.complete, org, space); err != nil {
			return progress, "", err
		}
	}
	if err := tx.Commit(); err != nil {
		return progress, "", err
	}
	return progress, "", nil
}

func readModelWhere(org string, p nativeListParams) (string, []any, error) {
	if !projectionContextPattern.MatchString(p.ProjectionContext) {
		return "", nil, tracePageUnsupported{"projection_context_required"}
	}
	if p.SpaceID == "" || p.AgentUUID == "" || len(p.AgentUUID) > 255 || len(p.User) > 255 || len(p.AgentProduct) > 255 || len(p.SpaceID) > 255 {
		return "", nil, tracePageUnsupported{"canonical_agent_uuid_required"}
	}
	if p.SessionID != "" || len(p.TraceIDs) > 0 || len(p.SessionIDs) > 0 || len(p.Fields) > 0 {
		return "", nil, tracePageUnsupported{"unsupported_scope_or_fields"}
	}
	if p.Page < 1 || p.Limit < 1 || p.Limit > 200 || p.Page > 1000000 || p.From < 0 || p.To <= p.From || p.To > math.MaxInt64/1000000 {
		return "", nil, tracePageUnsupported{"unsupported_page_or_window"}
	}
	where := []string{"p.org_id=?", "p.space_id=?", "p.agent_uuid=?", "p.start_ns>=?", "p.start_ns<?", "BINARY p.agent_uuid=BINARY ?"}
	args := []any{org, p.SpaceID, p.AgentUUID, p.From * 1000000, p.To * 1000000, p.AgentUUID}
	if len(p.unavailableSummaries) > 0 {
		// Also applies to the unfiltered window, literal hit set, body coverage
		// and facets. A superseded projection is never evidence for this page.
		where = append(where, "p.trace_id NOT IN ("+placeholders(len(p.unavailableSummaries))+")")
		for _, id := range p.unavailableSummaries {
			args = append(args, id)
		}
	}
	equal := func(column, value string) {
		if value != "" {
			where = append(where, "BINARY p."+column+"=BINARY ?")
			args = append(args, value)
		}
	}
	if p.ObservationModel != "" {
		// The displayed model is only the first non-null value. The predicate
		// must include child Spans as well, within the same source revision.
		encoded, _ := json.Marshal(p.ObservationModel)
		where = append(where, "(CASE WHEN p.node_count=1 THEN BINARY p.model=BINARY ? ELSE JSON_CONTAINS(p."+ingest.TraceProjectionModelsColumn+",?) END)")
		args = append(args, p.ObservationModel, string(encoded))
	}
	if p.Topics != nil {
		clause, bindings := p.Topics.predicate()
		where = append(where, clause)
		args = append(args, bindings...)
	}
	equal("agent_product", p.AgentProduct)
	equal("user_id", p.User)
	equal("environment", p.Env)
	equal("username", p.Username)
	if p.AllowPartialContent && (p.Env != "" || p.Username != "") {
		// The environment and username indexes end in millisecond period.
		// projectionTimes verifies period == start_ns/1e6 on publication.
		// Keep the precise start_ns predicate above as the source of truth.
		where = append(where, "p.period>=?", "p.period<?")
		args = append(args, p.From, p.To)
	}
	if p.TraceID != "" {
		where = append(where, "BINARY p.trace_id=BINARY ?")
		args = append(args, p.TraceID)
	}
	if p.Scene != "" {
		value, _ := json.Marshal(p.Scene)
		where = append(where, "JSON_CONTAINS(p.scene_values_json,?)")
		args = append(args, string(value))
	}
	if len(p.Tags) > 0 {
		clauses := []string{}
		for _, tag := range p.Tags {
			value, _ := json.Marshal(tag)
			clauses = append(clauses, "JSON_CONTAINS(p.tags_json,?)")
			args = append(args, string(value))
		}
		where = append(where, "("+strings.Join(clauses, " OR ")+")")
	}

	// Python sends its exact .lower() normalization. BINARY LOCATE preserves
	// literal %, _, slash and unicode characters rather than LIKE/collation rules.
	if p.Keyword != "" {
		column := "search_text"
		switch p.SearchType {
		case "", "traceId":
			column = "trace_id"
		case "input":
			column = "input_text"
		case "output":
			column = "output_text"
		default:
			return "", nil, tracePageUnsupported{"unsupported_search_type"}
		}
		where = append(where, "LOCATE(BINARY ?,BINARY p."+column+")>0")
		args = append(args, p.Keyword)
	}
	if p.InputKeyword != "" {
		where = append(where, "LOCATE(BINARY ?,BINARY p.input_text)>0")
		args = append(args, p.InputKeyword)
	}
	columns := map[string]string{"duration": "duration", "duration_ms": "duration", "latency": "duration", "node_count": "node_count", "nodeCount": "node_count", "span_count": "node_count", "status_code": "status", "status": "status", "userId": "username", "environment": "environment", "name": "name", "period": "period", "trace_id": "trace_id"}
	for _, filter := range p.Filters {
		if filter.Field == "total_tokens" || filter.Field == "attributes.gen_ai.usage.total_tokens" {
			// Session helper tool-only zero and canonical unknown both fail a
			// positive minimum. No such equivalence is claimed for =0/IS_NULL.
			number, err := strconv.ParseInt(fmt.Sprint(filter.Value), 10, 64)
			if err != nil || filter.Op != ">=" || number < 100 || number > 9007199254740991 {
				return "", nil, tracePageUnsupported{"unsupported_token_minimum"}
			}
			where = append(where, "p."+sessionTokenGeneratedValueColumn+">=?")
			args = append(args, number)
			continue
		}
		column, ok := columns[filter.Field]
		if !ok {
			return "", nil, tracePageUnsupported{"unsupported_filter_field:" + filter.Field}
		}
		if filter.Op == "IS_NULL" || filter.Op == "is_null" || filter.Op == "IS_NOT_NULL" || filter.Op == "is_not_null" {
			op := " IS NULL"
			if filter.Op == "IS_NOT_NULL" || filter.Op == "is_not_null" {
				op = " IS NOT NULL"
			}
			where = append(where, "p."+column+op)
			continue
		}
		op := map[string]string{"eq": "=", "ne": "<>", "neq": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=", "=": "=", "!=": "<>", ">": ">", ">=": ">=", "<": "<", "<=": "<="}[filter.Op]
		if op == "" {
			return "", nil, tracePageUnsupported{"unsupported_filter_operator"}
		}
		if filter.Value == nil {
			if op != "=" && op != "<>" {
				where = append(where, "FALSE")
				continue
			}
			nullOp := " IS NULL"
			if op == "<>" {
				nullOp = " IS NOT NULL"
			}
			where = append(where, "p."+column+nullOp)
			continue
		}
		var value any
		if column == "name" || column == "model" || column == "trace_id" || column == "username" || column == "environment" {
			text, ok := filter.Value.(string)
			if !ok || !(op == "=" || op == "<>") {
				return "", nil, tracePageUnsupported{"unsupported_string_filter"}
			}
			value = text
		} else {
			text := fmt.Sprint(filter.Value)
			if column == "status" {
				if code, ok := map[string]string{"OK": "1", "ERROR": "2", "UNSET": "0"}[strings.ToUpper(text)]; ok {
					text = code
				}
			}
			number, err := strconv.ParseFloat(text, 64)
			if err != nil || math.IsNaN(number) || math.IsInf(number, 0) || math.Abs(number) > 9007199254740991 {
				return "", nil, tracePageUnsupported{"unsupported_numeric_precision"}
			}
			if column != "duration" && number != math.Trunc(number) {
				return "", nil, tracePageUnsupported{"unsupported_integer_operand"}
			}
			value = number
		}
		expr := "p." + column + op + "?"
		if column == "name" || column == "model" || column == "trace_id" || column == "username" || column == "environment" {
			expr = "BINARY p." + column + op + "BINARY ?"
		}
		if op == "<>" {
			expr = "(p." + column + " IS NULL OR " + expr + ")"
		}
		where = append(where, expr)
		args = append(args, value)
	}
	return strings.Join(where, " AND "), args, nil
}
func readModelOrder(order string, tokenNullsLast bool) (string, error) {
	if order == "" {
		if tokenNullsLast {
			return "", tracePageUnsupported{"unsupported_order"}
		}
		return "p.start_ns DESC,p.trace_id DESC", nil
	}
	direction := "ASC"
	field := order
	if strings.HasPrefix(field, "-") {
		direction = "DESC"
		field = strings.TrimPrefix(field, "-")
	}
	for _, suffix := range []string{".desc", ".asc", ":desc", ":asc"} {
		if strings.HasSuffix(field, suffix) {
			direction = strings.ToUpper(suffix[1:])
			field = strings.TrimSuffix(field, suffix)
		}
	}
	parts := strings.Fields(field)
	if len(parts) == 2 {
		field = parts[0]
		direction = strings.ToUpper(parts[1])
	}
	if direction != "ASC" && direction != "DESC" {
		return "", tracePageUnsupported{"unsupported_order"}
	}
	tokenOrder := field == "total_tokens" || field == "attributes.gen_ai.usage.total_tokens"
	if tokenOrder != tokenNullsLast {
		return "", tracePageUnsupported{"unsupported_order"}
	}
	if tokenOrder {
		// Session totals use zero when there are no billable calls. The trace
		// contract reports unknown in that case and preserves a reported zero.
		value := "CASE WHEN p." + sessionTokenGeneratedBillableColumn + "=1 THEN p." + sessionTokenGeneratedValueColumn + " ELSE NULL END"
		return "(" + value + " IS NULL) ASC," + value + " " + direction + ",BINARY p.trace_id " + direction, nil
	}
	column := map[string]string{"start_time_unix_nano": "start_ns", "end_time_unix_nano": "end_ns", "period": "period", "duration": "duration", "duration_ms": "duration", "node_count": "node_count", "span_count": "node_count", "trace_id": "trace_id"}[field]
	if column == "" {
		return "", tracePageUnsupported{"unsupported_order"}
	}
	if column == "start_ns" {
		// start_ns is NOT NULL. A redundant null-rank expression forces a
		// top-N sort instead of an ordered idx_projection_agent_period scan.
		return "p.start_ns " + direction + ",p.trace_id " + direction, nil
	}
	return "(p." + column + " IS NULL) " + direction + ",p." + column + " " + direction + ",p.trace_id " + direction, nil
}

// readModelWindowParams preserves authorization and the frozen source window,
// while removing business predicates for the independent facets total contract.
func readModelWindowParams(p nativeListParams) (nativeListParams, bool) {
	filtered := p.ObservationModel != "" || p.Topics != nil || p.Keyword != "" || p.InputKeyword != "" || len(p.Tags) > 0 || p.Env != "" || p.Scene != "" || p.Username != "" || len(p.Filters) > 0 || p.TraceID != "" || len(p.TraceIDs) > 0 || p.SessionID != "" || len(p.SessionIDs) > 0
	p.ObservationModel = ""
	p.Topics = nil
	p.Keyword = ""
	p.InputKeyword = ""
	p.SearchType = ""
	p.Tags = nil
	p.Env = ""
	p.Scene = ""
	p.Username = ""
	p.Filters = nil
	p.TraceID = ""
	p.TraceIDs = nil
	p.SessionID = ""
	p.SessionIDs = nil
	return p, filtered
}

// v1 binds the compact snapshot's capacity policy to a maintenance generation
// and source revision. NULL (including an upgraded legacy row) is not proof.
const dirtySummarySQL = "s.scope_valid=TRUE AND s.dirty=TRUE AND s.source_revision>0"
const matchingSummaryLimitSQL = "s.summary_limit_v1 IS NOT NULL AND BINARY s.summary_limit_v1=BINARY CONCAT(?,':',s.source_revision)"
const summaryLimitSQL = dirtySummarySQL + " AND " + matchingSummaryLimitSQL

const maxPageSummaryExclusions = 200

type summaryGaps struct {
	ids              []string
	pending, limited bool
	limitedIDs       map[string]bool
}

// Only a versioned, dirty source can be temporarily unavailable. Use the
// identical current/prior scope predicate as the coverage count. An invalid
// scope, a clean projection with a context mismatch or a missing clean row
// makes the counts differ and forces the existing preparation path.
func (s *oceanBaseStore) pageSummaryGaps(ctx context.Context, tx *sql.Tx, scope string, args []any, generation, stale int64, allowPending bool) (summaryGaps, error) {
	ready, err := ingest.TraceSummaryLimitReady(ctx, tx, s.cfg.TablePrefix)
	if err != nil || !ready {
		return summaryGaps{}, err
	}
	query := "SELECT s.trace_id, CASE WHEN " + matchingSummaryLimitSQL + " THEN 'limited' ELSE 'pending' END AS gap_kind" + scope + " AND " + dirtySummarySQL + " LIMIT ?"
	params := append([]any{generation}, args...)
	rows, err := scanReadModelRows(ctx, tx, query, append(params, maxPageSummaryExclusions+1)...)
	if err != nil || int64(len(rows)) != stale {
		return summaryGaps{}, err
	}
	gaps := summaryGaps{limitedIDs: make(map[string]bool)}
	for _, row := range rows {
		id, ok := row["trace_id"].(string)
		if !ok || !readModelTraceID.MatchString(id) {
			return summaryGaps{}, nil
		}
		switch row["gap_kind"] {
		case "limited":
			gaps.limited = true
			gaps.limitedIDs[id] = true
		case "pending":
			if !allowPending {
				return summaryGaps{}, nil
			}
			gaps.pending = true
		default:
			return summaryGaps{}, nil
		}
		gaps.ids = append(gaps.ids, id)
	}
	return gaps, nil
}

func (s *oceanBaseStore) readModelPage(ctx context.Context, org string, p nativeListParams) (any, error) {
	if p.AllowPendingSummaries && (!p.AllowPartialSummaries || p.AgentUUID == "" || p.AgentProduct == "") {
		return readModelUnsupported("pending_summaries_require_scoped_partial_list"), nil
	}
	if p.AllowPartialSummaries && (!p.MetadataOnly || hasLiteralContentPredicate(p) && !p.AllowPartialContent) {
		return readModelUnsupported("partial_summaries_require_bounded_list"), nil
	}
	if p.AllowPartialContent && (!p.MetadataOnly || !hasLiteralContentPredicate(p)) {
		return readModelUnsupported("partial_content_requires_metadata_literal_search"), nil
	}
	where, args, err := readModelWhere(org, p)
	if e, ok := err.(tracePageUnsupported); ok {
		return readModelUnsupported(e.reason), nil
	}
	if err != nil {
		return nil, err
	}
	order, err := readModelOrder(p.OrderBy, p.TokenNullsLast)
	if e, ok := err.(tracePageUnsupported); ok {
		return readModelUnsupported(e.reason), nil
	}
	if err != nil {
		return nil, err
	}
	tx, err := s.beginReadModel(ctx, true)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	enabled, generation, err := ingest.ReadProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	} else if !enabled {
		return readModelUnsupported("projection_maintenance_unavailable"), nil
	}
	_, filtered := readModelWindowParams(p)
	batchList := p.scheduledSQL && p.MetadataOnly && p.Page == 1 && !filtered
	var ready bool
	if batchList {
		ready, err = ingest.TracePageSummaryColumnsReady(ctx, tx, s.cfg.TablePrefix)
	} else {
		ready, err = ingest.TraceProjectionSummaryColumnsReady(ctx, tx, s.cfg.TablePrefix)
	}
	if err != nil {
		return nil, err
	} else if !ready {
		return readModelUnsupported("projection_summary_columns_unavailable"), nil
	}
	if p.Topics != nil {
		ready, err := ingest.TraceProjectionTopicsReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return nil, err
		}
		if !ready {
			return readModelUnsupported("topic_columns_unavailable"), nil
		}
	}
	if p.ObservationModel != "" {
		if ready, err := ingest.TraceProjectionModelsReady(ctx, tx, s.cfg.TablePrefix); err != nil {
			return nil, err
		} else if !ready {
			return readModelUnsupported("model_column_unavailable"), nil
		}
	}
	usesTokens := p.TokenNullsLast
	for _, filter := range p.Filters {
		usesTokens = usesTokens || filter.Field == "total_tokens" || filter.Field == "attributes.gen_ai.usage.total_tokens"
	}
	if usesTokens {
		ready, reason, err := s.sessionTokenGeneratedCapability(ctx, tx)
		if err != nil {
			return nil, err
		}
		if !ready {
			return readModelUnsupported(reason), nil
		}
	}
	var covered bool
	err = tx.QueryRowContext(ctx, "SELECT complete FROM "+s.readModelTable("trace_projection_coverage")+" WHERE org_id=? AND space_id=?", org, p.SpaceID).Scan(&covered)
	if err == sql.ErrNoRows || err == nil && !covered {
		return readModelUnsupported("historical_coverage_incomplete"), nil
	}
	if err != nil {
		return nil, err
	}
	sources := s.readModelTable("trace_sources")
	projections := s.readModelTable("trace_projections")
	var stale, boundary, incompleteContent int64
	requireContent := readModelContentRequired(p)
	generatedContent, contentStrategy, err := s.contentCoverageCapability(ctx, tx, requireContent)
	if err != nil {
		return nil, err
	}
	contentCoverage := projectionIncompleteContentSQL(requireContent, generatedContent)
	if p.AllowPartialContent {
		ready, err := ingest.TraceProjectionRowKeysReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return nil, err
		}
		if !ready {
			return readModelUnsupported("content_keys_unavailable"), nil
		}
		contentCoverage = projectionContentCountSQL(projectionUnprovenLiteralContent(generatedContent))
	}
	// Only a complete projection can prove a negative. Keep this check in
	// the same snapshot and before any user predicate, count or pagination.
	countCandidates, missingProof := "", ""
	var missing []string
	if p.Topics != nil {
		missing = append(missing, "p."+ingest.TraceProjectionTopicsMaskColumn+" IS NULL", "p."+ingest.TraceProjectionTopicsMaskColumn+"<0")
	}
	if p.ObservationModel != "" {
		missing = append(missing, "p."+ingest.TraceProjectionModelsColumn+" IS NULL")
	}
	if len(missing) > 0 {
		countCandidates = "COUNT(*),"
		missingProof = " OR (BINARY p.agent_uuid=BINARY ? AND (" + strings.Join(missing, " OR ") + "))"
	}
	coverageSQL := "SELECT " + countCandidates + `COALESCE(SUM(CASE WHEN s.scope_valid=FALSE OR s.dirty=TRUE OR p.trace_id IS NULL OR p.source_revision<>s.source_revision OR p.semantics_version<>1 OR p.projection_context<>?` + missingProof + ` THEN 1 ELSE 0 END),0),COALESCE(SUM(CASE WHEN s.min_timestamp<? OR s.max_timestamp>=? THEN 1 ELSE 0 END),0),` + contentCoverage
	coverageScope := ` FROM ` + sources + ` s LEFT JOIN ` + projections + ` p ON p.org_id=s.org_id AND p.space_id=s.space_id AND p.trace_id=s.trace_id WHERE s.org_id=? AND s.space_id=? AND ((s.min_timestamp<? AND s.max_timestamp>=?) OR (p.period>=? AND p.period<?))`
	from, to := p.From*1000000, p.To*1000000
	coverageArgs := []any{p.ProjectionContext}
	if missingProof != "" {
		coverageArgs = append(coverageArgs, p.AgentUUID)
	}
	coverageArgs = append(coverageArgs, from, to)
	if requireContent {
		coverageArgs = append(coverageArgs, p.AgentUUID)
	}
	scopeArgs := []any{org, p.SpaceID, to, from, p.From, p.To}
	// A correction can move a source to a new physical authorization scope
	// while the prior projection still belongs to the old scope. Coverage must
	// include both complete scope tuples before Agent matching; otherwise the
	// old caller can receive a dirty row, and the new caller a false empty page.
	if p.User != "" || p.AgentProduct != "" {
		currentScope, priorScope := []string{}, []string{"p.trace_id IS NOT NULL"}
		currentArgs, priorArgs := []any{}, []any{}
		if p.User != "" {
			currentScope = append(currentScope, "BINARY s.user_id=BINARY ?")
			priorScope = append(priorScope, "BINARY p.user_id=BINARY ?")
			currentArgs = append(currentArgs, p.User)
			priorArgs = append(priorArgs, p.User)
		}
		if p.AgentProduct != "" {
			currentScope = append(currentScope, "BINARY s.agent_product=BINARY ?")
			priorScope = append(priorScope, "BINARY p.agent_product=BINARY ?")
			currentArgs = append(currentArgs, p.AgentProduct)
			priorArgs = append(priorArgs, p.AgentProduct)
		}
		coverageScope += " AND (s.scope_valid=FALSE OR (" + strings.Join(currentScope, " AND ") + ") OR (" + strings.Join(priorScope, " AND ") + "))"
		scopeArgs = append(scopeArgs, currentArgs...)
		scopeArgs = append(scopeArgs, priorArgs...)
	}
	coverageArgs = append(coverageArgs, scopeArgs...)
	coverageSQL += coverageScope
	var candidates int64
	scan := []any{&stale, &boundary, &incompleteContent}
	if missingProof != "" {
		scan = append([]any{&candidates}, scan...)
	}
	if err := tx.QueryRowContext(ctx, coverageSQL, coverageArgs...).Scan(scan...); err != nil {
		return nil, err
	}
	if candidates > traceListPreparedCandidateLimit {
		return readModelUnsupported("candidate_limit"), nil
	}
	// No additional query for a ready page. Only skip a bounded, fully
	// accounted set of dirty rows in this repeatable-read transaction.
	var gaps summaryGaps
	scopeHints := false
	if p.AllowPartialSummaries && stale > 0 && stale <= maxPageSummaryExclusions {
		gaps, err = s.pageSummaryGaps(ctx, tx, coverageScope, scopeArgs, generation, stale, p.AllowPendingSummaries)
		if err != nil {
			return nil, err
		}
		if len(gaps.ids) > 0 {
			p.unavailableSummaries = gaps.ids
			// Keep stale IDs excluded. Scope only the notices, after directory
			// selection, without changing strict, filtered or content queries.
			_, filtered := readModelWindowParams(p)
			scopeHints = p.AllowPendingSummaries && boundary == 0 && !filtered && !p.AllowPartialContent
			stale = 0
			if boundary > 0 || incompleteContent > 0 {
				if err := tx.QueryRowContext(ctx, coverageSQL+" AND s.dirty=FALSE", coverageArgs...).Scan(scan...); err != nil {
					return nil, err
				}
			}
			where, args, err = readModelWhere(org, p)
			if err != nil {
				return nil, err
			}
		}
	}
	if boundary > 0 {
		return readModelUnsupported("boundary_crossing_trace"), nil
	}
	if stale > 0 {
		return readModelUnsupported("projection_coverage_stale"), nil
	}
	if incompleteContent > 0 {
		if !p.AllowPartialContent {
			return readModelUnsupported("content_projection_incomplete"), nil
		}
		var proven bool
		incompleteContent, proven, err = readModelUnavailableContent(ctx, tx, projections, org, p, generatedContent)
		if err != nil {
			return nil, err
		}
		if !proven {
			return readModelUnsupported("content_projection_incomplete"), nil
		}
		// One predicate drives the count, pagination, byte guard and all facets.
		where += " AND NOT (" + projectionIncompleteContentPredicate(generatedContent) + ")"
	}
	var total int
	if p.AllowPartialContent {
		// Reuse a small, complete hit set for byte preflight, page and all
		// facets within this transaction. Broad hits keep the exact predicate.
		var hits []any
		total, hits, err = literalTraceHits(ctx, tx, projections, where, args)
		if err != nil {
			return nil, err
		}
		if len(hits) == total {
			scoped, _ := readModelWindowParams(p)
			where, args, err = readModelWhere(org, scoped)
			if err != nil {
				return nil, err
			}
			if total == 0 {
				where += " AND 1=0"
			} else {
				where += " AND p.trace_id IN (" + placeholders(len(hits)) + ")"
				args = append(args, hits...)
			}
		}
	} else if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+projections+" p WHERE "+where, args...).Scan(&total); err != nil {
		return nil, err
	}
	windowTotal := total
	if windowParams, filtered := readModelWindowParams(p); filtered {
		windowWhere, windowArgs, err := readModelWhere(org, windowParams)
		if err != nil {
			return nil, err
		}
		// The same repeatable-read snapshot and typed summary table supply this
		// count. No canonical JSON or raw spans are scanned or decoded here.
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+projections+" p WHERE "+windowWhere, windowArgs...).Scan(&windowTotal); err != nil {
			return nil, err
		}
	}
	directory := directoryPage{limit: p.Limit, offset: (p.Page - 1) * p.Limit}
	if gaps.limited && p.directoryAllowed() {
		keys := "SELECT p.trace_id,p.start_ns FROM " + projections + " p WHERE " + where + " ORDER BY " + order
		directory, err = s.traceDirectoryPage(ctx, tx, org, p, generation, "", keys, args)
		if err != nil {
			return nil, err
		}
		total += directory.total
		windowTotal += directory.total
	}
	if scopeHints && directory.total == 0 {
		gaps, err = s.scopedSummaryHints(ctx, tx, org, p, gaps)
		if err != nil {
			return nil, err
		}
	}
	listArgs := append(append([]any{}, args...), directory.limit, directory.offset)
	// The stored content length bounds even pages written before pricing facts
	// were published. Only parse content in SQL when this cheap bound is too
	// large; keep the same page and snapshot for sizing and fetching.
	rowSQL := readModelStoredRowJSONSQL(p.MetadataOnly)
	extraSize, extraColumns := rootEvidenceSQL(p.MetadataOnly)
	if p.Topics != nil {
		extraSize += "+OCTET_LENGTH(p." + ingest.TraceProjectionTopicsSourcesColumn + ")"
		extraColumns += ",p." + ingest.TraceProjectionTopicsSourcesColumn + ",p." + ingest.TraceProjectionTopicsMaskColumn
	}
	if p.ObservationModel != "" {
		extraSize += "+OCTET_LENGTH(p." + ingest.TraceProjectionModelsColumn + ")"
		extraColumns += ",p." + ingest.TraceProjectionModelsColumn
	}
	pageBytes := func(row string) (int64, error) {
		var size int64
		query := "SELECT COALESCE(SUM(selected_bytes),0) FROM (SELECT OCTET_LENGTH(" + row + ")+OCTET_LENGTH(p.preview_json)+100" + extraSize + " AS selected_bytes FROM " + projections + " p WHERE " + where + " ORDER BY " + order + " LIMIT ? OFFSET ?) selected_page"
		err := tx.QueryRowContext(ctx, query, listArgs...).Scan(&size)
		return size, err
	}
	selectedBytes, err := pageBytes(rowSQL)
	if err != nil {
		return nil, err
	}
	if selectedBytes > projectionBatchPayloadLimit && !p.MetadataOnly {
		rowSQL = withoutPricingInventorySQL(rowSQL)
		selectedBytes, err = pageBytes(rowSQL)
		if err != nil {
			return nil, err
		}
	}
	if selectedBytes < 0 || selectedBytes > projectionBatchPayloadLimit {
		return readModelUnsupported("projection_page_payload_limit"), nil
	}
	rows, err := scanReadModelRows(ctx, tx, "SELECT "+rowSQL+" AS row_json,p.preview_json,p.source_revision"+extraColumns+" FROM "+projections+" p WHERE "+where+" ORDER BY "+order+" LIMIT ? OFFSET ?", listArgs...)
	if err != nil {
		return nil, err
	}
	data := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		canonical, err := projectionPageRow(row["row_json"], row[ingest.TraceProjectionRootColumn])
		if err != nil {
			return readModelUnsupported("projection_row_invalid"), nil
		}
		delete(canonical, "_contentIndexV1")
		if p.ObservationModel != "" {
			raw, _ := row[ingest.TraceProjectionModelsColumn].(string)
			names, ok := decodeObservationModels(raw)
			if !ok || !slices.Contains(names, p.ObservationModel) {
				return readModelUnsupported("model_evidence_incomplete"), nil
			}
			canonical["_observationModelsV1"] = names
		}
		if p.Topics != nil {
			mask, err := asInt64(row[ingest.TraceProjectionTopicsMaskColumn])
			sources, ok := p.Topics.matchedSources(row[ingest.TraceProjectionTopicsSourcesColumn], mask)
			if err != nil || !ok {
				return readModelUnsupported("topic_sources_incomplete"), nil
			}
			canonical["_matchedContentSources"] = sources
		}
		if !p.MetadataOnly {
			delete(canonical, "_pricingInventoryV1")
		}
		preview, err := tracePageJSON(row["preview_json"])
		if err != nil {
			return readModelUnsupported("projection_preview_invalid"), nil
		}
		canonical["ioPreview"] = preview
		canonical["sourceRevision"] = row["source_revision"]
		data = append(data, canonical)
	}
	data = directory.merge(data)
	// Keep large windows and exclusion predicates on the individual
	// queries. A combined statement must not magnify a long argument list.
	facets, err := projectionPageFacets(ctx, tx, projections, where, args, batchList && total < 500 && len(gaps.ids) == 0)
	if unsupported, ok := err.(tracePageUnsupported); ok {
		return readModelUnsupported(unsupported.reason), nil
	}
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	meta := map[string]any{"contract": traceReadModelContract, "queryMode": "read_model", "queryContract": traceReadModelContract, "environmentSemantics": "root-span-resource-v1", "userIdentitySemantics": "trace-sdk-user-id-v1", "complete": true, "projection_context": p.ProjectionContext, "from": p.From, "to": p.To, "space_id": p.SpaceID, "agent_product": p.AgentProduct, "user": p.User, "agent_uuid": p.AgentUUID, "page": p.Page, "limit": p.Limit, "totalItems": total, "windowTotalItems": windowTotal, "totalPages": (total + p.Limit - 1) / p.Limit}
	meta["contentCoverageStrategy"] = contentStrategy
	if p.ObservationModel != "" {
		meta["modelFilterV1"] = p.ObservationModel
	}
	if p.Topics != nil {
		meta["topicFilterV1"] = p.Topics.wire
	}
	if directory.total > 0 {
		meta["directoryItems"] = directory.total
	}
	if gaps.pending || gaps.limited {
		meta["summaryCoverageComplete"] = false
	}
	if gaps.pending {
		// Boolean receipts only. No counts or identities for an unconfirmed
		// Agent. The client must distinguish pending from a capacity refusal.
		meta["summaryRefreshPending"] = true
		meta["summaryCapacityLimited"] = gaps.limited
	}
	if p.AllowPartialContent {
		// Metadata rows omit full IO. Bind the receipt to the normalized
		// literals the database evaluated, including absent predicates.
		meta["keyword"] = p.Keyword
		meta["input_keyword"] = p.InputKeyword
		meta["searchType"] = p.SearchType
		meta["contentSearchComplete"] = incompleteContent == 0 && len(p.unavailableSummaries) == 0
		meta["unsearchedContentItems"] = incompleteContent
	}
	if p.TokenNullsLast {
		meta["tokenNullsLast"] = true
	}
	result := map[string]any{"supported": true, "data": data, "facets": facets, "meta": meta}
	encoded, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	if len(encoded) > projectionBatchPayloadLimit {
		return readModelUnsupported("projection_page_payload_limit"), nil
	}
	return result, nil
}

// The shared durable state is read inside the request snapshot. A maintenance
// OFF transition must revoke this state before any untracked writes commit.
func (s *oceanBaseStore) projectionMaintenanceReason(ctx context.Context, tx *sql.Tx, lock bool) (string, error) {
	var enabled bool
	var err error
	if lock {
		enabled, _, err = ingest.LockProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	} else {
		enabled, _, err = ingest.ReadProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	}
	if err != nil {
		return "", err
	}
	if !enabled {
		return "projection_maintenance_unavailable", nil
	}
	return "", nil
}

// Resume changes a database-wide generation, so organization administrator
// permission alone is insufficient. The route also requires AdminAccess and
// this existing deployment-operator ingestion secret. Ordinary projectors do
// not possess or need that secret.
func projectionResumeOperatorAuthorized(r *http.Request) bool {
	expected := os.Getenv("SIGNOZ_INGEST_INTERNAL_KEY")
	supplied := r.Header.Get("X-Signoz-Ingest-Key")
	return expected != "" && supplied != "" && subtle.ConstantTimeCompare([]byte(expected), []byte(supplied)) == 1
}

// Batch only the round trips. Each branch retains its original grouping,
// scope, binary order and cardinality sentinel. Convert the already grouped
// values to bytes before UNION ALL so result collation cannot mix facets.
func projectionPageFacets(ctx context.Context, tx *sql.Tx, projections, where string, args []any, batch bool) (nativeFacets, error) {
	facets := nativeFacets{"env": {}, "scene": {}, "username": {}, "tags": {}}
	var statements []string
	var bindings []any
	for _, f := range []struct {
		key, column string
		array       bool
	}{{"env", "environment", false}, {"username", "username", false}, {"scene", "scene_values_json", true}, {"tags", "tags_json", true}} {
		// Prepared facets distinguish trailing whitespace. A collation can
		// fold it even on a case-sensitive column, including a space and "".
		query := "SELECT p." + f.column + " AS value,COUNT(*) AS count FROM " + projections + " p WHERE " + where + " AND OCTET_LENGTH(p." + f.column + ")>0 GROUP BY BINARY p." + f.column + ",p." + f.column + " ORDER BY BINARY value LIMIT 500"
		if f.array {
			query = "SELECT j.value,COUNT(DISTINCT p.trace_id) AS count FROM " + projections + " p,JSON_TABLE(p." + f.column + ", '$[*]' COLUMNS (value VARCHAR(1024) PATH '$')) j WHERE " + where + " AND OCTET_LENGTH(j.value)>0 GROUP BY BINARY j.value,j.value ORDER BY BINARY j.value LIMIT 500"
		}

		if batch {
			statements = append(statements, "SELECT '"+f.key+"' AS facet_key,BINARY f.value AS facet_value,f.count AS facet_count FROM ("+query+") f")
			bindings = append(bindings, args...)
			continue
		}
		values, err := scanReadModelRows(ctx, tx, query, args...)
		if err != nil {
			return nil, err
		}
		if len(values) >= 500 {
			return nil, tracePageUnsupported{"facet_cardinality_exceeded"}
		}
		for _, value := range values {
			count, countErr := asInt64(value["count"])
			if countErr != nil {
				return nil, fmt.Errorf("invalid facet count")
			}
			facets[f.key] = append(facets[f.key], nativeFacetValue{Value: value["value"], Count: int(count)})
		}
	}
	if !batch {
		return facets, nil
	}
	rows, err := tx.QueryContext(ctx, strings.Join(statements, " UNION ALL ")+" ORDER BY facet_key,facet_value", bindings...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key, value string
		var count int
		if err := rows.Scan(&key, &value, &count); err != nil {
			return nil, err
		}
		if _, ok := facets[key]; !ok {
			return nil, fmt.Errorf("unexpected page facet")
		}
		if len(facets[key]) >= 499 {
			return nil, tracePageUnsupported{"facet_cardinality_exceeded"}
		}
		facets[key] = append(facets[key], nativeFacetValue{Value: value, Count: count})
	}
	return facets, rows.Err()
}
