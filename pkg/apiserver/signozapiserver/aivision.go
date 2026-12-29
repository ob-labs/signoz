package signozapiserver

import (
	"net/http"

	"github.com/SigNoz/signoz/pkg/http/handler"
	"github.com/SigNoz/signoz/pkg/querybuilder"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/types/coretypes"
	"github.com/gorilla/mux"
)

// AI Vision projections are ordinary main API routes, with the same resource
// resolution, OSS roles/EE grants, session/API-key identity and response envelope.
func (provider *provider) addAIVisionRoutes(router *mux.Router) error {
	if provider.aivisionHandler == nil {
		return nil
	}
	h := provider.aivisionHandler
	traces := []coretypes.Resource{coretypes.ResourceTelemetryResourceTraces}
	logs := []coretypes.Resource{coretypes.ResourceTelemetryResourceLogs}
	all := []coretypes.Resource{coretypes.ResourceTelemetryResourceLogs, coretypes.ResourceTelemetryResourceTraces, coretypes.ResourceTelemetryResourceMetrics}
	for _, route := range []struct {
		path, method, name string
		serve              http.HandlerFunc
		resources          []coretypes.Resource
	}{
		{"media/limits", "GET", "MediaLimits", h.TraceMedia, traces},
		{"media/{mediaID}/content", "GET", "MediaContent", h.TraceMedia, traces},
		{"media/{mediaID}", "GET", "MediaMetadata", h.TraceMedia, traces},
		{"traces", "GET", "Traces", h.Traces, traces},
		{"traces/read-model/page", "GET", "ReadModelPage", h.ReadModel, traces},
		{"traces/read-model/list-prepare", "POST", "ReadModelListPrepare", h.ReadModel, traces},
		{"traces/read-model/list-page", "GET", "ReadModelListPage", h.ReadModel, traces},
		{"traces/read-model/list-metadata", "GET", "ReadModelListMetadata", h.ReadModel, traces},
		{"traces/read-model/capabilities", "GET", "ReadModelCapabilities", h.ReadModel, traces},
		{"traces/read-model/window", "GET", "ReadModelWindow", h.ReadModel, traces},
		{"traces/read-model/metrics-window", "GET", "ReadModelMetricsWindow", h.ReadModel, traces},
		{"traces/read-model/metrics-aggregate", "GET", "ReadModelMetricsAggregate", h.ReadModel, traces},
		{"traces/read-model/operation-page", "GET", "ReadModelOperationPage", h.ReadModel, traces},
		{"traces/read-model/batch-snapshot", "GET", "ReadModelBatchSnapshot", h.ReadModel, traces},
		{"traces/read-model/sessions/page", "GET", "SessionReadModelPage", h.ReadModel, traces},
		{"traces/read-model/sessions/recovery", "GET", "SessionReadModelRecovery", h.ReadModel, traces},
		{"traces/read-model/snapshot", "GET", "ReadModelSnapshot", h.ReadModel, traces},
		{"traces/read-model/source-page", "GET", "ReadModelSourcePage", h.ReadModel, traces},
		{"traces/read-model/dirty", "GET", "ReadModelDirty", h.ReadModel, traces},
		{"traces/page", "GET", "TracePage", h.TracePage, traces},
		{"traces/facets", "GET", "TraceFacets", h.TraceFacets, traces},
		{"traces/io", "POST", "TraceIO", h.TraceIOBatch, traces},
		{"traces/usage", "POST", "TraceUsage", h.TraceUsageBatch, traces},
		{"traces/{traceID}", "GET", "TraceDetail", h.TraceDetail, traces},
		{"spans/batch", "POST", "SpanBatch", h.SpanBatch, traces},
		{"mcp/tools", "GET", "McpTools", h.McpTools, traces},
		{"memory/operations", "GET", "MemorySpans", h.MemorySpans, traces},
		{"skill/spans", "GET", "SkillSpans", h.SkillSpans, traces},
		{"sessions", "GET", "Sessions", h.Sessions, traces},
		{"sessions/io", "POST", "SessionIO", h.SessionIOBatch, traces},
		{"sessions/usage", "POST", "SessionUsage", h.SessionUsageBatch, traces},
		{"sessions/{sessionID}", "GET", "SessionDetail", h.SessionDetail, traces},
		{"events/metadata", "GET", "EventMetadata", h.EventsMetadata, logs},
		{"events/list", "POST", "Events", h.EventsList, logs},
		{"events/facets", "POST", "EventFacets", h.EventsFacets, logs},
		{"dashboard/query", "POST", "DashboardQuery", h.Dashboard, all},
	} {
		refs := make([]coretypes.ResourceWithID, 0, len(route.resources))
		scopes := make([]string, 0, len(route.resources))
		for _, resource := range route.resources {
			// This endpoint exposes domain queries, not the builder filter DSL.
			// Require an explicit broad grant instead of pretending to enforce
			// arbitrary builder resource-attribute restrictions on native SQL.
			refs = append(refs, coretypes.ResourceWithID{Resource: resource, ID: "ai_vision/" + coretypes.WildCardSelectorString})
			scopes = append(scopes, resource.Scope(coretypes.VerbRead))
		}
		def := handler.OpenAPIDef{
			ID: "AIVision" + route.name, Tags: []string{"ai-vision"}, Summary: route.name,
			Response: new(map[string]any), ResponseContentType: "application/json",
			SuccessStatusCode: http.StatusOK, ErrorStatusCodes: []int{http.StatusBadRequest, http.StatusNotFound},
			SecuritySchemes: newScopedSecuritySchemes(scopes),
		}
		if route.method == http.MethodPost {
			def.Request = new(map[string]any)
			def.RequestContentType = "application/json"
		}
		if route.name == "SessionReadModelRecovery" {
			def.Description = "Streams newline-delimited Trace records followed by a completion record. A stream without a completion record must be discarded."
			def.Response = new(string)
			def.ResponseContentType = "application/x-ndjson"
			def.RawResponse = true
			def.ErrorStatusCodes = append(def.ErrorStatusCodes, http.StatusRequestEntityTooLarge, http.StatusTooManyRequests)
		}
		secured := provider.authzMiddleware.CheckResources(route.serve, authtypes.SigNozAdminRoleName, authtypes.SigNozEditorRoleName, authtypes.SigNozViewerRoleName)
		if err := router.Handle("/api/v1/ai-vision/"+route.path, handler.New(secured, def, handler.WithResourceDefs(handler.TelemetryResourceDef{
			Verb: coretypes.VerbRead, Category: coretypes.ActionCategoryDataAccess, Selector: querybuilder.TelemetrySelector,
			Resources: func(coretypes.ExtractorContext) ([]coretypes.ResourceWithID, error) { return refs, nil },
		}))).Methods(route.method).GetError(); err != nil {
			return err
		}
	}

	// Upload/delete belong to the data-plane write role, never Viewer.
	for _, route := range []struct{ path, method string }{{"media", "POST"}, {"media/{mediaID}", "DELETE"}} {
		secured := provider.authzMiddleware.AdminAccess(provider.authzMiddleware.CheckResources(h.TraceMediaWrite, authtypes.SigNozAdminRoleName))
		def := handler.OpenAPIDef{ID: "AIVisionMedia" + route.method, Tags: []string{"ai-vision"}, Summary: "Write trace media", Response: new(map[string]any), ResponseContentType: "application/json", SuccessStatusCode: http.StatusCreated, SecuritySchemes: newScopedSecuritySchemes([]string{coretypes.ResourceTelemetryResourceTraces.Scope(coretypes.VerbRead)})}
		if err := router.Handle("/api/v1/ai-vision/"+route.path, handler.New(secured, def, handler.WithResourceDefs(handler.TelemetryResourceDef{Verb: coretypes.VerbRead, Category: coretypes.ActionCategoryDataAccess, Selector: querybuilder.TelemetrySelector, Resources: func(coretypes.ExtractorContext) ([]coretypes.ResourceWithID, error) {
			return []coretypes.ResourceWithID{{Resource: coretypes.ResourceTelemetryResourceTraces, ID: "ai_vision/" + coretypes.WildCardSelectorString}}, nil
		}}))).Methods(route.method).GetError(); err != nil {
			return err
		}
	}
	for _, action := range []string{"publish", "batch-publish", "backfill", "maintenance/resume", "list-work", "list-publish", "snapshot"} {
		method := http.MethodPost
		if action == "list-work" {
			method = http.MethodGet
		}
		secured := provider.authzMiddleware.AdminAccess(provider.authzMiddleware.CheckResources(h.ReadModel, authtypes.SigNozAdminRoleName))
		def := handler.OpenAPIDef{ID: "AIVisionReadModel" + action, Tags: []string{"ai-vision"}, Summary: action, Request: new(map[string]any), RequestContentType: "application/json", Response: new(map[string]any), ResponseContentType: "application/json", SuccessStatusCode: http.StatusOK, SecuritySchemes: newScopedSecuritySchemes([]string{coretypes.ResourceTelemetryResourceTraces.Scope(coretypes.VerbRead)})}
		if method == http.MethodGet {
			def.Request = nil
			def.RequestContentType = ""
		}
		if err := router.Handle("/api/v1/ai-vision/traces/read-model/"+action, handler.New(secured, def, handler.WithResourceDefs(handler.TelemetryResourceDef{Verb: coretypes.VerbRead, Category: coretypes.ActionCategoryDataAccess, Selector: querybuilder.TelemetrySelector, Resources: func(coretypes.ExtractorContext) ([]coretypes.ResourceWithID, error) {
			return []coretypes.ResourceWithID{{Resource: coretypes.ResourceTelemetryResourceTraces, ID: "ai_vision/" + coretypes.WildCardSelectorString}}, nil
		}}))).Methods(method).GetError(); err != nil {
			return err
		}
	}
	return nil
}
