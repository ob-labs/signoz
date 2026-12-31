package aivision

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/SigNoz/signoz/pkg/telemetrystore/oceanbasetelemetrystore"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/stretchr/testify/require"
)

func TestOceanBaseBoundedContentDetail(t *testing.T) {
	db, prefix, org := newPreparedTraceListDB(t)
	cfg := telemetrystore.NewConfigFactory().New().(telemetrystore.Config)
	cfg.Provider = "oceanbase"
	cfg.OceanBase.DSN = os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	cfg.OceanBase.TablePrefix = prefix
	settings := instrumentationtest.New().ToProviderSettings()
	backend, err := oceanbasetelemetrystore.New(context.Background(), settings, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backend.(interface{ Close() error }).Close()) })
	module := NewModule(settings, backend, nil, cfg)
	f := tracePageIntegrationFixture{db: db, table: module.store.tracesTable(), org: org, start: time.UnixMilli(1000)}
	root, child := f.pair("scope", 1)
	f.insert(t, []tracePageIntegrationSpan{root, child})

	detail := func(agent string, bounded bool, status int) string {
		t.Helper()
		values := url.Values{
			"from": {strconv.FormatInt(f.start.UnixMilli(), 10)}, "to": {"3000"},
			"space_id": {"scope"}, "user": {"subject"}, "agent_product": {"Codex"}, "media_view": {"1"},
		}
		if bounded {
			values.Set("bounded_content", "1")
		}
		if agent != "" {
			values.Set("filters", `[{"field":"resource.attributes.aivision.agent.id","op":"=","value":"`+agent+`"}]`)
		}
		r := httptest.NewRequest(http.MethodGet, "/api/v1/ai-vision/traces/"+root.traceID+"?"+values.Encode(), nil)
		r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: org}))
		w := httptest.NewRecorder()
		NewHandler(module).TraceDetail(w, r)
		require.Equal(t, status, w.Code)
		require.Less(t, w.Body.Len(), 16384)
		return w.Body.String()
	}

	// Make the existing querier row limit observable with two ordinary rows.
	module.store.cfg.MaxLimit = 1
	require.Contains(t, detail("agent", false, http.StatusBadRequest), "query exceeds the 1 row result limit")
	detail("agent", true, http.StatusRequestEntityTooLarge)
	module.store.cfg.MaxLimit = cfg.OceanBase.MaxResultRows
	normal := detail("agent", true, http.StatusOK)
	require.JSONEq(t, detail("agent", false, http.StatusOK), normal)
	var result struct {
		Data nativeTraceDetailResponse
	}
	require.NoError(t, json.Unmarshal([]byte(normal), &result))
	require.Len(t, result.Data.Spans, 2)
	require.NotEmpty(t, result.Data.Spans[1]["source_row_revision"])
	require.Equal(t, "chat", result.Data.Spans[1]["attributes"].(map[string]any)["gen_ai.operation.name"])

	// One oversized Span, then two individually admissible Spans with
	// excessive combined width. Only the selected Agent counts toward a gate.
	_, err = db.Exec("UPDATE "+f.table+" SET attributes=JSON_OBJECT('gen_ai.input.messages',"+traceFixtureRepeatSQL('x', 33<<20)+") WHERE span_id=?", child.spanID)
	require.NoError(t, err)
	detail("agent", true, http.StatusRequestEntityTooLarge)
	detail("foreign", true, http.StatusNotFound)
	_, err = db.Exec("UPDATE "+f.table+" SET attributes=JSON_OBJECT('gen_ai.input.messages',"+traceFixtureRepeatSQL('x', 17<<20)+") WHERE trace_id=?", root.traceID)
	require.NoError(t, err)
	detail("", true, http.StatusRequestEntityTooLarge)
}
