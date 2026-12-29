package aivision

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/SigNoz/signoz/pkg/telemetrystore/oceanbasetelemetrystore"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

// Exercise the unrelated summary and literal routes with the selected-body
// trial off and on. Timings include HTTP handler serialization, not setup,
// network transport, client decoding or browser rendering.
func TestOceanBaseBodyListAndSearch(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("requires an isolated SQL test database")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	org := valuer.GenerateUUID().StringValue()
	prefix := "body_ls_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	t.Cleanup(func() {
		for _, suffix := range []string{
			"trace_list_jobs", "trace_list_rows", "trace_sources", "trace_projections",
			"trace_projection_coverage", "projection_maintenance", "traces", "logs", "metric_samples",
			"trace_media", "trace_media_original", "trace_media_quota", "trace_ingest_w1", "span_ingest_w1",
			"trace_delete_agents", "trace_delete_commands", "trace_delete_evidence", "trace_delete_evidence_media",
			"trace_delete_markers", "trace_delete_ownership", "trace_delete_writers",
		} {
			if _, e := db.Exec("DROP TABLE IF EXISTS " + prefix + "_" + suffix); e != nil {
				t.Errorf("cleanup failed for %s", suffix)
			}
		}
	})
	logger := slog.New(slog.DiscardHandler)
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-test"}, logger))
	ctx := context.Background()
	cfg := config{Enabled: true, TablePrefix: prefix, MaxQueryRange: time.Hour, QueryTimeout: 15 * time.Second, MaxLimit: 200}
	store := &oceanBaseStore{db: db, cfg: cfg}
	start := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	f := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: start}
	const space, needle = "mixed", "body-probe"
	// Healthy hit, unsearchable, healthy miss, then two excluded by Agent.
	// Both unavailable projections contain a misleading stale literal.
	var roots []tracePageIntegrationSpan
	for i := 1; i <= 5; i++ {
		root, child := f.pair(space, i)
		if i == 2 && os.Getenv("AIV_BODY_SERVICE_TEST") == "1" {
			// The compact JSON object adds eight bytes. Only the selected
			// field should exceed its limit, by exactly one byte.
			root.attributes = map[string]any{"x": strings.Repeat("x", bodyTrialFieldLimit+1-len(`{"x":""}`))}
		}
		if i == 3 && os.Getenv("AIV_BODY_SERVICE_TEST") == "1" {
			// A large, correctly stamped historical row without a W1 ledger.
			root.attributes["text"] = strings.Repeat("z", bodyTrialThreshold)
			root.resource["aivision.org.id"] = org
			root.resource["aivision.user.id"] = "subject"
			root.resource["aivision.agent.product"] = "Codex"
		}
		if i > 3 {
			root.resource["aivision.agent.id"], child.resource["aivision.agent.id"] = "other", "other"
		}
		f.insert(t, []tracePageIntegrationSpan{root, child})
		roots = append(roots, root)
	}
	enrolled, err := store.backfillTraceSources(ctx, org, space, 10)
	require.NoError(t, err)
	require.Equal(t, true, enrolled.(map[string]any)["complete"])
	gen := integrationProjectionGeneration(t, db, prefix)
	for i, root := range roots {
		p := validProjection()
		p.MaintenanceGeneration, p.Period, p.NodeCount = gen, start.UnixMilli(), 2
		p.AgentUUID, p.UserID, p.AgentProduct = root.resource["aivision.agent.id"].(string), "subject", "Codex"
		p.SpaceID, p.TraceID = space, root.traceID
		if i != 2 {
			p.InputText = strings.Repeat("x", 4096) + needle
		}
		row := map[string]any{"trace_id": p.TraceID, "start_time_unix_nano": fmt.Sprint(root.start), "_contentComplete": true}
		if i == 1 || i == 4 {
			row["_contentComplete"], row["_bodyUnavailable"] = false, true
		}
		p.Row, err = json.Marshal(row)
		require.NoError(t, err)
		require.NoError(t, validateTraceProjection(p))
		result, err := store.publishTraceProjection(ctx, org, p)
		require.NoError(t, err)
		require.Equal(t, true, result.(map[string]any)["published"])
	}

	type sample struct {
		ListUS     []int64 `json:"list_us"`
		SearchUS   []int64 `json:"search_us"`
		ListCount  int     `json:"list_count"`
		Hits       int     `json:"hits"`
		Unsearched int     `json:"unsearched"`
	}
	stats := map[string]*sample{"off": {}, "on": {}, "dated": {}}
	// List reads use the SQL pool directly. A detail click also needs the
	// query executor, so create both handlers through the service factory.
	tc := telemetrystore.NewConfigFactory().New().(telemetrystore.Config)
	tc.Provider, tc.OceanBase.DSN, tc.OceanBase.TablePrefix = "oceanbase", dsn, prefix
	settings := instrumentationtest.New().ToProviderSettings()
	telemetry, err := oceanbasetelemetrystore.New(ctx, settings, tc)
	require.NoError(t, err)
	defer telemetry.(interface{ Close() error }).Close()
	handlers := make(map[string]*handler)
	for mode, flag := range map[string]string{"off": "0", "on": "1", "dated": "dated"} {
		t.Setenv("SIGNOZ_AIVISION_TRACE_BODY_TRIAL", flag)
		handlers[mode] = NewHandler(NewModule(settings, telemetry, nil, tc)).(*handler)
		require.Equal(t, mode != "off", handlers[mode].backend.bodyReads != nil)
	}
	check := func(mode, literal string, timed bool) {
		t.Helper()
		q := url.Values{
			"space_id": {space}, "agent_uuid": {"agent"}, "agent_product": {"Codex"}, "user": {"subject"},
			"from": {fmt.Sprint(start.UnixMilli())}, "to": {fmt.Sprint(start.Add(time.Minute).UnixMilli())},
			"projection_context": {validProjection().ProjectionContext}, "metadata_only": {"true"}, "page": {"1"}, "limit": {"10"},
		}
		want := []string{roots[0].traceID, roots[1].traceID, roots[2].traceID}
		if literal != "" {
			q.Set("allow_partial_content", "true")
			q.Set("input_keyword", literal)
			want = want[:0]
			if literal == needle {
				want = append(want, roots[0].traceID)
			}
		}
		r := httptest.NewRequest(http.MethodGet, "/api/v1/ai-vision/traces/read-model/page?"+q.Encode(), nil)
		r = r.WithContext(authtypes.NewContextWithClaims(ctx, authtypes.Claims{OrgID: org}))
		w := httptest.NewRecorder()
		begin := time.Now()
		handlers[mode].ReadModel(w, r)
		us := time.Since(begin).Microseconds()
		require.Equal(t, http.StatusOK, w.Code)
		var envelope struct {
			Data struct {
				Supported bool
				Reason    string
				Data      []struct {
					ID string `json:"trace_id"`
				}
				Meta struct {
					TotalItems, WindowTotalItems, UnsearchedContentItems int
					ContentSearchComplete                                *bool
				}
			}
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &envelope))
		page := envelope.Data
		require.True(t, page.Supported, page.Reason)
		require.Equal(t, 3, page.Meta.WindowTotalItems)
		require.Equal(t, len(want), page.Meta.TotalItems)
		var ids []string
		for _, item := range page.Data {
			ids = append(ids, item.ID)
		}
		require.ElementsMatch(t, want, ids)
		s := stats[mode]
		if literal == "" {
			s.ListCount = len(ids)
			if timed {
				s.ListUS = append(s.ListUS, us)
			}
		} else {
			require.NotNil(t, page.Meta.ContentSearchComplete)
			require.False(t, *page.Meta.ContentSearchComplete)
			require.Equal(t, 1, page.Meta.UnsearchedContentItems)
			if timed {
				s.Hits, s.Unsearched = len(ids), page.Meta.UnsearchedContentItems
				s.SearchUS = append(s.SearchUS, us)
			}
		}
	}
	for _, mode := range []string{"off", "on", "dated"} {
		check(mode, "absent", false)
	}
	for round := 0; round < 22; round++ {
		for i := 0; i < 3; i++ {
			mode := []string{"off", "on", "dated"}[(round+i)%3]
			check(mode, "", round >= 2)
			check(mode, needle, round >= 2)
		}
	}
	if os.Getenv("AIV_BODY_SERVICE_TEST") == "1" {
		var size int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT OCTET_LENGTH(attributes) FROM "+f.table+" WHERE org_id=? AND space_id=? AND trace_id=? AND span_id=?", org, space, roots[1].traceID, roots[1].spanID).Scan(&size))
		require.Equal(t, bodyTrialFieldLimit+1, size)
		request := func(root tracePageIntegrationSpan) *http.Request {
			t.Helper()
			data, e := json.Marshal(nativeBatchRequest{
				SpaceID: space, User: "subject", AgentProduct: "Codex", TraceID: root.traceID,
				SpanIDs: []string{root.spanID}, From: start.UnixMilli(), To: start.Add(time.Minute).UnixMilli(),
				Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: "agent"}},
			})
			require.NoError(t, e)
			req := httptest.NewRequest(http.MethodPost, "/api/v1/ai-vision/spans/batch?media_view=1", bytes.NewReader(data))
			req.Header.Set("Content-Type", "application/json")
			return req.WithContext(authtypes.NewContextWithClaims(ctx, authtypes.Claims{OrgID: org}))
		}
		click := func(mode string, root tracePageIntegrationSpan, expected int) int64 {
			t.Helper()
			req := request(root)
			w := httptest.NewRecorder()
			begin := time.Now()
			handlers[mode].SpanBatch(w, req)
			us := time.Since(begin).Microseconds()
			require.Equal(t, expected, w.Code)
			if expected == http.StatusOK {
				var response struct{ Data nativeSpanBatchResponse }
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
				require.Len(t, response.Data.Spans, 1)
				require.Equal(t, root.spanID, response.Data.Spans[0]["span_id"])
			} else {
				require.Less(t, w.Body.Len(), 512)
			}
			return us
		}
		for _, mode := range []string{"off", "on", "dated"} {
			func() {
				for i := 0; i < 2; i++ {
					finish := pauseSpanOutput(t, handlers[mode], request(roots[2]))
					defer func() {
						held := finish()
						require.Equal(t, http.StatusOK, held.Code)
						require.Greater(t, held.Body.Len(), bodyTrialThreshold)
					}()
				}
				if mode == "off" {
					require.Len(t, traceQuerySlots, 2)
					elapsed := click(mode, roots[0], http.StatusTooManyRequests)
					t.Logf("TWO_RAW ordinary=429 reject_us=%d", elapsed)
					return
				}
				require.EqualValues(t, 2, handlers[mode].backend.bodyReads.active.Load())
				require.Empty(t, traceQuerySlots)
				busy := click(mode, roots[2], http.StatusTooManyRequests)
				adjacent := click(mode, roots[0], http.StatusOK)
				started := time.Now()
				check(mode, "", false)
				list := time.Since(started)
				started = time.Now()
				check(mode, needle, false)
				search := time.Since(started)
				t.Logf("TWO_FALLBACK mode=%s large=429 reject_us=%d ordinary=200 ordinary_us=%d list=3 list_check_us=%d hits=1 unsearched=1 search_check_us=%d", mode, busy, adjacent, list.Microseconds(), search.Microseconds())
			}()
			require.Empty(t, traceQuerySlots)
		}
		for _, mode := range []string{"on", "dated"} {
			require.Zero(t, handlers[mode].backend.bodyReads.active.Load())
			click(mode, roots[2], http.StatusOK)
			denied := click(mode, roots[1], http.StatusRequestEntityTooLarge)
			ordinary := click(mode, roots[0], http.StatusOK)
			check(mode, "", false)
			check(mode, needle, false)
			check(mode, "absent", false)
			t.Logf("mode=%s field_bytes=%d HTTP 413 reject_us=%d adjacent HTTP 200 ordinary_us=%d list=3 hits=1 unsearched=1", mode, size, denied, ordinary)
		}
	}
	out, err := json.Marshal(stats)
	require.NoError(t, err)
	t.Logf("BODY_LIST_RESULT %s", out)
}
