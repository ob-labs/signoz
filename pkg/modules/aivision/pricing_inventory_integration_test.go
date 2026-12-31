package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func TestAgentPricingInventoryLongWindows(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("requires an isolated SQL database")
	}
	ctx := context.Background()
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	prefix := "pricing_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	org := valuer.GenerateUUID().StringValue()
	space := valuer.GenerateUUID().StringValue()
	cfg := config{TablePrefix: prefix, Enabled: true, QueryTimeout: 45 * time.Second, MaxQueryRange: 31 * 24 * time.Hour, MaxLimit: 500}
	store := &oceanBaseStore{db: db, cfg: cfg}
	logger := slog.New(slog.DiscardHandler)
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-pricing-test"}, logger))
	defer func() {
		rows, err := db.Query("SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE() AND LEFT(table_name,?)=?", len(prefix)+1, prefix+"_")
		require.NoError(t, err)
		var tables []string
		for rows.Next() {
			var table string
			require.NoError(t, rows.Scan(&table))
			tables = append(tables, table)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		for _, table := range tables {
			_, err = db.Exec("DROP TABLE `" + table + "`")
			require.NoError(t, err)
		}
	}()
	end := time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)
	f := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: end.Add(-12 * time.Hour)}
	var spans []tracePageIntegrationSpan
	models := []string{"reported", "unknown", "subscription", "free", "same", "partial"}
	for i := 1; i <= 220; i++ {
		parent, child := f.pair(space, i)
		parent.attributes = map[string]any{"langfuse.observation.type": "GENERATION", "gen_ai.provider.name": "openai", "gen_ai.request.model": models[i%len(models)], "gen_ai.usage.input_tokens": 10, "gen_ai.usage.output_tokens": 2}
		parent.start += int64(i) * int64(time.Second)
		if i > 208 {
			parent.start -= int64(5 * 24 * time.Hour)
		}
		switch models[i%len(models)] {
		case "reported":
			parent.attributes["gen_ai.usage.total_cost"] = "0.012345"
		case "subscription":
			parent.attributes["aivision.billing.mode"] = "subscription"
			parent.attributes["gen_ai.usage.total_cost"] = "3.5"
		case "partial":
			parent.attributes["gen_ai.usage.cache_read.input_tokens"] = 2
		}
		if i == 1 {
			parent.start = f.start.Add(-time.Second).UnixNano()
			parent.attributes["gen_ai.request.model"] = "parent"
			parent.attributes["gen_ai.usage.total_cost"] = "0.01"
			child.start = f.start.Add(time.Second).UnixNano()
			child.end = child.start + 1
			child.attributes = map[string]any{"langfuse.observation.type": "GENERATION", "gen_ai.provider.name": "other", "gen_ai.request.model": "child", "gen_ai.usage.total_cost": "0.01"}
			spans = append(spans, child)
		}
		parent.end = parent.start + 1
		spans = append(spans, parent)
	}
	f.insert(t, spans)
	// The backfill call can return partial progress after its time budget.
	for {
		result, err := store.backfillTraceSources(ctx, org, space, 500)
		require.NoError(t, err)
		progress := result.(map[string]any)
		require.Equal(t, true, progress["supported"])
		if progress["complete"] == true {
			break
		}
		require.Positive(t, progress["enrolled"])
	}
	t.Run("receipt_layouts", func(t *testing.T) {
		checkPricingReceiptLayouts(t, store, org, prefix, f)
	})
	oracleDir := t.TempDir()
	p := nativeListParams{To: end.UnixMilli(), SpaceID: space, AgentProduct: "Codex", AgentUUID: "agent", ProjectionContext: strings.Repeat("a", 64)}
	for _, days := range []int{1, 7} {
		p.From = end.AddDate(0, 0, -days).UnixMilli()
		res, err := store.traceWindow(ctx, org, p, true)
		require.NoError(t, err)
		data, err := json.Marshal(res)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(oracleDir, fmt.Sprintf("%dd.json", days)), data, 0600))
	}
	samples := 0
	if input := os.Getenv("AIVISION_PRICING_BENCH_SAMPLES"); input != "" {
		samples, err = strconv.Atoi(input)
		require.NoError(t, err)
		require.True(t, samples >= 4 && samples <= 1000)
		require.NotEmpty(t, os.Getenv("SIGNOZ_TEST_AIVISION_BACKEND"))
	}
	noiseSize := 800 * 1024
	if samples > 0 {
		noiseSize = 256
	}
	var noise []tracePageIntegrationSpan
	for i := 221; i <= 252; i++ {
		foreign, _ := f.pair(space, i)
		foreign.resource["aivision.agent.id"] = "other-agent"
		foreign.attributes["input"] = strings.Repeat("x", noiseSize)
		noise = append(noise, foreign)
	}
	f.insert(t, noise)
	for _, days := range []int{1, 7} {
		p.From = end.AddDate(0, 0, -days).UnixMilli()
		p.PricingInventory = pricingDisabled
		_, err = store.traceMetricsWindow(ctx, org, p, false)
		if samples > 0 {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, errTraceWindowPayloadBudget)
		}
		p.PricingInventory = pricingMixed
		res, err := store.traceMetricsWindow(ctx, org, p, false)
		require.NoError(t, err)
		count := 208
		if days == 7 {
			count = 220
		}
		require.Len(t, res.(map[string]any)["raw"], count)
		p.PricingInventory = pricingGroups
		legacy, err := store.traceMetricsWindow(ctx, org, p, false)
		require.NoError(t, err)
		require.Equal(t, traceMetricsWindowContract, legacy.(map[string]any)["contract"])
	}
	if backend := os.Getenv("SIGNOZ_TEST_AIVISION_BACKEND"); backend != "" {
		h := &handler{backend: store, cfg: cfg, logger: logger}
		var commits atomic.Int64
		if os.Getenv("AIVISION_PRICING_CONCURRENT_WRITES") == "1" {
			require.Positive(t, samples)
			// Rotate a same-sized value on in-window Spans of the other Agent.
			// Both readers contend with writes to the same table and time range
			// while the target Agent and the expected billing results stay fixed.
			writeCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() {
				timer := time.NewTicker(20 * time.Millisecond)
				defer timer.Stop()
				for {
					select {
					case <-writeCtx.Done():
						done <- nil
						return
					case <-timer.C:
						n := commits.Load()
						result, e := db.ExecContext(writeCtx, "UPDATE "+store.tracesTable()+" SET status_message=? WHERE org_id=? AND space_id=? AND trace_id=? AND span_id=?", fmt.Sprintf("bench-%012d", n), org, space, noise[n%int64(len(noise))].traceID, noise[n%int64(len(noise))].spanID)
						if e != nil {
							if writeCtx.Err() != nil {
								e = nil
							}
							done <- e
							return
						}
						affected, e := result.RowsAffected()
						if e != nil || affected != 1 {
							done <- errors.NewInternalf(errors.CodeInternal, "writer affected %d rows: %v", affected, e)
							return
						}
						commits.Add(1)
					}
				}
			}()
			defer func() {
				cancel()
				require.NoError(t, <-done)
				require.Positive(t, commits.Load())
				t.Logf("committed concurrent updates: %d", commits.Load())
			}()
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/bench/write-count" {
				fmt.Fprint(w, commits.Load())
				return
			}
			r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: org}))
			// The legacy budget check reads 25 MiB over the remote database link
			// before returning 3036. Keep the ordinary inventory timeout unchanged.
			if samples == 0 && strings.HasSuffix(r.URL.Path, "/metrics-window") && r.Header.Get("X-AIVision-Pricing-Inventory") == "" {
				legacy := *h
				legacy.cfg.QueryTimeout = 180 * time.Second
				legacy.ReadModel(w, r)
				return
			}
			h.ReadModel(w, r)
		}))
		defer server.Close()
		python := os.Getenv("SIGNOZ_TEST_NATIVE_PYTHON")
		if python == "" {
			python = "python3"
		}
		cmd := exec.Command(python, "manage.py", "test", "apps.core.tests.test_agent_pricing_live")
		cmd.Dir = backend
		cmd.Env = append(os.Environ(), "PRICING_TEST_SIGNOZ="+server.URL, "PRICING_TEST_ORACLE="+oracleDir, "PRICING_TEST_SPACE="+space)
		output, err := cmd.CombinedOutput()
		t.Log(string(output))
		require.NoError(t, err)

		// After midnight only the target Agent contributes. Hold the same
		// 64 KiB response budget for both representations of these 207 calls.
		p.From = f.start.Add(1500 * time.Millisecond).UnixMilli()
		require.NoError(t, db.QueryRow("SELECT projection_context FROM "+store.readModelTable("trace_projections")+" WHERE org_id=? AND space_id=? LIMIT 1", org, space).Scan(&p.ProjectionContext))
		p.PricingInventory = pricingDisabled
		_, err = store.traceWindowRepresentation(ctx, org, p, false, 64<<10, true)
		require.ErrorIs(t, err, errTraceWindowPayloadBudget)
		p.PricingInventory = pricingMixed
		result, err := store.traceWindowRepresentation(ctx, org, p, false, 64<<10, true)
		require.NoError(t, err)
		aggregate := result.(map[string]any)
		require.Equal(t, pricingInventoryContract, aggregate["contract"])
		require.EqualValues(t, 207, aggregate["meta"].(map[string]any)["billableCalls"])
		p.PricingInventory = pricingGroups
		legacy, err := store.traceWindowRepresentation(ctx, org, p, false, 64<<10, true)
		require.NoError(t, err)
		require.Equal(t, pricingInventoryContract, legacy.(map[string]any)["contract"])

		// Even a clean legacy projection cannot authorize a physically
		// inconsistent Span. Preserve the evidence for the client's scope check.
		target, _ := f.pair(space, 2)
		resource, err := json.Marshal(map[string]string{"aivision.space.id": "wrong", "aivision.agent.id": "agent"})
		require.NoError(t, err)
		_, err = db.Exec("UPDATE "+store.tracesTable()+" SET resource_attributes=? WHERE org_id=? AND trace_id=? AND span_id=?", string(resource), org, target.traceID, target.spanID)
		require.NoError(t, err)
		p.PricingInventory = pricingMixed
		mixed, err := store.traceWindowRepresentation(ctx, org, p, false, 64<<10, true)
		require.NoError(t, err)
		residual := mixed.(map[string]any)["raw"].([]map[string]any)
		require.Len(t, residual, 1)
		require.Equal(t, target.traceID, residual[0]["traceId"])
	}
}

func checkPricingReceiptLayouts(t *testing.T, store *oceanBaseStore, org, prefix string, f tracePageIntegrationFixture) {
	t.Helper()
	ctx := context.Background()
	space := valuer.GenerateUUID().StringValue()
	receipt := func(amount string) []pricingGroup {
		return []pricingGroup{{Provider: "p", Model: "m", Values: map[string]string{"billableCalls": "1", "knownSubtotal": amount}}}
	}
	// Each Trace has a parent before midnight and a child after midnight.
	// Orphaned nested receipts deliberately carry a different amount.
	cases := []struct {
		name    string
		marker  any
		nested  any
		covered bool
	}{
		{"legacy", receipt("11"), receipt("999"), true},
		{"new", true, receipt("22"), true},
		{"decline", nil, receipt("999"), false},
		{"missing_receipt", true, nil, false},
		{"missing_marker", nil, receipt("999"), false},
		{"string_marker", "true", receipt("999"), false},
		{"false_marker", false, receipt("999"), false},
		{"known_empty", true, []pricingGroup{}, true},
	}
	f.start = time.Date(2026, 11, 8, 23, 59, 59, 0, time.UTC)
	var spans []tracePageIntegrationSpan
	expectedRaw := map[string][]string{}
	for i, tc := range cases {
		parent, child := f.pair(space, i+1)
		if tc.name == "known_empty" {
			child.attributes = map[string]any{"gen_ai.operation.name": "execute_tool"}
		}
		child.start, child.end = f.start.Add(2*time.Second).UnixNano(), f.start.Add(3*time.Second).UnixNano()
		spans = append(spans, parent, child)
		if !tc.covered {
			expectedRaw[parent.traceID] = []string{parent.spanID, child.spanID}
		}
	}
	f.insert(t, spans)
	_, err := store.backfillTraceSources(ctx, org, space, 100)
	require.NoError(t, err)
	p := nativeListParams{From: f.start.UnixMilli(), To: f.start.Add(time.Minute).UnixMilli(), SpaceID: space, User: "subject", AgentProduct: "Codex", AgentUUID: "agent", ProjectionContext: strings.Repeat("a", 64)}
	generation := integrationProjectionGeneration(t, store.db, prefix)
	for i, tc := range cases {
		parent := spans[2*i]
		stats := map[string]any{"publicCount": 7}
		if tc.nested != nil {
			stats["_pricingInventoryV1"] = tc.nested
		}
		expectedCalls := 1
		if tc.name == "known_empty" {
			expectedCalls = 0
		}
		row := map[string]any{"trace_id": parent.traceID, "start_time_unix_nano": fmt.Sprint(parent.start), "_statistics": stats, "usage": map[string]any{"costCoverage": map[string]int{"billableCalls": expectedCalls}}}
		if tc.name != "missing_marker" {
			row["_pricingInventoryV1"] = tc.marker
		}
		encoded, err := json.Marshal(row)
		require.NoError(t, err)
		projection := traceProjection{MaintenanceGeneration: generation, ProjectionContext: p.ProjectionContext, SpaceID: space, TraceID: parent.traceID, SourceRevision: 1, SemanticsVersion: 1, AgentUUID: p.AgentUUID, AgentProduct: p.AgentProduct, UserID: p.User, Period: p.From, NodeCount: 2, Row: encoded, Preview: validProjection().Preview}
		result, err := store.publishTraceProjection(ctx, org, projection)
		require.NoError(t, err)
		require.Equal(t, true, result.(map[string]any)["published"], tc.name)
	}
	t.Run("public_window", func(t *testing.T) {
		result, err := store.traceWindow(ctx, org, p, false)
		require.NoError(t, err)
		rows := result.(map[string]any)["rows"].([]map[string]any)
		require.Len(t, rows, len(cases))
		for _, row := range rows {
			require.NotContains(t, row, "_pricingInventoryV1")
			require.Equal(t, map[string]any{"publicCount": json.Number("7")}, row["_statistics"])
		}
	})
	t.Run("mixed_window", func(t *testing.T) {
		p.PricingInventory = pricingMixed
		result, err := store.traceMetricsWindow(ctx, org, p, false)
		require.NoError(t, err)
		mixed := result.(map[string]any)
		require.Equal(t, mixedPricingInventoryContract, mixed["contract"])
		require.EqualValues(t, len(cases), mixed["traceCount"])
		require.EqualValues(t, 2*len(cases), mixed["spanCount"])
		projected := mixed["projected"].(map[string]any)
		meta := projected["meta"].(map[string]any)
		require.EqualValues(t, 3, meta["traceCount"])
		require.EqualValues(t, 6, meta["spanCount"])
		require.EqualValues(t, 2, meta["billableCalls"])
		require.Equal(t, []pricingGroup{{Provider: "p", Model: "m", Values: map[string]string{"billableCalls": "2", "knownSubtotal": "33"}}}, projected["groups"])
		raw := mixed["raw"].([]map[string]any)
		require.Len(t, raw, len(expectedRaw))
		for _, trace := range raw {
			id := trace["traceId"].(string)
			want, found := expectedRaw[id]
			require.True(t, found, "unexpected residual Trace %s", id)
			var ids []string
			for _, span := range trace["spans"].([]map[string]any) {
				ids = append(ids, span["span_id"].(string))
			}
			require.ElementsMatch(t, want, ids)
			delete(expectedRaw, id)
		}
		require.Empty(t, expectedRaw)
	})
}

func TestPricingContextCrossBoundaryWindows(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("requires an isolated SQL database")
	}
	ctx := context.Background()
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	prefix := "pctx_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	org := valuer.GenerateUUID().StringValue()
	space := valuer.GenerateUUID().StringValue()
	cfg := config{TablePrefix: prefix, Enabled: true, QueryTimeout: 45 * time.Second, MaxQueryRange: 31 * 24 * time.Hour, MaxLimit: 500}
	store := &oceanBaseStore{db: db, cfg: cfg}
	logger := slog.New(slog.DiscardHandler)
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-pricing-context-test"}, logger))
	defer func() {
		rows, err := db.Query("SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE() AND LEFT(table_name,?)=?", len(prefix)+1, prefix+"_")
		require.NoError(t, err)
		var tables []string
		for rows.Next() {
			var table string
			require.NoError(t, rows.Scan(&table))
			tables = append(tables, table)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		for _, table := range tables {
			_, err = db.Exec("DROP TABLE `" + table + "`")
			require.NoError(t, err)
		}
	}()

	tBoundary := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	uBoundary := tBoundary.Add(10 * time.Second)
	f := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: tBoundary}

	// Trace A: billable parent P at T - 1ms (with heavy IO), billable child C at T.
	traceA := fmt.Sprintf("%032x", 1)
	spanP := tracePageIntegrationSpan{
		scope: space, traceID: traceA, spanID: "1111111111111111", start: tBoundary.Add(-time.Millisecond).UnixNano(), end: tBoundary.UnixNano(),
		resource: map[string]any{"aivision.space.id": space, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse", "host.name": "strip-host"},
		attributes: map[string]any{
			"langfuse.observation.type": "GENERATION",
			"gen_ai.provider.name":      "openai",
			"gen_ai.request.model":      "gpt-4.1",
			"gen_ai.usage.total_cost":   "0.01",
			"gen_ai.input.messages":     strings.Repeat("large-parent-prompt-", 2048),
		},
	}
	spanC := tracePageIntegrationSpan{
		scope: space, traceID: traceA, spanID: "2222222222222222", parent: spanP.spanID, start: tBoundary.UnixNano(), end: tBoundary.Add(time.Millisecond).UnixNano(),
		resource: map[string]any{"aivision.space.id": space, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse"},
		attributes: map[string]any{
			"langfuse.observation.type": "GENERATION",
			"gen_ai.provider.name":      "openai",
			"gen_ai.request.model":      "gpt-4.1",
			"gen_ai.usage.total_cost":   "0.01",
		},
	}
	// Trace B: independent billable call reusing the exact same span ID as C at T + 1ms.
	traceB := fmt.Sprintf("%032x", 2)
	spanB := tracePageIntegrationSpan{
		scope: space, traceID: traceB, spanID: spanC.spanID, start: tBoundary.Add(time.Millisecond).UnixNano(), end: tBoundary.Add(2 * time.Millisecond).UnixNano(),
		resource: map[string]any{"aivision.space.id": space, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse"},
		attributes: map[string]any{
			"langfuse.observation.type": "GENERATION",
			"gen_ai.provider.name":      "openai",
			"gen_ai.request.model":      "gpt-4.1",
			"gen_ai.usage.total_cost":   "0.01",
		},
	}
	// Trace C: call strictly at exclusive upper bound U.
	traceC := fmt.Sprintf("%032x", 3)
	spanU := tracePageIntegrationSpan{
		scope: space, traceID: traceC, spanID: "3333333333333333", start: uBoundary.UnixNano(), end: uBoundary.Add(time.Millisecond).UnixNano(),
		resource: map[string]any{"aivision.space.id": space, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse"},
		attributes: map[string]any{
			"langfuse.observation.type": "GENERATION",
			"gen_ai.provider.name":      "openai",
			"gen_ai.request.model":      "gpt-4.1",
			"gen_ai.usage.total_cost":   "0.01",
		},
	}
	f.insert(t, []tracePageIntegrationSpan{spanP, spanC, spanB, spanU})
	_, err = db.Exec("UPDATE "+store.tracesTable()+" SET agent_product='langfuse' WHERE org_id=? AND space_id=?", org, space)
	require.NoError(t, err)
	_, err = store.backfillTraceSources(ctx, org, space, 100)
	require.NoError(t, err)

	ctxHash := strings.Repeat("b", 64)
	checkAllWindows := func(t *testing.T, label string, projected bool) {
		scopes := []struct {
			name    string
			product string
			agent   string
			mode    pricingWindowMode
		}{
			{"space", "", "", pricingDisabled},
			{"product_langfuse", "langfuse", "", pricingDisabled},
			{"agent_mixed", "langfuse", "agent", pricingMixed},
			{"agent_observations", "langfuse", "agent", pricingObservations},
		}
		for _, sc := range scopes {
			t.Run(label+"/"+sc.name, func(t *testing.T) {
				// [T - 1s, T): Trace A crosses upper bound (max_timestamp=T) so it stays raw/residual with context C.
				p1 := nativeListParams{From: tBoundary.Add(-time.Second).UnixMilli(), To: tBoundary.UnixMilli(), SpaceID: space, User: "subject", AgentProduct: sc.product, AgentUUID: sc.agent, ProjectionContext: ctxHash, PricingInventory: sc.mode, PricingContext: true}
				r1, err := store.traceMetricsWindow(ctx, org, p1, false)
				require.NoError(t, err)
				m1 := r1.(map[string]any)
				raw1 := m1["raw"].([]map[string]any)
				require.Len(t, raw1, 1)
				require.Equal(t, traceA, raw1[0]["traceId"])
				require.Len(t, raw1[0]["spans"].([]map[string]any), 1)
				ctx1 := raw1[0]["contextSpans"].([]map[string]any)
				require.Len(t, ctx1, 1)
				require.Equal(t, spanC.spanID, ctx1[0]["span_id"])
				if sc.mode == pricingMixed {
					require.Equal(t, mixedPricingInventoryContract, m1["contract"])
					require.Equal(t, "v1", m1["pricingContext"])
					require.EqualValues(t, 1, m1["contextSpanCount"])
					require.EqualValues(t, 1, m1["traceCount"])
					require.EqualValues(t, 1, m1["spanCount"])
					projMeta := m1["projected"].(map[string]any)["meta"].(map[string]any)
					require.EqualValues(t, 0, projMeta["traceCount"])
					require.EqualValues(t, 0, projMeta["spanCount"])
				} else {
					meta1 := m1["meta"].(map[string]any)
					require.Equal(t, traceMetricsWindowContract, m1["contract"])
					require.Equal(t, "v1", meta1["pricingContext"])
					require.EqualValues(t, 1, meta1["contextSpanCount"])
					require.EqualValues(t, 0, meta1["projectedTraceCount"])
					require.EqualValues(t, 1, meta1["rawTraceCount"])
					require.EqualValues(t, 1, meta1["spanCount"])
					require.EqualValues(t, 1, meta1["rawSpanCount"])
					require.Empty(t, m1["rows"].([]map[string]any))
				}

				// [T, U): Trace A stays raw/residual with stripped context P; Trace B moves from raw -> projected after projection; Trace C excluded.
				p2 := p1
				p2.From = tBoundary.UnixMilli()
				p2.To = uBoundary.UnixMilli()
				r2, err := store.traceMetricsWindow(ctx, org, p2, false)
				require.NoError(t, err)
				m2 := r2.(map[string]any)
				raw2 := m2["raw"].([]map[string]any)
				if sc.mode == pricingMixed {
					require.Equal(t, mixedPricingInventoryContract, m2["contract"])
					require.Equal(t, "v1", m2["pricingContext"])
					require.EqualValues(t, 1, m2["contextSpanCount"])
					require.EqualValues(t, 2, m2["traceCount"])
					require.EqualValues(t, 2, m2["spanCount"])
					proj2 := m2["projected"].(map[string]any)
					projMeta2 := proj2["meta"].(map[string]any)
					if projected {
						require.EqualValues(t, 1, projMeta2["traceCount"])
						require.EqualValues(t, 1, projMeta2["spanCount"])
						require.EqualValues(t, 1, projMeta2["billableCalls"])
						require.Equal(t, []pricingGroup{{Provider: "openai", Model: "gpt-4.1", Values: map[string]string{"billableCalls": "1", "knownCostCalls": "1", "reportedCalls": "1", "knownSubtotal": "10000000000"}}}, proj2["groups"])
						require.Len(t, raw2, 1)
						require.Equal(t, traceA, raw2[0]["traceId"])
					} else {
						require.EqualValues(t, 0, projMeta2["traceCount"])
						require.EqualValues(t, 0, projMeta2["spanCount"])
						require.Len(t, raw2, 2)
					}
				} else {
					meta2 := m2["meta"].(map[string]any)
					rows2 := m2["rows"].([]map[string]any)
					require.Equal(t, traceMetricsWindowContract, m2["contract"])
					require.Equal(t, "v1", meta2["pricingContext"])
					require.EqualValues(t, 1, meta2["contextSpanCount"])
					require.EqualValues(t, 2, meta2["spanCount"])
					if projected {
						require.Equal(t, false, meta2["raw"])
						require.EqualValues(t, 1, meta2["projectedTraceCount"])
						require.EqualValues(t, 1, meta2["rawTraceCount"])
						require.EqualValues(t, 1, meta2["rawSpanCount"])
						require.Len(t, rows2, 1)
						require.Equal(t, traceB, rows2[0]["trace_id"])
						require.Len(t, raw2, 1)
						require.Equal(t, traceA, raw2[0]["traceId"])
					} else {
						require.EqualValues(t, 0, meta2["projectedTraceCount"])
						require.EqualValues(t, 2, meta2["rawTraceCount"])
						require.EqualValues(t, 2, meta2["rawSpanCount"])
						require.Empty(t, rows2)
						require.Len(t, raw2, 2)
					}
				}
				var foundA bool
				for _, detail := range raw2 {
					require.NotEqual(t, traceC, detail["traceId"])
					if detail["traceId"] == traceA {
						foundA = true
						ctx2 := detail["contextSpans"].([]map[string]any)
						require.Len(t, ctx2, 1)
						require.Equal(t, spanP.spanID, ctx2[0]["span_id"])
						require.NotContains(t, ctx2[0]["attributes"].(map[string]any), "gen_ai.input.messages")
						require.NotContains(t, ctx2[0]["resource_attributes"].(map[string]any), "host.name")
					}
					if detail["traceId"] == traceB {
						require.False(t, projected, "projected traceB must not fall back to raw on [T, U)")
						emptyCtx, ok := detail["contextSpans"].([]map[string]any)
						require.True(t, ok)
						require.NotNil(t, emptyCtx)
						require.Empty(t, emptyCtx)
					}
				}
				require.True(t, foundA)

				// Ordinary caller without PricingContext gets no context metadata or spans.
				p2Plain := p2
				p2Plain.PricingContext = false
				plain, err := store.traceMetricsWindow(ctx, org, p2Plain, false)
				require.NoError(t, err)
				plainMap := plain.(map[string]any)
				require.NotContains(t, plainMap, "pricingContext")
				if meta, ok := plainMap["meta"].(map[string]any); ok {
					require.NotContains(t, meta, "pricingContext")
				}
				for _, detail := range plainMap["raw"].([]map[string]any) {
					require.NotContains(t, detail, "contextSpans")
				}

				// [T - 1s, U): both Trace A and Trace B fit inside window; Trace C excluded; zero context spans.
				p3 := p1
				p3.From = tBoundary.Add(-time.Second).UnixMilli()
				p3.To = uBoundary.UnixMilli()
				r3, err := store.traceMetricsWindow(ctx, org, p3, false)
				require.NoError(t, err)
				m3 := r3.(map[string]any)
				if sc.mode == pricingMixed {
					if projected {
						require.Equal(t, pricingInventoryContract, m3["contract"])
						meta3 := m3["meta"].(map[string]any)
						require.Equal(t, "v1", meta3["pricingContext"])
						require.EqualValues(t, 0, meta3["contextSpanCount"])
						require.EqualValues(t, 2, meta3["traceCount"])
						require.EqualValues(t, 3, meta3["spanCount"])
						require.EqualValues(t, 3, meta3["billableCalls"])
					} else {
						require.Equal(t, mixedPricingInventoryContract, m3["contract"])
						require.Equal(t, "v1", m3["pricingContext"])
						require.EqualValues(t, 0, m3["contextSpanCount"])
						require.EqualValues(t, 2, m3["traceCount"])
						require.EqualValues(t, 3, m3["spanCount"])
						raw3 := m3["raw"].([]map[string]any)
						require.Len(t, raw3, 2)
						for _, detail := range raw3 {
							emptyCtx, ok := detail["contextSpans"].([]map[string]any)
							require.True(t, ok)
							require.NotNil(t, emptyCtx)
							require.Empty(t, emptyCtx)
						}
					}
				} else {
					meta3 := m3["meta"].(map[string]any)
					require.Equal(t, traceMetricsWindowContract, m3["contract"])
					require.Equal(t, "v1", meta3["pricingContext"])
					require.EqualValues(t, 0, meta3["contextSpanCount"])
					require.EqualValues(t, 3, meta3["spanCount"])
					if projected {
						require.Equal(t, false, meta3["raw"])
						require.EqualValues(t, 2, meta3["projectedTraceCount"])
						require.EqualValues(t, 0, meta3["rawTraceCount"])
						require.EqualValues(t, 0, meta3["rawSpanCount"])
						require.Len(t, m3["rows"].([]map[string]any), 2)
						require.Empty(t, m3["raw"].([]map[string]any))
					} else {
						require.EqualValues(t, 0, meta3["projectedTraceCount"])
						require.EqualValues(t, 2, meta3["rawTraceCount"])
						require.EqualValues(t, 3, meta3["rawSpanCount"])
						require.Empty(t, m3["rows"].([]map[string]any))
						raw3 := m3["raw"].([]map[string]any)
						require.Len(t, raw3, 2)
						for _, detail := range raw3 {
							emptyCtx, ok := detail["contextSpans"].([]map[string]any)
							require.True(t, ok)
							require.NotNil(t, emptyCtx)
							require.Empty(t, emptyCtx)
						}
					}
				}

				// [T + 1ms, U): only Trace B is in-window; zero context spans.
				p4 := p1
				p4.From = tBoundary.Add(time.Millisecond).UnixMilli()
				p4.To = uBoundary.UnixMilli()
				r4, err := store.traceMetricsWindow(ctx, org, p4, false)
				require.NoError(t, err)
				m4 := r4.(map[string]any)
				if sc.mode == pricingMixed {
					if projected {
						require.Equal(t, pricingInventoryContract, m4["contract"])
						meta4 := m4["meta"].(map[string]any)
						require.Equal(t, "v1", meta4["pricingContext"])
						require.EqualValues(t, 0, meta4["contextSpanCount"])
						require.EqualValues(t, 1, meta4["traceCount"])
						require.EqualValues(t, 1, meta4["spanCount"])
						require.EqualValues(t, 1, meta4["billableCalls"])
					} else {
						require.Equal(t, mixedPricingInventoryContract, m4["contract"])
						require.Equal(t, "v1", m4["pricingContext"])
						require.EqualValues(t, 0, m4["contextSpanCount"])
						require.EqualValues(t, 1, m4["traceCount"])
						require.EqualValues(t, 1, m4["spanCount"])
						raw4 := m4["raw"].([]map[string]any)
						require.Len(t, raw4, 1)
						emptyCtx, ok := raw4[0]["contextSpans"].([]map[string]any)
						require.True(t, ok)
						require.NotNil(t, emptyCtx)
						require.Empty(t, emptyCtx)
					}
				} else {
					meta4 := m4["meta"].(map[string]any)
					require.Equal(t, traceMetricsWindowContract, m4["contract"])
					require.Equal(t, "v1", meta4["pricingContext"])
					require.EqualValues(t, 0, meta4["contextSpanCount"])
					require.EqualValues(t, 1, meta4["spanCount"])
					if projected {
						require.Equal(t, false, meta4["raw"])
						require.EqualValues(t, 1, meta4["projectedTraceCount"])
						require.EqualValues(t, 0, meta4["rawTraceCount"])
						require.EqualValues(t, 0, meta4["rawSpanCount"])
						rows4 := m4["rows"].([]map[string]any)
						require.Len(t, rows4, 1)
						require.Equal(t, traceB, rows4[0]["trace_id"])
						require.Empty(t, m4["raw"].([]map[string]any))
					} else {
						require.EqualValues(t, 0, meta4["projectedTraceCount"])
						require.EqualValues(t, 1, meta4["rawTraceCount"])
						require.EqualValues(t, 1, meta4["rawSpanCount"])
						require.Empty(t, m4["rows"].([]map[string]any))
						raw4 := m4["raw"].([]map[string]any)
						require.Len(t, raw4, 1)
						require.Equal(t, traceB, raw4[0]["traceId"])
						emptyCtx, ok := raw4[0]["contextSpans"].([]map[string]any)
						require.True(t, ok)
						require.NotNil(t, emptyCtx)
						require.Empty(t, emptyCtx)
					}
				}
			})
		}
	}

	checkAllWindows(t, "before_projection", false)

	// Publish clean projections for Trace A and Trace B (simulating maintain_trace_read_model).
	generation := integrationProjectionGeneration(t, db, prefix)
	for _, spec := range []struct {
		id     string
		start  int64
		nodes  int64
		groups []pricingGroup
		calls  int
	}{
		{traceA, spanP.start, 2, []pricingGroup{{Provider: "openai", Model: "gpt-4.1", Values: map[string]string{"billableCalls": "2", "knownCostCalls": "2", "reportedCalls": "2", "overlap": "1"}}}, 2},
		{traceB, spanB.start, 1, []pricingGroup{{Provider: "openai", Model: "gpt-4.1", Values: map[string]string{"billableCalls": "1", "knownCostCalls": "1", "reportedCalls": "1", "knownSubtotal": "10000000000"}}}, 1},
	} {
		rowJSON, err := json.Marshal(map[string]any{
			"trace_id":             spec.id,
			"start_time_unix_nano": fmt.Sprint(spec.start),
			"_statistics":          map[string]any{"_pricingInventoryV1": spec.groups},
			"_pricingInventoryV1":  true,
			"usage":                map[string]any{"costCoverage": map[string]int{"billableCalls": spec.calls}},
		})
		require.NoError(t, err)
		proj := traceProjection{
			MaintenanceGeneration: generation, ProjectionContext: ctxHash,
			SpaceID: space, TraceID: spec.id, SourceRevision: 1, SemanticsVersion: 1,
			AgentUUID: "agent", AgentProduct: "langfuse", UserID: "subject",
			Period: spec.start / 1e6, NodeCount: spec.nodes, Row: rowJSON, Preview: validProjection().Preview,
		}
		res, err := store.publishTraceProjection(ctx, org, proj)
		require.NoError(t, err)
		require.Equal(t, true, res.(map[string]any)["published"])
	}

	checkAllWindows(t, "after_projection", true)

	// Control (a): non-billable parent (TOOL) at T - 1ms with billable child at T
	// arrives in contextSpans with non-billable attributes preserved and tool args stripped.
	t.Run("control_non_billable_parent", func(t *testing.T) {
		ctrlSpace := valuer.GenerateUUID().StringValue()
		traceTool := fmt.Sprintf("%032x", 101)
		traceIndep := fmt.Sprintf("%032x", 102)
		toolParent := tracePageIntegrationSpan{
			scope: ctrlSpace, traceID: traceTool, spanID: "4444444444444444",
			start: tBoundary.Add(-time.Millisecond).UnixNano(), end: tBoundary.UnixNano(),
			resource: map[string]any{"aivision.space.id": ctrlSpace, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse"},
			attributes: map[string]any{
				"langfuse.observation.type":  "TOOL",
				"gen_ai.operation.name":      "execute_tool",
				"gen_ai.tool.call.arguments": strings.Repeat("tool-args-", 1024),
			},
		}
		genChild := tracePageIntegrationSpan{
			scope: ctrlSpace, traceID: traceTool, spanID: "5555555555555555", parent: toolParent.spanID,
			start: tBoundary.UnixNano(), end: tBoundary.Add(time.Millisecond).UnixNano(),
			resource: map[string]any{"aivision.space.id": ctrlSpace, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse"},
			attributes: map[string]any{
				"langfuse.observation.type": "GENERATION",
				"gen_ai.provider.name":      "openai",
				"gen_ai.request.model":      "gpt-4.1",
				"gen_ai.usage.total_cost":   "0.01",
			},
		}
		indepCall := tracePageIntegrationSpan{
			scope: ctrlSpace, traceID: traceIndep, spanID: "6666666666666666",
			start: tBoundary.Add(time.Millisecond).UnixNano(), end: tBoundary.Add(2 * time.Millisecond).UnixNano(),
			resource: map[string]any{"aivision.space.id": ctrlSpace, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse"},
			attributes: map[string]any{
				"langfuse.observation.type": "GENERATION",
				"gen_ai.provider.name":      "openai",
				"gen_ai.request.model":      "gpt-4.1",
				"gen_ai.usage.total_cost":   "0.01",
			},
		}
		f.insert(t, []tracePageIntegrationSpan{toolParent, genChild, indepCall})
		_, err := db.Exec("UPDATE "+store.tracesTable()+" SET agent_product='langfuse' WHERE org_id=? AND space_id=?", org, ctrlSpace)
		require.NoError(t, err)
		_, err = store.backfillTraceSources(ctx, org, ctrlSpace, 100)
		require.NoError(t, err)

		for _, sc := range []struct {
			name, product, agent string
			mode                 pricingWindowMode
		}{
			{"space", "", "", pricingDisabled},
			{"product_langfuse", "langfuse", "", pricingDisabled},
			{"agent_mixed", "langfuse", "agent", pricingMixed},
		} {
			t.Run(sc.name, func(t *testing.T) {
				p := nativeListParams{From: tBoundary.UnixMilli(), To: uBoundary.UnixMilli(), SpaceID: ctrlSpace, User: "subject", AgentProduct: sc.product, AgentUUID: sc.agent, ProjectionContext: ctxHash, PricingInventory: sc.mode, PricingContext: true}
				res, err := store.traceMetricsWindow(ctx, org, p, false)
				require.NoError(t, err)
				body := res.(map[string]any)
				raw := body["raw"].([]map[string]any)
				require.Len(t, raw, 2)
				var foundTool bool
				for _, detail := range raw {
					if detail["traceId"] == traceTool {
						foundTool = true
						ctxSpans := detail["contextSpans"].([]map[string]any)
						require.Len(t, ctxSpans, 1)
						require.Equal(t, toolParent.spanID, ctxSpans[0]["span_id"])
						attrs := ctxSpans[0]["attributes"].(map[string]any)
						require.Equal(t, "TOOL", attrs["langfuse.observation.type"])
						require.Equal(t, "execute_tool", attrs["gen_ai.operation.name"])
						require.NotContains(t, attrs, "gen_ai.tool.call.arguments")
					} else if detail["traceId"] == traceIndep {
						emptyCtx, ok := detail["contextSpans"].([]map[string]any)
						require.True(t, ok)
						require.NotNil(t, emptyCtx)
						require.Empty(t, emptyCtx)
					}
				}
				require.True(t, foundTool)
			})
		}
	})

	// Control (b): billable grandparent (GENERATION at T - 2ms) -> non-billable tool
	// wrapper (TOOL at T - 1ms) -> billable child (GENERATION at T) loads both
	// out-of-window ancestors in contextSpans with allowlisted attributes preserved.
	t.Run("control_billable_grandparent_through_tool_wrapper", func(t *testing.T) {
		ctrlSpace := valuer.GenerateUUID().StringValue()
		traceGrand := fmt.Sprintf("%032x", 201)
		gp := tracePageIntegrationSpan{
			scope: ctrlSpace, traceID: traceGrand, spanID: "7777777777777777",
			start: tBoundary.Add(-2 * time.Millisecond).UnixNano(), end: tBoundary.UnixNano(),
			resource: map[string]any{"aivision.space.id": ctrlSpace, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse"},
			attributes: map[string]any{
				"langfuse.observation.type": "GENERATION",
				"gen_ai.request.model":      "gpt-4.1",
				"gen_ai.input.messages":     strings.Repeat("gp-prompt-", 1024),
			},
		}
		wrapper := tracePageIntegrationSpan{
			scope: ctrlSpace, traceID: traceGrand, spanID: "8888888888888888", parent: gp.spanID,
			start: tBoundary.Add(-time.Millisecond).UnixNano(), end: tBoundary.UnixNano(),
			resource: map[string]any{"aivision.space.id": ctrlSpace, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse"},
			attributes: map[string]any{
				"langfuse.observation.type": "TOOL",
				"gen_ai.operation.name":     "execute_tool",
				"gen_ai.tool.call.result":   strings.Repeat("tool-result-", 1024),
			},
		}
		child := tracePageIntegrationSpan{
			scope: ctrlSpace, traceID: traceGrand, spanID: "9999999999999999", parent: wrapper.spanID,
			start: tBoundary.UnixNano(), end: tBoundary.Add(time.Millisecond).UnixNano(),
			resource: map[string]any{"aivision.space.id": ctrlSpace, "aivision.agent.id": "agent", "aivision.agent.product": "langfuse"},
			attributes: map[string]any{
				"langfuse.observation.type": "GENERATION",
				"gen_ai.provider.name":      "openai",
				"gen_ai.request.model":      "gpt-4.1",
				"gen_ai.usage.total_cost":   "0.01",
			},
		}
		f.insert(t, []tracePageIntegrationSpan{gp, wrapper, child})
		_, err := db.Exec("UPDATE "+store.tracesTable()+" SET agent_product='langfuse' WHERE org_id=? AND space_id=?", org, ctrlSpace)
		require.NoError(t, err)
		_, err = store.backfillTraceSources(ctx, org, ctrlSpace, 100)
		require.NoError(t, err)

		for _, sc := range []struct {
			name, product, agent string
			mode                 pricingWindowMode
		}{
			{"space", "", "", pricingDisabled},
			{"product_langfuse", "langfuse", "", pricingDisabled},
			{"agent_mixed", "langfuse", "agent", pricingMixed},
		} {
			t.Run(sc.name, func(t *testing.T) {
				p := nativeListParams{From: tBoundary.UnixMilli(), To: uBoundary.UnixMilli(), SpaceID: ctrlSpace, User: "subject", AgentProduct: sc.product, AgentUUID: sc.agent, ProjectionContext: ctxHash, PricingInventory: sc.mode, PricingContext: true}
				res, err := store.traceMetricsWindow(ctx, org, p, false)
				require.NoError(t, err)
				body := res.(map[string]any)
				raw := body["raw"].([]map[string]any)
				require.Len(t, raw, 1)
				require.Equal(t, traceGrand, raw[0]["traceId"])
				require.Len(t, raw[0]["spans"].([]map[string]any), 1)
				ctxSpans := raw[0]["contextSpans"].([]map[string]any)
				require.Len(t, ctxSpans, 2)
				// Ordered by timestamp: grandparent (T-2ms), then tool wrapper (T-1ms).
				require.Equal(t, gp.spanID, ctxSpans[0]["span_id"])
				require.Equal(t, "", ctxSpans[0]["parent_span_id"])
				gpAttrs := ctxSpans[0]["attributes"].(map[string]any)
				require.Equal(t, "GENERATION", gpAttrs["langfuse.observation.type"])
				require.Equal(t, "gpt-4.1", gpAttrs["gen_ai.request.model"])
				require.NotContains(t, gpAttrs, "gen_ai.input.messages")

				require.Equal(t, wrapper.spanID, ctxSpans[1]["span_id"])
				require.Equal(t, gp.spanID, ctxSpans[1]["parent_span_id"])
				wrapperAttrs := ctxSpans[1]["attributes"].(map[string]any)
				require.Equal(t, "TOOL", wrapperAttrs["langfuse.observation.type"])
				require.Equal(t, "execute_tool", wrapperAttrs["gen_ai.operation.name"])
				require.NotContains(t, wrapperAttrs, "gen_ai.tool.call.result")

				if sc.mode == pricingMixed {
					require.EqualValues(t, 2, body["contextSpanCount"])
					require.EqualValues(t, 1, body["spanCount"])
				} else {
					meta := body["meta"].(map[string]any)
					require.EqualValues(t, 2, meta["contextSpanCount"])
					require.EqualValues(t, 1, meta["spanCount"])
				}
			})
		}
	})
}
