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
