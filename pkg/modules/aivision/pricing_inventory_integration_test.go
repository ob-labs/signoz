package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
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
	_, err = store.backfillTraceSources(ctx, org, space, 500)
	require.NoError(t, err)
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
	var noise []tracePageIntegrationSpan
	for i := 221; i <= 252; i++ {
		foreign, _ := f.pair(space, i)
		foreign.resource["aivision.agent.id"] = "other-agent"
		foreign.attributes["input"] = strings.Repeat("x", 800*1024)
		noise = append(noise, foreign)
	}
	f.insert(t, noise)
	for _, days := range []int{1, 7} {
		p.From = end.AddDate(0, 0, -days).UnixMilli()
		p.PricingInventory = false
		_, err = store.traceMetricsWindow(ctx, org, p, false)
		require.ErrorIs(t, err, errTraceWindowPayloadBudget)
		p.PricingInventory = true
		res, err := store.traceMetricsWindow(ctx, org, p, false)
		require.NoError(t, err)
		count := 208
		if days == 7 {
			count = 220
		}
		require.Len(t, res.(map[string]any)["raw"], count)
	}
	if backend := os.Getenv("SIGNOZ_TEST_AIVISION_BACKEND"); backend != "" {
		h := &handler{backend: store, cfg: cfg, logger: logger}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: org}))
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
		p.PricingInventory = false
		_, err = store.traceWindowRepresentation(ctx, org, p, false, 64<<10, true)
		require.ErrorIs(t, err, errTraceWindowPayloadBudget)
		p.PricingInventory = true
		result, err := store.traceWindowRepresentation(ctx, org, p, false, 64<<10, true)
		require.NoError(t, err)
		aggregate := result.(map[string]any)
		require.Equal(t, pricingInventoryContract, aggregate["contract"])
		require.EqualValues(t, 207, aggregate["meta"].(map[string]any)["billableCalls"])
	}
}
