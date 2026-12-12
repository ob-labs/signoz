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
	"sync"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

// Real SQL and both production providers. The foreground subprocess never
// receives fixture bodies; background preparation runs in a separate process.
func TestOceanBasePreparedTraceList(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set an isolated SQL DSN for paired summary pagination")
	}
	backend, python := os.Getenv("SIGNOZ_TEST_AIVISION_BACKEND"), os.Getenv("SIGNOZ_TEST_NATIVE_PYTHON")
	require.NotEmpty(t, backend)
	require.NotEmpty(t, python)
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	prefix := "list_summary_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	org := valuer.GenerateUUID().StringValue()
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-test"}, slog.New(slog.DiscardHandler)))
	t.Cleanup(func() {
		for _, suffix := range []string{"trace_list_rows", "trace_list_jobs", "traces", "logs", "metric_samples", "trace_sources", "trace_projections", "trace_projection_coverage", "projection_maintenance"} {
			_, e := db.Exec("DROP TABLE IF EXISTS `" + prefix + "_" + suffix + "`")
			require.NoError(t, e)
		}
	})
	start := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	var lastWire string
	fixture := tracePageIntegrationFixture{db: db, table: "`" + prefix + "_traces`", org: org, start: start, lastWire: &lastWire}
	largeAttributes := 0
	for trace := 0; trace < 40; trace++ {
		count := 23
		if trace < 4 {
			count = 24
		}
		if trace == 39 {
			count = 360
		}
		root, _ := fixture.pair("scope", trace)
		batch := make([]tracePageIntegrationSpan, 0, count)
		for i := 0; i < count; i++ {
			span := root
			span.spanID = fmt.Sprintf("%016x", i+1)
			if i > 0 {
				span.parent = fmt.Sprintf("%016x", 1)
			}
			span.start += int64(trace)*int64(time.Second) + int64(i)
			span.end = span.start + int64(time.Second)
			span.resource = map[string]any{"aivision.space.id": "scope", "aivision.agent.id": "agent", "ant.agent.product": "OpenCode", "ant.agent.env": "prod"}
			span.attributes = map[string]any{"gen_ai.operation.name": "chat", "gen_ai.conversation.id": fmt.Sprintf("session-%d", trace%5), "gen_ai.user.id": "tester", "gen_ai.usage.input_tokens": 10, "gen_ai.usage.output_tokens": 2, "gen_ai.input.messages": strings.Repeat("h", 4096), "gen_ai.output.messages": "done"}
			if trace == 39 {
				span.attributes["gen_ai.input.messages"] = strings.Repeat("<", 1200) + strings.Repeat("x", (1989*1024*1024)/(100*360)-7200)
				span.attributes["padding"] = ""
				encoded, e := json.Marshal(span.attributes)
				require.NoError(t, e)
				span.attributes["padding"] = strings.Repeat("y", (2355*1024*1024)/(100*360)-len(encoded))
				encoded, e = json.Marshal(span.attributes)
				require.NoError(t, e)
				largeAttributes += len(encoded)
			}
			batch = append(batch, span)
		}
		insertPreparedListFixture(t, fixture, batch)
	}
	giant, _ := fixture.pair("scope", 40)
	giant.start += int64(2 * time.Second)
	giant.end = giant.start + int64(time.Second)
	giant.resource = map[string]any{"aivision.space.id": "scope", "aivision.agent.id": "agent", "ant.agent.env": "prod"}
	giant.attributes = map[string]any{"gen_ai.operation.name": "chat", "gen_ai.user.id": "tester", "gen_ai.usage.input_tokens": 5, "gen_ai.usage.output_tokens": 1, "gen_ai.input.messages": strings.Repeat("z", 20<<20) + "UNIQUE_GIANT_TAIL_MATCH", "gen_ai.output.messages": "giant-output"}
	insertPreparedListFixture(t, fixture, []tracePageIntegrationSpan{giant})
	boundaryRoot, boundaryChild := fixture.pair("scope", 41)
	boundaryRoot.start -= int64(time.Second)
	boundaryRoot.end = boundaryRoot.start + int64(time.Millisecond)
	boundaryRoot.attributes["gen_ai.input.messages"] = "outside-window"
	boundaryChild.start += int64(10 * time.Second)
	boundaryChild.end = boundaryChild.start + int64(time.Second)
	boundaryChild.attributes["gen_ai.input.messages"] = "boundary-selected"
	insertPreparedListFixture(t, fixture, []tracePageIntegrationSpan{boundaryRoot, boundaryChild})
	other, _ := fixture.pair("scope", 42)
	other.resource["aivision.agent.id"] = "other-agent"
	insertPreparedListFixture(t, fixture, []tracePageIntegrationSpan{other})
	outside, _ := fixture.pair("other-space", 43)
	insertPreparedListFixture(t, fixture, []tracePageIntegrationSpan{outside})
	wide := os.Getenv("SIGNOZ_TEST_TRACE_LIST_STRESS") == "1"
	extra := 0
	if wide {
		extra = 2100
		for i := 0; i < extra; i++ {
			span, _ := fixture.pair("scope", 1000+i)
			span.start = start.Add(-14*24*time.Hour).UnixNano() + int64(i)*int64(14*24*time.Hour)/int64(extra)
			span.end = span.start + int64(time.Second)
			span.resource = map[string]any{"aivision.space.id": "scope", "aivision.agent.id": "agent", "ant.agent.env": "prod"}
			span.attributes = map[string]any{"gen_ai.operation.name": "chat", "gen_ai.user.id": "tester", "gen_ai.usage.input_tokens": 1, "gen_ai.usage.output_tokens": 1, "gen_ai.input.messages": strings.Repeat("w", 256<<10), "gen_ai.output.messages": "wide-output"}
			if os.Getenv("SIGNOZ_TEST_TRACE_LIST_FILTER_STRESS") == "1" {
				span.end = span.start + int64(time.Duration(1+i%3)*time.Second)
				span.resource["ant.agent.env"] = []string{"prod", "staging"}[i%2]
				span.resource["ant.agent.scene"] = []string{"chat", "batch"}[i%2]
				span.attributes["gen_ai.user.id"] = fmt.Sprintf("wide-user-%d", i%4)
				span.attributes["langfuse.trace.tags"] = []string{[]string{"cohort-even", "cohort-odd"}[i%2]}
				span.attributes["gen_ai.usage.input_tokens"] = 10 * (1 + i%10)
				span.attributes["gen_ai.usage.output_tokens"] = 2
				span.attributes["gen_ai.request.model"] = fmt.Sprintf("wide-model-%d", i%3)
				span.attributes["fixture.error"] = i%5 == 0
				span.attributes["gen_ai.input.messages"] = strings.Repeat("w", 256<<10) + fmt.Sprintf(" WIDE_NEEDLE_GROUP_%d", i%7)
				if i%11 == 0 {
					span.attributes["gen_ai.output.messages"] = "wide-output-special"
				}
			}
			insertPreparedListFixture(t, fixture, []tracePageIntegrationSpan{span})
		}
	}
	require.NoError(t, ingest.InitializeTracePageDimensions(context.Background(), db, prefix))
	var sourceBytes int64
	require.NoError(t, db.QueryRow("SELECT COALESCE(SUM("+nativeSpanSourceBytesSQL()+"),0) FROM "+fixture.table+" WHERE space_id='scope'").Scan(&sourceBytes))
	if wide {
		require.Greater(t, sourceBytes, int64(512<<20))
	}
	t.Logf("source footprint %.2f MiB; original large Trace attributes %.2f MiB; giant root input >20 MiB; %d target Traces", float64(sourceBytes)/(1<<20), float64(largeAttributes)/(1<<20), 42+extra)
	cfg := config{Enabled: true, TablePrefix: prefix, MaxQueryRange: 31 * 24 * time.Hour, QueryTimeout: 30 * time.Second, MaxLimit: 10000}
	h := &handler{backend: &oceanBaseStore{db: db, cfg: cfg}, cfg: cfg}
	var lock sync.Mutex
	foreground := map[string]int{}
	requestCounts := map[string]map[string]int{}
	forbidden := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/__fixture__/request-counts" {
			lock.Lock()
			defer lock.Unlock()
			_ = json.NewEncoder(w).Encode(requestCounts)
			return
		}
		lock.Lock()
		identity := r.Header.Get("SIGNOZ-API-KEY")
		if requestCounts[identity] == nil {
			requestCounts[identity] = map[string]int{}
		}
		requestCounts[identity][r.URL.Path]++
		lock.Unlock()
		if r.Header.Get("SIGNOZ-API-KEY") == "foreground" {
			lock.Lock()
			foreground[r.URL.Path]++
			allowed := strings.HasSuffix(r.URL.Path, "/read-model/page") || strings.HasSuffix(r.URL.Path, "/list-prepare") || strings.HasSuffix(r.URL.Path, "/list-page")
			if !allowed || strings.HasSuffix(r.URL.Path, "/read-model/page") && r.URL.Query().Get("metadata_only") != "true" {
				forbidden = append(forbidden, r.URL.Path)
			}
			lock.Unlock()
		}
		r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: org}))
		if r.URL.Path == "/api/v1/ai-vision/traces/page" {
			h.TracePage(w, r)
		} else {
			h.ReadModel(w, r)
		}
	}))
	defer server.Close()
	script, err := filepath.Abs("testdata/trace_list_preparation_probe.py")
	require.NoError(t, err)
	command := exec.Command(python, script, "foreground", server.URL, strconv.FormatInt(start.UnixMilli(), 10), strconv.Itoa(extra))
	command.Dir = backend
	command.Env = append(os.Environ(), "DJANGO_SETTINGS_MODULE=aivision_backend.settings", "E2E_SMOKE=0", "AIVISION_QUERY_MODE=auto")
	output, err := command.CombinedOutput()
	t.Log(string(output))
	require.NoError(t, err)
	lock.Lock()
	defer lock.Unlock()
	require.Empty(t, forbidden, "foreground list fetched raw/detail data")
	t.Logf("foreground paths: %v", foreground)
}

func insertPreparedListFixture(t *testing.T, f tracePageIntegrationFixture, spans []tracePageIntegrationSpan) {
	t.Helper()
	tx, err := f.db.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	statement, err := tx.Prepare("INSERT INTO " + f.table + " (org_id, space_id, timestamp, trace_id, span_id, parent_span_id, span_name, span_kind, start_time_unix_nano, end_time_unix_nano, duration_nano, scope_attributes, resource_attributes, attributes, events, links, payload, user_id, agent_product, status_code) VALUES (?, ?, ?, ?, ?, ?, 'fixture', 'Internal', ?, ?, ?, '{}', ?, ?, '[]', '[]', '{}', 'subject', 'OpenCode', ?)")
	require.NoError(t, err)
	defer statement.Close()
	for _, span := range spans {
		resource, err := json.Marshal(span.resource)
		require.NoError(t, err)
		attributes, err := json.Marshal(span.attributes)
		require.NoError(t, err)
		status := 1
		if span.attributes["fixture.error"] == true {
			status = 2
		}
		_, err = statement.Exec(f.org, span.scope, span.start, span.traceID, span.spanID, span.parent, span.start, span.end, span.end-span.start, string(resource), string(attributes), status)
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
}
