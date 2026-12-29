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

func newPreparedTraceListDB(t *testing.T) (*sql.DB, string, string) {
	t.Helper()
	db, prefix, org, _ := newPreparedTraceListRouter(t)
	return db, prefix, org
}

func newPreparedTraceListRouter(t *testing.T) (*sql.DB, string, string, *mux.Router) {
	t.Helper()
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set an isolated SQL DSN for paired summary pagination")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	prefix := "list_summary_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	org := valuer.GenerateUUID().StringValue()
	// Register cleanup before initialization, including partial DDL failures.
	var existing int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND LEFT(TABLE_NAME,?)=?", len(prefix)+1, prefix+"_").Scan(&existing))
	require.Zero(t, existing, "fixture prefix is already in use")
	t.Cleanup(func() {
		for _, suffix := range []string{
			"trace_list_rows", "trace_list_jobs", "traces", "logs", "metric_samples", "trace_sources", "trace_projections", "trace_projection_coverage", "projection_maintenance",
			"trace_delete_agents", "trace_delete_commands", "trace_delete_evidence", "trace_delete_evidence_media",
			"trace_delete_markers", "trace_delete_ownership", "trace_delete_writers",
			"trace_media", "trace_media_original", "trace_media_quota", "trace_ingest_w1", "span_ingest_w1",
		} {
			_, e := db.Exec("DROP TABLE IF EXISTS `" + prefix + "_" + suffix + "`")
			if e != nil {
				t.Errorf("drop fixture %s: %v", suffix, e)
			}
		}
	})
	router := mux.NewRouter()
	require.NoError(t, ingest.AddToRouter(router, ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-test"}, slog.New(slog.DiscardHandler)))
	return db, prefix, org, router
}

// Only one worker is running. After A starts, only B requests preparation.
// Neither job should need to wait for lease or job expiry.
func TestOceanBasePreparedTraceListWorkerRecovery(t *testing.T) {
	db, prefix, org := newPreparedTraceListDB(t)
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	ctx := context.Background()
	for _, scenario := range []string{"snapshot", "publication", "previously-prepared", "waiting-before-new-arrival"} {
		t.Run(scenario, func(t *testing.T) {
			p := validPreparedRequest()
			p.SpaceID, p.User, p.AgentProduct = scenario, "subject", "OpenCode"
			f := tracePageIntegrationFixture{db: db, table: s.tracesTable(), org: org, start: time.UnixMilli(150)}
			first, late := f.pair(p.SpaceID, 1)
			second, _ := f.pair(p.SpaceID, 2)
			other, _ := f.pair(p.SpaceID, 3)
			other.start += int64(100 * time.Millisecond)
			other.end += int64(100 * time.Millisecond)
			insertPreparedListFixture(t, f, []tracePageIntegrationSpan{first, second, other})
			_, err := db.Exec("INSERT INTO "+s.readModelTable("trace_projection_coverage")+" (org_id,space_id,complete) VALUES (?,?,TRUE)", org, p.SpaceID)
			require.NoError(t, err)
			for _, span := range []tracePageIntegrationSpan{first, second, other} {
				_, err = db.Exec("INSERT INTO "+s.readModelTable("trace_sources")+" (org_id,space_id,trace_id,source_revision,user_id,agent_product,scope_valid,min_timestamp,max_timestamp) VALUES (?,?,?,3,?,?,TRUE,?,?)", org, p.SpaceID, span.traceID, p.User, p.AgentProduct, span.start, span.start)
				require.NoError(t, err)
			}
			prepare := func(request traceListPrepareRequest) string {
				t.Helper()
				result, err := s.traceListPrepare(ctx, org, request)
				require.NoError(t, err)
				require.Equal(t, "preparing", result.(map[string]any)["state"])
				return result.(map[string]any)["query_id"].(string)
			}
			claim := func(id string, limit int) traceListPublishRequest {
				t.Helper()
				result, err := s.traceListWork(ctx, org, p.SpaceID, p.ProjectionContext, "single-worker", limit)
				require.NoError(t, err)
				job := result.(map[string]any)["job"].(map[string]any)
				require.Equal(t, id, job["query_id"])
				require.Equal(t, true, job["compact_nonmatch"])
				request := traceListPublishRequest{SpaceID: p.SpaceID, QueryID: id, LeaseToken: job["lease_token"].(string), MaintenanceGeneration: job["maintenance_generation"].(int64)}
				for _, c := range job["candidates"].([]map[string]any) {
					request.Rows = append(request.Rows, traceListPreparedRow{TraceID: c["trace_id"].(string), SourceRevision: c["source_revision"].(int64), Eligible: true})
				}
				return request
			}
			publish := func(request traceListPublishRequest) map[string]any {
				t.Helper()
				result, err := s.traceListPublish(ctx, org, request)
				require.NoError(t, err)
				return result.(map[string]any)
			}
			a := prepare(p)
			batch := claim(a, 1)
			require.Equal(t, first.traceID, batch.Rows[0].TraceID)
			require.Equal(t, int64(3), batch.Rows[0].SourceRevision)
			q := p
			q.From, q.To = 200, 300
			if scenario == "waiting-before-new-arrival" {
				// A has made progress, then waited five seconds. A steady stream of
				// newer one-row searches must not keep jumping ahead of A.
				require.Equal(t, "preparing", publish(batch)["state"])
				now := time.Now().Unix()
				_, err = db.Exec("UPDATE "+s.readModelTable("trace_list_jobs")+" SET created_at=?,lease_until=? WHERE query_id=?", now-10, now-5+traceListPreparedLeaseSeconds, a)
				require.NoError(t, err)
				b := prepare(q)
				require.Equal(t, "ready", publish(claim(a, 1))["state"])
				require.Equal(t, "ready", publish(claim(b, 1))["state"])
				return
			}
			if scenario == "previously-prepared" {
				require.Equal(t, "preparing", publish(batch)["state"])
				batch = claim(a, 1)
				require.Equal(t, second.traceID, batch.Rows[0].TraceID)
			}
			// Force A to be oldest even at sub-second test speeds. Reconciliation
			// alone must not act like progress and reset the idle deadline.
			now := time.Now().Unix()
			expiry := now + 300
			_, err = db.Exec("UPDATE "+s.readModelTable("trace_list_jobs")+" SET created_at=?,lease_until=?,expires_at=? WHERE query_id=?", now-10, now+traceListPreparedLeaseSeconds, expiry, a)
			require.NoError(t, err)
			insertPreparedListFixture(t, f, []tracePageIntegrationSpan{late})
			_, err = db.Exec("UPDATE "+s.readModelTable("trace_sources")+" SET source_revision=4,max_timestamp=? WHERE org_id=? AND space_id=? AND trace_id=?", late.start, org, p.SpaceID, first.traceID)
			require.NoError(t, err)
			if scenario == "snapshot" {
				snapshot, err := s.traceSourceSnapshot(ctx, org, p.SpaceID, first.traceID, false)
				require.NoError(t, err)
				require.Equal(t, int64(4), snapshot.(map[string]any)["source_revision"])
				// No publication or client retry for A.
			} else {
				require.Equal(t, readModelUnsupported("source_revision_changed"), publish(batch))
			}
			b := prepare(q)
			// B arrived in the same second as A's last claim. Unserved work wins ties.
			_, err = db.Exec("UPDATE "+s.readModelTable("trace_list_jobs")+" SET created_at=? WHERE query_id=?", now, b)
			require.NoError(t, err)
			require.Equal(t, "ready", publish(claim(b, 2))["state"])
			page, err := s.traceListPage(ctx, org, p.SpaceID, b, 1, 20)
			require.NoError(t, err)
			meta := page.(map[string]any)["meta"].(map[string]any)
			require.Equal(t, 1, meta["windowTotalItems"])
			require.Equal(t, 0, meta["totalItems"])
			retry := claim(a, 2)
			require.Equal(t, []traceListPreparedRow{{TraceID: first.traceID, SourceRevision: 4, Eligible: true}, {TraceID: second.traceID, SourceRevision: 3, Eligible: true}}, retry.Rows)
			var deadline int64
			require.NoError(t, db.QueryRow("SELECT expires_at FROM "+s.readModelTable("trace_list_jobs")+" WHERE query_id=?", a).Scan(&deadline))
			require.Equal(t, expiry, deadline)
			require.Greater(t, deadline, time.Now().Unix())
			require.Equal(t, readModelUnsupported("preparation_lease_expired"), publish(batch))
			require.Equal(t, "ready", publish(retry)["state"])
		})
	}
}

// Real SQL and both production providers. The foreground subprocess never
// receives fixture bodies; background preparation runs in a separate process.
func TestOceanBasePreparedTraceList(t *testing.T) {
	db, prefix, org := newPreparedTraceListDB(t)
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
	runPreparedListProbe(t, db, prefix, org, start, extra, "foreground")
}

// Put a Trace larger than the entire source budget on the second page.
// Every individual Span is below its own limit. Neither the healthy first
// page nor the healthy row next to the oversized Trace may be lost.
func TestOceanBasePreparedTraceListIsolation(t *testing.T) {
	db, prefix, org := newPreparedTraceListDB(t)
	ctx := context.Background()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	start := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	fixture := tracePageIntegrationFixture{db: db, table: s.tracesTable(), org: org, start: start}
	var spans []tracePageIntegrationSpan
	for i := 1; i <= 22; i++ {
		row, _ := fixture.pair("scope", i)
		row.resource = map[string]any{"aivision.space.id": "scope", "aivision.agent.id": "agent"}
		row.attributes["gen_ai.input.messages"] = "healthy"
		row.start += int64(i)
		row.end += int64(i)
		spans = append(spans, row)
		if i == 1 {
			for j := 2; j <= 5; j++ {
				child := row
				child.parent = row.spanID
				child.spanID = fmt.Sprintf("%016x", 100+j)
				spans = append(spans, child)
			}
		}
	}
	insertPreparedListFixture(t, fixture, spans)
	_, err := db.Exec("UPDATE "+fixture.table+" SET attributes=JSON_OBJECT('gen_ai.input.messages',REPEAT('x',?)) WHERE trace_id=?", 26<<20, spans[0].traceID)
	require.NoError(t, err)
	_, err = s.backfillTraceSources(ctx, org, "scope", 100)
	require.NoError(t, err)
	runPreparedListProbe(t, db, prefix, org, start, 0, "isolation")

	// An expired partial proof can recover even without a source revision
	// change. Keep the valid neighbors instead of rescanning whole pages.
	var id string
	require.NoError(t, db.QueryRow("SELECT query_id FROM "+s.readModelTable("trace_list_rows")+" WHERE summary_state='unknown' LIMIT 1").Scan(&id))
	tx, err := s.beginReadModel(ctx, true)
	require.NoError(t, err)
	job, err := s.loadTraceListJob(ctx, tx, org, "scope", id, false)
	require.NoError(t, tx.Rollback())
	require.NoError(t, err)
	require.Equal(t, "ready", job.State)
	_, err = db.Exec("UPDATE "+s.readModelTable("trace_list_jobs")+" SET expires_at=? WHERE query_id=?", time.Now().Unix()-1, id)
	require.NoError(t, err)
	refreshed, err := s.traceListPrepare(ctx, org, job.Request)
	require.NoError(t, err)
	require.Equal(t, "preparing", refreshed.(map[string]any)["state"])
	var remaining string
	require.NoError(t, db.QueryRow("SELECT trace_id FROM "+s.readModelTable("trace_list_rows")+" WHERE query_id=? AND prepared=FALSE", id).Scan(&remaining))
	require.Equal(t, spans[0].traceID, remaining)
	var ready int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+s.readModelTable("trace_list_rows")+" WHERE query_id=? AND prepared=TRUE", id).Scan(&ready))
	require.Equal(t, 21, ready)
}

func runPreparedListProbe(t *testing.T, db *sql.DB, prefix, org string, start time.Time, extra int, mode string) {
	t.Helper()
	backend, python := os.Getenv("SIGNOZ_TEST_AIVISION_BACKEND"), os.Getenv("SIGNOZ_TEST_NATIVE_PYTHON")
	require.NotEmpty(t, backend)
	require.NotEmpty(t, python)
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
			allowed := strings.HasSuffix(r.URL.Path, "/read-model/page") || strings.HasSuffix(r.URL.Path, "/list-prepare") || strings.HasSuffix(r.URL.Path, "/list-page") ||
				strings.HasSuffix(r.URL.Path, "/read-model/capabilities")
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
	command := exec.Command(python, script, mode, server.URL, strconv.FormatInt(start.UnixMilli(), 10), strconv.Itoa(extra))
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

// Cardinality is a limit on suggestions. A single prolific Trace and a
// combination of otherwise valid rows must not suppress the result page.
func TestOceanBasePreparedTraceListFacetIsolation(t *testing.T) {
	db, prefix, org := newPreparedTraceListDB(t)
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	start := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	fixture := tracePageIntegrationFixture{db: db, table: s.tracesTable(), org: org, start: start}
	var spans []tracePageIntegrationSpan
	for index, count := range []int{499, 1, 500} {
		span, _ := fixture.pair("scope", index+1)
		tags := make([]string, count)
		for i := range tags {
			tags[i] = fmt.Sprintf("t-%d-%d", index, i)
		}
		span.attributes["langfuse.trace.tags"] = tags
		span.resource["ant.agent.env"] = "prod"
		spans = append(spans, span)
	}
	insertPreparedListFixture(t, fixture, spans)
	_, err := s.backfillTraceSources(context.Background(), org, "scope", 100)
	require.NoError(t, err)
	runPreparedListProbe(t, db, prefix, org, start, 0, "facets")
}
