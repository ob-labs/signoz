package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func TestOceanBaseLargeTraceListRecovery(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set an isolated real SQL DSN")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	prefix := "trace_recovery_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	org := valuer.GenerateUUID().StringValue()
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-test"}, slog.New(slog.DiscardHandler)))
	t.Cleanup(func() {
		for _, suffix := range []string{"traces", "logs", "metric_samples", "trace_sources", "trace_projections", "trace_projection_coverage", "projection_maintenance"} {
			_, err := db.Exec("DROP TABLE IF EXISTS `" + prefix + "_" + suffix + "`")
			require.NoError(t, err)
		}
	})
	start := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	var lastWire string
	fixture := tracePageIntegrationFixture{db: db, table: "`" + prefix + "_traces`", org: org, start: start, lastWire: &lastWire}
	spans := make([]tracePageIntegrationSpan, 0, 1261)
	var largeBytes int
	for trace := 0; trace < 40; trace++ {
		count := 23
		if trace < 4 {
			count = 24
		}
		if trace == 39 {
			count = 360
		}
		root, _ := fixture.pair("scope", trace)
		for i := 0; i < count; i++ {
			item := root
			item.spanID = fmt.Sprintf("%016x", i+1)
			if i > 0 {
				item.parent = fmt.Sprintf("%016x", 1)
			}
			item.start += int64(trace)*int64(time.Second) + int64(i)
			item.end = item.start + int64(time.Second)
			item.resource = map[string]any{"aivision.space.id": "scope", "aivision.agent.id": "agent", "ant.agent.product": "OpenCode", "ant.agent.env": "prod"}
			item.attributes = map[string]any{"gen_ai.operation.name": "chat", "gen_ai.conversation.id": fmt.Sprintf("session-%d", trace%5), "gen_ai.user.id": "tester", "gen_ai.usage.input_tokens": 10, "gen_ai.usage.output_tokens": 2, "gen_ai.input.messages": strings.Repeat("h", 4096), "gen_ai.output.messages": "done"}
			if trace == 39 {
				// Code-like '<' characters also exercise encoded-byte accounting.
				inputBytes := (1989 * 1024 * 1024) / (100 * 360)
				item.attributes["gen_ai.input.messages"] = strings.Repeat("<", 1200) + strings.Repeat("x", inputBytes-7200)
				item.attributes["padding"] = ""
				base, err := json.Marshal(item.attributes)
				require.NoError(t, err)
				item.attributes["padding"] = strings.Repeat("y", (2355*1024*1024)/(100*360)-len(base))
				attrs, err := json.Marshal(item.attributes)
				require.NoError(t, err)
				largeBytes += len(attrs)
			}
			spans = append(spans, item)
		}
	}
	fixture.insert(t, spans)
	_, err = db.Exec("UPDATE " + fixture.table + " SET agent_product='OpenCode'")
	require.NoError(t, err)
	require.NoError(t, ingest.InitializeTracePageDimensions(context.Background(), db, prefix))
	var traces, count, sessions int
	require.NoError(t, db.QueryRow("SELECT COUNT(DISTINCT trace_id),COUNT(*),COUNT(DISTINCT JSON_UNQUOTE(JSON_EXTRACT(attributes,'$.\"gen_ai.conversation.id\"'))) FROM "+fixture.table).Scan(&traces, &count, &sessions))
	require.Equal(t, 40, traces)
	require.Equal(t, 1261, count)
	require.Equal(t, 5, sessions)
	cfg := config{Enabled: true, TablePrefix: prefix, MaxQueryRange: 48 * time.Hour, QueryTimeout: time.Minute, MaxLimit: 10000}
	h := &handler{backend: &oceanBaseStore{db: db, cfg: cfg}, cfg: cfg}
	for _, limit := range []string{"20", "5"} {
		status, _ := fixture.call(t, h.TracePage, "scope", url.Values{"limit": {limit}, "agent_product": {"OpenCode"}})
		require.Equal(t, http.StatusRequestEntityTooLarge, status, lastWire)
	}
	var recoveryRequests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/ai-vision/traces/read-model/recovery" {
			recoveryRequests.Add(1)
		}
		r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: org}))
		if r.URL.Path == "/api/v1/ai-vision/traces/page" {
			h.TracePage(w, r)
		} else {
			h.ReadModel(w, r)
		}
	}))
	defer server.Close()
	backend, python := os.Getenv("SIGNOZ_TEST_AIVISION_BACKEND"), os.Getenv("SIGNOZ_TEST_NATIVE_PYTHON")
	if backend == "" || python == "" {
		t.Fatal("set Django source and interpreter to verify the paired consumer")
	}
	script := traceRecoveryPython
	if os.Getenv("SIGNOZ_TEST_TRACE_RECOVERY_STRESS") == "1" {
		script += traceRecoveryStressPython
	}
	command := exec.Command(python, "-c", script, server.URL, strconv.FormatInt(start.UnixMilli(), 10))
	command.Dir = backend
	command.Env = append(os.Environ(), "DJANGO_SETTINGS_MODULE=aivision_backend.settings", "E2E_SMOKE=0", "AIVISION_QUERY_MODE=auto")
	output, err := command.CombinedOutput()
	require.NoError(t, err, string(output))
	t.Logf("recovery HTTP requests: %d", recoveryRequests.Load())
	t.Logf("40 Traces / 1261 Spans / 5 Sessions; largest encoded attributes %.2f MiB\n%s", float64(largeBytes)/(1<<20), output)
}

const traceRecoveryPython = `
import json, sys, time
from types import SimpleNamespace
from unittest.mock import patch
import django
django.setup()
from apps.core.trace_query.signoz.provider import SignozTraceProvider, _SigNozClient
from apps.core.trace_query.types import TraceListQuery
from apps.core.trace_query.memory_budget import query_memory_scope
endpoint, start = sys.argv[1], int(sys.argv[2])
provider = SignozTraceProvider()
space = SimpleNamespace(uuid='scope', type=2)
config = {'endpoint':endpoint, 'agent_product_filter':'OpenCode'}
params = {'from':start, 'to':start+60000, 'agent_uuid':'agent', 'agent_product':'OpenCode', 'fields':['trace_id','span_count','total_tokens','ioPreview']}
with patch.object(provider, '_context', return_value=(_SigNozClient(config),config)):
    for limit in (20,5):
        at = time.perf_counter()
        with query_memory_scope():
            result = provider.query_traces(TraceListQuery(space,None,{**params,'limit':limit}))
        assert result['meta']['totalItems'] == 40, result['meta']
        assert result['meta']['queryMode'] == 'streamed_trace_recovery', result['meta']
        assert result['meta']['singleSnapshot'] is True
        assert len(result['data']) == limit
        assert result['data'][0]['trace_id'] == format(39,'032x')
        assert result['data'][0]['span_count'] == 360
        assert result['data'][0]['ioPreview']['inputTruncated'] is True
        assert result['facets']['username'] == [{'value':'tester','count':40}]
        print(json.dumps({'limit':limit,'total':40,'rows':len(result['data']),'responseBytes':len(json.dumps(result).encode()),'seconds':round(time.perf_counter()-at,3)}))
    with query_memory_scope():
        result = provider.query_traces(TraceListQuery(space,None,{**params,'orderBy':'total_tokens.desc','limit':5,'filters':[{'field':'span_count','op':'>','value':300}]}))
    assert result['meta']['totalItems'] == 1
    assert result['data'][0]['span_count'] == 360
    assert result['facets']['env'] == [{'value':'prod','count':1}]
    print('global Token ordering, filtering and facets: passed')
`

// Opt-in stress work uses the same real SQL fixture and production consumer.
// Admission is intentionally not retried: overload must be a visible 3037,
// never a partial success. No load is sent to an external deployment.
const traceRecoveryStressPython = `
import resource, statistics
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from apps.core.trace_query.types import TraceQueryServiceError

def checked_query(index):
    selected = index % 3 == 2
    limit = 20 if index % 3 == 0 else 5
    query = {**params, 'limit':limit}
    if selected:
        query.update(orderBy='total_tokens.desc', filters=[{'field':'span_count','op':'>','value':300}])
    with query_memory_scope():
        result = provider.query_traces(TraceListQuery(space,None,query))
    assert result['meta']['totalItems'] == (1 if selected else 40)
    assert len(result['data']) == (1 if selected else limit)
    assert result['meta']['complete'] is True and result['meta']['singleSnapshot'] is True
    assert result['meta']['queryMode'] == 'streamed_trace_recovery'
    assert result['data'][0]['trace_id'] == format(39,'032x')
    assert result['data'][0]['span_count'] == 360
    assert result['data'][0]['ioPreview']['inputTruncated'] is True
    assert result['facets']['username'] == [{'value':'tester','count':1 if selected else 40}]
    assert result['facets']['env'] == [{'value':'prod','count':1 if selected else 40}]
    return result

def measured(index, barrier=None, direct=False):
    if barrier:
        barrier.wait(timeout=30)
    at = time.perf_counter()
    try:
        if direct:
            # Exercise storage admission independently of Django's two slots.
            scope = {'from':start, 'to':start+60000, 'space_id':'scope', 'agent_uuid':'agent', 'agent_product':'OpenCode'}
            traces = spans = 0
            footer = None
            for frame in _SigNozClient(config).session_recovery(params=scope, span_frames=True):
                if frame['kind'] == 'trace':
                    traces += 1
                    spans += len(frame['spans'])
                else:
                    assert frame['kind'] == 'complete', frame
                    footer = frame
            assert traces == 40 and spans == 1261
            assert footer['contract'] == 'native-trace-recovery-v1'
            assert footer['traceCount'] == traces and footer['spanCount'] == spans
        else:
            checked_query(index)
        return {'code':0, 'seconds':time.perf_counter()-at}
    except TraceQueryServiceError as exc:
        assert exc.code == 3037, (exc.code, str(exc))
        return {'code':exc.code, 'seconds':time.perf_counter()-at}

def summarize(name, results, elapsed):
    passed = sorted(row['seconds'] for row in results if row['code'] == 0)
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_mib = peak / (1024*1024 if sys.platform == 'darwin' else 1024)
    print(json.dumps({'phase':name, 'requests':len(results), 'success':len(passed),
        'busy3037':sum(row['code']==3037 for row in results),
        'elapsedSeconds':round(elapsed,3), 'successfulQps':round(len(passed)/elapsed,3),
        'p50Seconds':round(statistics.median(passed),3),
        'p95Seconds':round(passed[min(len(passed)-1, int(len(passed)*0.95))],3),
        'maxSeconds':round(max(passed),3), 'pythonPeakRssMiB':round(peak_mib,1)}), flush=True)

with patch.object(provider, '_context', return_value=(_SigNozClient(config),config)):
    at = time.perf_counter()
    with ThreadPoolExecutor(max_workers=2) as executor:
        steady = list(executor.map(measured, range(600)))
    assert all(row['code'] == 0 for row in steady), steady
    summarize('steady-2-workers', steady, time.perf_counter()-at)
    for name, direct, waves in [('application-burst-8-workers',False,5), ('storage-burst-8-workers',True,3)]:
        at = time.perf_counter()
        results = []
        for wave in range(waves):
            barrier = Barrier(8)
            with ThreadPoolExecutor(max_workers=8) as executor:
                batch = list(executor.map(lambda i: measured(i,barrier,direct), range(8)))
            # The exact admitted count depends on OS scheduling. Require both
            # bounded rejection and complete success, without a timing ratio.
            assert 0 < sum(row['code']==0 for row in batch) < len(batch), batch
            results.extend(batch)
        summarize(name, results, time.perf_counter()-at)
    # Slots/connections must remain usable after both kinds of overload.
    at = time.perf_counter()
    with ThreadPoolExecutor(max_workers=2) as executor:
        recovered = list(executor.map(measured, range(6)))
    assert all(row['code'] == 0 for row in recovered), recovered
    summarize('after-overload-2-workers', recovered, time.perf_counter()-at)
`
