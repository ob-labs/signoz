package ingest

import (
	"fmt"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

func TestRetryScopeAndVersion(t *testing.T) {
	t.Setenv(retryEnv, "")
	on, err := traceRetryEnabled()
	require.NoError(t, err)
	require.False(t, on)
	t.Setenv(retryEnv, "bad")
	_, err = traceRetryEnabled()
	require.Error(t, err)
	t.Setenv(retryEnv, "true")
	on, err = traceRetryEnabled()
	require.NoError(t, err)
	require.True(t, on)
	original, err := buildSpanRows(w1Fixture("AB"), "org")
	require.NoError(t, err)
	regrouped, err := buildSpanRows(w1Fixture("B"), "org")
	require.NoError(t, err)
	key, _, err := w1NormalizedFacts(original[1])
	require.NoError(t, err)
	other, _, err := normalizedRowFacts(regrouped[0])
	require.NoError(t, err)
	require.Equal(t, key, other)
	for _, i := range []int{0, 1, 2, 3, 4, 8, 21, 22} {
		row := append([]any(nil), original[1]...)
		row[i] = "different"
		v, _, err := normalizedRowFacts(row)
		require.NoError(t, err)
		require.NotEqual(t, key, v)
	}
}

func TestOceanBaseRetryIsolation(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		dsn = os.Getenv("SIGNOZ_TEST_SEEKDB_DSN")
	}
	if dsn == "" {
		t.Skip("set dedicated engine test DSN")
	}
	t.Setenv(retryEnv, "true")
	for _, w1 := range []bool{false, true} {
		t.Run(fmt.Sprintf("w1=%t", w1), func(t *testing.T) {
			t.Setenv("SIGNOZ_AIVISION_TRACE_W1_ENABLED", strconv.FormatBool(w1))
			f := newScopedDeletionFixture(t, dsn, false, "org")
			a, b := w1TestTraceID('A'), w1TestTraceID('B')
			post := func(order, name string) *httptest.ResponseRecorder {
				tr := w1Fixture(order)
				spans := tr.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
				for i := 0; i < spans.Len(); i++ {
					spans.At(i).SetName(name)
				}
				return f.postOTLP("/v1/traces", tr)
			}
			logs := func(order, name string) int {
				data := plog.NewLogs()
				r := data.ResourceLogs().AppendEmpty()
				w1Fixture("A").ResourceSpans().At(0).Resource().CopyTo(r.Resource())
				records := r.ScopeLogs().AppendEmpty().LogRecords()
				for i := range order {
					l := records.AppendEmpty()
					l.SetTraceID(pcommon.TraceID{order[i]})
					l.SetTimestamp(1000)
					l.Attributes().PutStr("log.record.uid", string(order[i]))
					l.Body().SetStr(name)
				}
				return f.postOTLP("/v1/logs", data).Code
			}
			check := func(table, field, id, want string) {
				t.Helper()
				var value string
				require.NoError(t, f.db.QueryRow("SELECT "+field+" FROM "+tableName(f.prefix, table)+" WHERE trace_id=?", id).Scan(&value))
				require.Equal(t, want, value)
			}
			receipts := func(n int) {
				t.Helper()
				var actual int
				require.NoError(t, f.db.QueryRow("SELECT COUNT(*) FROM "+tableName(f.prefix, retryTable)).Scan(&actual))
				require.Equal(t, n, actual)
			}
			require.Equal(t, 200, post("A", "seed").Code)
			in := traceDeletionInput{deletionAgent: deletionAgent{"org", "trusted-space", "agent-a"}, RequestID: "hold", TraceIDs: []string{a}}
			f.command(t, "begin", in, 200)
			for i := 0; i < 2; i++ {
				resp := post("AB", "old")
				require.Equal(t, 503, resp.Code)
				require.NotEmpty(t, resp.Header().Get("Retry-After"))
				require.Equal(t, 503, logs("AB", "old"))
				receipts(3)
			}
			check("traces", "span_name", a, "seed")
			check("trace_sources", "source_revision", b, "1")
			require.Equal(t, 200, post("B", "new").Code)
			require.Equal(t, 200, logs("B", "new"))
			f.command(t, "cancel", in, 200)
			for _, batch := range []string{"BA", "B", "AB"} {
				require.Equal(t, 200, post(batch, "old").Code)
				require.Equal(t, 200, logs(batch, "old"))
			}
			receipts(7)
			check("traces", "span_name", a, "old")
			check("traces", "span_name", b, "new")
			check("logs", "body_text", a, "old")
			check("logs", "body_text", b, "new")
			check("trace_sources", "source_revision", b, "2")
			// An old and a fresh Span may arrive in one chunk of the same Trace.
			tr := w1Fixture("BB")
			spans := tr.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
			spans.At(0).SetName("old")
			spans.At(1).SetSpanID(pcommon.SpanID{7})
			spans.At(1).SetName("fresh")
			require.Equal(t, 200, f.postOTLP("/v1/traces", tr).Code)
			receipts(8)
			check("trace_sources", "source_revision", b, "3")
			var count int
			require.NoError(t, f.db.QueryRow("SELECT COUNT(*) FROM "+tableName(f.prefix, "traces")+" WHERE trace_id=? AND span_name IN ('new','fresh')", b).Scan(&count))
			require.Equal(t, 2, count)
			// A simulated post-claim failure must roll back the version, too.
			rows, err := buildSpanRows(w1Fixture("C"), "org")
			require.NoError(t, err)
			d := (&endpoint{cfg: Config{TablePrefix: f.prefix}, traceRetry: true}).deliveryVersions(true)
			tx, err := f.db.Begin()
			require.NoError(t, err)
			defer tx.Rollback()
			_, err = d.pending(t.Context(), tx, []traceDeletionWrite{{row: rows[0]}})
			require.NoError(t, err)
			require.NoError(t, d.record(t.Context(), tx, rows))
			require.NoError(t, tx.Rollback())
			receipts(8)
			// Concurrent copies must advance the raw source only once.
			results := make(chan *httptest.ResponseRecorder, 6)
			var wg sync.WaitGroup
			for range 6 {
				wg.Add(1)
				go func() { defer wg.Done(); results <- post("C", "C") }()
			}
			wg.Wait()
			close(results)
			var deferred int
			for res := range results {
				if res.Code == 200 {
					continue
				}
				if w1 {
					require.Contains(t, []int{429, 503}, res.Code)
				} else {
					require.Equal(t, 503, res.Code)
				}
				require.NotEmpty(t, res.Header().Get("Retry-After"))
				deferred++
			}
			// W1 has a two-request admission limit. Replay every throttled copy
			// once the concurrent senders have drained, then simulate a lost ACK.
			if deferred > 0 {
				time.Sleep(time.Second)
				for range deferred {
					require.Equal(t, 200, post("C", "C").Code)
				}
			}
			t.Logf("concurrent copies=6 retryable=%d retried=%d", deferred, deferred)
			require.Equal(t, 200, post("C", "C").Code)
			receipts(9)
			check("trace_sources", "source_revision", w1TestTraceID('C'), "1")
			// Untrusted restoration markers must not turn an old input into a new version.
			old := w1Fixture("B")
			span := old.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
			span.SetName("old")
			span.Attributes().PutStr(MediaOriginalsAttribute, "untrusted")
			require.Equal(t, 200, f.postOTLP("/v1/traces", old).Code)
			receipts(9)
			check("trace_sources", "source_revision", b, "3")
			checkSharedLogKeys(t, f, in)
			in.RequestID = "remove-a"
			f.command(t, "begin", in, 200)
			f.command(t, "commit", in, 200)
			f.command(t, "finish", in, 200)
			replay := post("A", "old")
			require.Equal(t, 200, replay.Code)
			if w1 {
				require.Contains(t, replay.Body.String(), string(w1Deleted))
			}
			require.NoError(t, f.db.QueryRow("SELECT COUNT(*) FROM "+tableName(f.prefix, "traces")+" WHERE trace_id=?", a).Scan(&count))
			require.Zero(t, count)
			t.Log("same-trace mixed chunk, log replay, rollback and six concurrent copies verified")
		})
	}
}

// The server must not commit half of a shared upsert key and then apply
// only the previously blocked half on a retry. Other keys remain independent.
func checkSharedLogKeys(t *testing.T, f deletionFixture, in traceDeletionInput) {
	t.Helper()
	for i, order := range []string{"ABC", "BAC"} {
		in.RequestID = "overlap-" + strconv.Itoa(i)
		f.command(t, "begin", in, 200)
		data := plog.NewLogs()
		r := data.ResourceLogs().AppendEmpty()
		w1Fixture("A").ResourceSpans().At(0).Resource().CopyTo(r.Resource())
		records := r.ScopeLogs().AppendEmpty().LogRecords()
		for j := range order {
			l := records.AppendEmpty()
			l.SetTraceID(pcommon.TraceID{order[j]})
			l.SetTimestamp(pcommon.Timestamp(1000 + j))
			uid := in.RequestID
			if order[j] == 'C' {
				uid += "-sibling"
			}
			l.Attributes().PutStr([]string{"log.record.uid", "event.id"}[i], uid)
			l.Body().SetStr(string(order[j]))
		}
		require.Equal(t, 503, f.postOTLP("/v1/logs", data).Code)
		table := tableName(f.prefix, "logs")
		var count int
		require.NoError(t, f.db.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE log_id=?", digest(in.RequestID)).Scan(&count))
		require.Zero(t, count)
		var body string
		require.NoError(t, f.db.QueryRow("SELECT body_text FROM "+table+" WHERE log_id=?", digest(in.RequestID+"-sibling")).Scan(&body))
		require.Equal(t, "C", body)
		f.command(t, "cancel", in, 200)
		require.Equal(t, 200, f.postOTLP("/v1/logs", data).Code)
		require.Equal(t, 200, f.postOTLP("/v1/logs", data).Code)
		require.NoError(t, f.db.QueryRow("SELECT body_text FROM "+table+" WHERE log_id=?", digest(in.RequestID)).Scan(&body))
		require.Equal(t, string(order[1]), body)
		t.Logf("shared LOG key %s: C independent, final=%s", order, body)
	}
}

func TestOceanBaseRetryAfterW1Throttle(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		dsn = os.Getenv("SIGNOZ_TEST_SEEKDB_DSN")
	}
	if dsn == "" {
		t.Skip("set dedicated engine test DSN")
	}
	t.Setenv(retryEnv, "true")
	t.Setenv("SIGNOZ_AIVISION_TRACE_W1_ENABLED", "true")
	f := newScopedDeletionFixture(t, dsn, false, "org")
	send := func() *httptest.ResponseRecorder { return f.postOTLP("/v1/traces", w1Fixture("B")) }
	func() {
		// Hold the real admission slots independently of scheduler timing.
		for range cap(w1Admissions) {
			require.True(t, acquireW1Admission(t.Context()))
			defer func() { <-w1Admissions }()
		}
		res := send()
		require.Equal(t, 429, res.Code)
		require.Equal(t, "1", res.Header().Get("Retry-After"))
		var n int
		require.NoError(t, f.db.QueryRow("SELECT COUNT(*) FROM "+tableName(f.prefix, retryTable)).Scan(&n))
		require.Zero(t, n)
	}()
	time.Sleep(time.Second)
	require.Equal(t, 200, send().Code)
	require.Equal(t, 200, send().Code)
	var rev, n int
	require.NoError(t, f.db.QueryRow("SELECT source_revision,(SELECT COUNT(*) FROM "+tableName(f.prefix, retryTable)+") FROM "+tableName(f.prefix, "trace_sources")+" WHERE trace_id=?", w1TestTraceID('B')).Scan(&rev, &n))
	require.Equal(t, 1, rev)
	require.Equal(t, 1, n)
	t.Logf("W1 admission full: HTTP 429 Retry-After=1 receipts=0; retry=200 replay=200 receipts=%d source_revision=%d", n, rev)
}
