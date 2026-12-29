package ingest

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/http/middleware"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

func w1Fixture(order string) ptrace.Traces {
	traces := newTestTraces()
	resource := traces.ResourceSpans().At(0)
	resource.Resource().Attributes().PutStr("aivision.agent.id", "agent-a")
	resource.Resource().Attributes().PutStr("aivision.agent.product", "prod-a")
	spans := resource.ScopeSpans().At(0).Spans()
	base := ptrace.NewSpan()
	spans.At(0).CopyTo(base)
	spans.RemoveIf(func(ptrace.Span) bool { return true })
	for i := range order {
		span := spans.AppendEmpty()
		base.CopyTo(span)
		span.SetTraceID(pcommon.TraceID{order[i]})
		span.SetName(string(order[i]))
	}
	return traces
}

func TestW1PlansMixedAndConflictingTraceInput(t *testing.T) {
	traces := w1Fixture("AGBCA")
	spans := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	spans.At(1).Attributes().PutStr("oversize", strings.Repeat("x", 1<<20))
	spans.At(4).SetName("conflicting A")
	planned, err := planW1TraceInput(context.Background(), traces, "org")
	require.NoError(t, err)
	require.Equal(t, 2, planned.receipt.reasons[w1ConflictingVersions])
	require.Equal(t, 1, planned.receipt.reasons[w1AttributeValueTooLarge])
	var healthy []string
	for _, group := range planned.groups {
		if len(group.items) > 0 {
			healthy = append(healthy, group.items[0].span.Name())
		}
	}
	require.Equal(t, []string{"B", "C"}, healthy)
}

func TestW1AuthenticatedResourceProductOwnsRouting(t *testing.T) {
	traces := w1Fixture("A")
	resource := traces.ResourceSpans().At(0)
	attrs := resource.Resource().Attributes()
	attrs.PutStr("service.namespace", "application-namespace")
	attrs.PutStr("aivision.agent.product", "gateway-product")
	span := resource.ScopeSpans().At(0).Spans().At(0)
	span.Attributes().PutStr("product", "client-product")
	span.Attributes().PutStr("aivision.agent.product", "client-copy")

	plan, err := planW1TraceInput(context.Background(), traces, "org")
	require.NoError(t, err)
	require.Zero(t, plan.receipt.rejected)
	require.Len(t, plan.groups, 1)
	require.Equal(t, "gateway-product", plan.groups[0].owner.product)
	require.Equal(t, "gateway-product", plan.groups[0].items[0].correlation.product)
	require.Equal(t, "application-namespace", attributeString(attrs, "service.namespace"))
	require.Equal(t, "client-product", extractCorrelation(attrs, span.Attributes(), "org").product)

	attrs.PutInt("aivision.agent.product", 7)
	plan, err = planW1TraceInput(context.Background(), traces, "org")
	require.NoError(t, err)
	require.Equal(t, 1, plan.receipt.reasons[w1InvalidOwner])
}

func TestW1TrustedScopeAndStableIDsRequired(t *testing.T) {
	for _, key := range []string{"aivision.space.id", "aivision.agent.id", "aivision.user.id", "aivision.agent.product", "aivision.org.id"} {
		t.Run(key, func(t *testing.T) {
			traces := w1Fixture("A")
			rs := traces.ResourceSpans().At(0)
			rs.Resource().Attributes().PutStr("aivision.org.id", "org")
			rs.Resource().Attributes().Remove(key)
			rs.ScopeSpans().At(0).Spans().At(0).Attributes().PutStr(key, "spoofed")
			plan, err := planW1TraceInput(context.Background(), traces, "")
			require.NoError(t, err)
			require.Equal(t, 1, plan.receipt.rejected)
		})
	}
	traces := w1Fixture("AABC")
	spans := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	spans.At(2).SetSpanID(pcommon.SpanID{})
	spans.At(3).SetTraceID(pcommon.TraceID{})
	plan, err := planW1TraceInput(context.Background(), traces, "org")
	require.NoError(t, err)
	require.Equal(t, 2, plan.receipt.reasons[w1InvalidIdentity])
	require.Len(t, plan.groups, 1)
	require.Len(t, plan.groups[0].items, 1)
	require.Equal(t, 2, plan.groups[0].items[0].occurrences)
}

func TestW1ScalarAndRowLimits(t *testing.T) {
	traces := w1Fixture("ABCDE")
	spans := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	// Quotes count toward the canonical JSON size. Span names count code points.
	spans.At(0).Attributes().PutStr("value", strings.Repeat("x", (1<<20)-2))
	spans.At(0).SetName(strings.Repeat("迹", 512))
	spans.At(1).Attributes().PutStr("value", strings.Repeat("x", (1<<20)-1))
	spans.At(2).SetName(strings.Repeat("迹", 513))
	for _, key := range []string{"x", "y", "z"} {
		spans.At(3).Attributes().PutStr(key, strings.Repeat("x", 700000))
		// Compact protobuf strings grow when escaped and duplicated in payload.
		spans.At(4).Attributes().PutStr(key, strings.Repeat("\x01", 150000))
	}
	plan, err := planW1TraceInput(context.Background(), traces, "org")
	require.NoError(t, err)
	require.Equal(t, 4, plan.receipt.rejected)
	for _, reason := range []w1Rejection{w1AttributeValueTooLarge, w1InvalidField, w1SpanFootprintTooLarge, w1NormalizedRowTooLarge} {
		require.Equal(t, 1, plan.receipt.reasons[reason], reason)
	}
}

func TestW1QuotaBoundariesAndGrandfatheredCorrections(t *testing.T) {
	limit := w1TraceState{bytes: 128 << 20, spans: 100000}
	for _, before := range []w1TraceState{
		{bytes: limit.bytes, spans: 1},
		{bytes: 1000000, spans: limit.spans},
	} {
		state := before
		require.Equal(t, w1TraceCapacityExceeded, state.accept(w1SpanFact{}, 1))
		require.Equal(t, before, state)
	}
	state := w1TraceState{bytes: limit.bytes - 42, spans: limit.spans - 1}
	require.Empty(t, state.accept(w1SpanFact{}, 42))
	require.Equal(t, limit, state)

	// A grandfathered Trace can shrink, even if it is still above the cap.
	state.bytes += 100
	old := w1SpanFact{bytes: 60, input: "previous"}
	require.Empty(t, state.accept(old, 40))
	require.Equal(t, limit.bytes+80, state.bytes)
	require.Equal(t, limit.spans, state.spans)
	before := state
	require.Equal(t, w1TraceCapacityExceeded, state.accept(w1SpanFact{bytes: 40, input: "corrected"}, 41))
	require.Equal(t, before, state)
}

func TestW1PlainMessagesShareChunkWithLocalRejections(t *testing.T) {
	traces := w1Fixture("AAA")
	spans := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	spans.At(0).Attributes().PutStr("input.value", "ordinary input")
	spans.At(1).SetSpanID(pcommon.SpanID{2})
	spans.At(1).Attributes().PutStr("gen_ai.input.messages", `[{"role":"user","content":"hello"}]`)
	spans.At(2).SetSpanID(pcommon.SpanID{3})
	spans.At(2).Attributes().PutStr("input.value", "data:image/png;base64,!!")
	plan, err := planW1TraceInput(context.Background(), traces, "org")
	require.NoError(t, err)
	require.Len(t, plan.groups, 1)
	require.Equal(t, 2, w1ChunkLength(plan.groups[0].items))
	require.Equal(t, 1, w1ChunkLength(plan.groups[0].items[2:]))
}

func TestW1ChunkBoundaries(t *testing.T) {
	traces := w1Fixture("A")
	resource := traces.ResourceSpans().At(0)
	spans := resource.ScopeSpans().At(0).Spans()
	for i := 1; i <= 256; i++ {
		span := spans.AppendEmpty()
		spans.At(0).CopyTo(span)
		span.SetSpanID(pcommon.SpanID{byte(i >> 8), byte(i)})
	}
	plan, err := planW1TraceInput(context.Background(), traces, "org")
	require.NoError(t, err)
	items := plan.groups[0].items
	require.Len(t, items, 257)
	require.Equal(t, 256, w1ChunkLength(items))
	require.Equal(t, 1, w1ChunkLength(items[256:]))
	for _, item := range items[:5] {
		item.bytes = 4 << 20
	}
	require.Equal(t, 4, w1ChunkLength(items))
	items[3].bytes++
	require.Equal(t, 3, w1ChunkLength(items))
}

type w1Snapshot struct {
	bytes, spans, revision, rejected, minTime, maxTime uint64
}

func readW1Snapshot(t *testing.T, db *sql.DB, prefix string, id byte) w1Snapshot {
	t.Helper()
	var s w1Snapshot
	err := db.QueryRow("SELECT normalized_bytes,accepted_spans,write_revision,rejected_spans,min_timestamp,max_timestamp FROM "+tableName(prefix, "trace_ingest_w1")+" WHERE org_id='org' AND space_id='trusted-space' AND trace_id=?", w1TestTraceID(id)).Scan(&s.bytes, &s.spans, &s.revision, &s.rejected, &s.minTime, &s.maxTime)
	require.NoError(t, err)
	return s
}

func TestOceanBaseW1MixedBatchesAndReplay(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, false)
	prefix := cfg.TablePrefix
	require.Zero(t, postW1Fixture(t, router, w1Fixture("G"), false).PartialSuccess().RejectedSpans())
	initial := readW1Snapshot(t, db, prefix, 'G')
	for _, order := range []string{"GAB", "AGB", "ABG"} {
		traces := w1Fixture(order)
		bad := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(strings.Index(order, "G"))
		bad.SetName("must not replace G")
		bad.Attributes().PutStr("oversize", strings.Repeat("x", (2<<20)+1))
		for _, isJSON := range []bool{false, true} {
			result := postW1Fixture(t, router, traces, isJSON).PartialSuccess()
			require.EqualValues(t, 1, result.RejectedSpans())
			require.Contains(t, result.ErrorMessage(), string(w1SpanFootprintTooLarge))
			for _, id := range []byte{'A', 'B'} {
				s := readW1Snapshot(t, db, prefix, id)
				require.EqualValues(t, 1, s.spans)
				require.EqualValues(t, 1, s.revision)
				require.EqualValues(t, 1000, s.minTime)
				require.Equal(t, s.minTime, s.maxTime)
			}
		}
	}
	var rows int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+spansTable(prefix)+" WHERE span_name IN ('A','B','G')").Scan(&rows))
	require.Equal(t, 3, rows)
	// A valid and a refused Span within the same Trace should produce one
	// directory update containing both the accepted contribution and its gap.
	same := w1Fixture("DD")
	bad := same.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(1)
	bad.SetSpanID(pcommon.SpanID{2})
	bad.SetName(strings.Repeat("x", 513))
	require.EqualValues(t, 1, postW1Fixture(t, router, same, false).PartialSuccess().RejectedSpans())
	snapshot := readW1Snapshot(t, db, prefix, 'D')
	require.EqualValues(t, 1, snapshot.spans)
	require.EqualValues(t, 1, snapshot.rejected)
	require.EqualValues(t, 1, snapshot.revision)
	initial.rejected += 6
	require.Equal(t, initial, readW1Snapshot(t, db, prefix, 'G'))
}

func TestOceanBaseW1KeepsOwnerAndRejectsUnaccountedLegacyUpdates(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, true)
	require.Zero(t, postW1Fixture(t, router, w1Fixture("A"), false).PartialSuccess().RejectedSpans())
	mixed := w1Fixture("B")
	foreign := w1Fixture("A").ResourceSpans().At(0)
	foreign.Resource().Attributes().PutStr("aivision.agent.id", "agent-b")
	foreign.CopyTo(mixed.ResourceSpans().AppendEmpty())
	result := postW1Fixture(t, router, mixed, false).PartialSuccess()
	require.EqualValues(t, 1, result.RejectedSpans())
	require.Contains(t, result.ErrorMessage(), string(w1ConflictingOwners))
	require.Zero(t, readW1Snapshot(t, db, cfg.TablePrefix, 'A').rejected)

	// A pre-enrollment raw row has no reliable byte or hash ledger.
	rows, err := buildSpanRows(w1Fixture("G"), cfg.OrgID)
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO "+spansTable(cfg.TablePrefix)+spanInsertColumns, rows[0]...)
	require.NoError(t, err)
	input := w1Fixture("GC")
	input.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName("legacy overwrite")
	result = postW1Fixture(t, router, input, true).PartialSuccess()
	require.EqualValues(t, 1, result.RejectedSpans())
	require.Contains(t, result.ErrorMessage(), string(w1LegacyCapacityUnproven))
	for _, id := range []byte{'A', 'B', 'C', 'G'} {
		var name string
		require.NoError(t, db.QueryRow("SELECT span_name FROM "+spansTable(cfg.TablePrefix)+" WHERE trace_id=?", w1TestTraceID(id)).Scan(&name))
		require.Equal(t, string(id), name)
	}
}

func TestOceanBaseW1StorageFailureContinuesAndRetryNoops(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, false)
	// An unexpected UNIQUE constraint must neither overwrite A nor suppress C.
	_, err := db.Exec("ALTER TABLE " + spansTable(cfg.TablePrefix) + " ADD UNIQUE KEY w1_fault (span_name)")
	require.NoError(t, err)
	traces := w1Fixture("ABC")
	spans := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	spans.At(1).SetName("A")
	spans.At(1).Attributes().PutStr("only-b", "B data")
	response := requestW1Fixture(t, router, traces, true)
	require.Equal(t, http.StatusServiceUnavailable, response.Code, response.Body.String())
	require.Equal(t, "1", response.Header().Get("Retry-After"))
	require.NotContains(t, response.Body.String(), "w1_fault")
	var attrs string
	require.NoError(t, db.QueryRow("SELECT attributes FROM "+spansTable(cfg.TablePrefix)+" WHERE trace_id=?", w1TestTraceID('A')).Scan(&attrs))
	require.NotContains(t, attrs, "only-b")
	for _, suffix := range []string{"traces", "trace_ingest_w1", "span_ingest_w1"} {
		var count int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+tableName(cfg.TablePrefix, suffix)+" WHERE trace_id=?", w1TestTraceID('B')).Scan(&count))
		require.Zero(t, count)
	}
	require.EqualValues(t, 1, readW1Snapshot(t, db, cfg.TablePrefix, 'C').revision)
	_, err = db.Exec("ALTER TABLE " + spansTable(cfg.TablePrefix) + " DROP INDEX w1_fault")
	require.NoError(t, err)
	require.Zero(t, postW1Fixture(t, router, traces, true).PartialSuccess().RejectedSpans())
	for _, id := range []byte{'A', 'B', 'C'} {
		require.EqualValues(t, 1, readW1Snapshot(t, db, cfg.TablePrefix, id).revision)
	}
}
func TestW1RouteBoundsBodyBeforeMiddlewareRead(t *testing.T) {
	ep := endpoint{cfg: Config{InternalKey: "test-key"}, logger: testLogger()}
	router := mux.NewRouter()
	router.Use(middleware.NewRecovery(testLogger()).Wrap)
	router.Handle("/v1/traces", w1OwnedBodyHandler{ep.handleW1Traces}).Methods(http.MethodPost)
	for _, tc := range []struct {
		key          string
		contentBytes int64
		status       int
		readBytes    int
	}{
		{key: "invalid", contentBytes: -1, status: http.StatusUnauthorized},
		{key: "test-key", contentBytes: w1EnvelopeByteLimit + 1, status: http.StatusRequestEntityTooLarge},
		{key: "test-key", contentBytes: -1, status: http.StatusRequestEntityTooLarge, readBytes: w1EnvelopeByteLimit + 1},
	} {
		body := &w1CountedBody{Reader: strings.NewReader(strings.Repeat("x", w1EnvelopeByteLimit+128))}
		request := httptest.NewRequest(http.MethodPost, "/v1/traces", body)
		request.ContentLength = tc.contentBytes
		request.Header.Set(internalKeyHeader, tc.key)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		require.Equal(t, tc.status, response.Code)
		require.Equal(t, tc.readBytes, body.readBytes)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/traces", w1TimeoutBody{})
	request.Header.Set(internalKeyHeader, "test-key")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.Equal(t, "1", response.Header().Get("Retry-After"))
}

type w1CountedBody struct {
	io.Reader
	readBytes int
}

func (b *w1CountedBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.readBytes += n
	return n, err
}

func (b *w1CountedBody) Close() error { return nil }

type w1TimeoutBody struct{}

func (w1TimeoutBody) Read([]byte) (int, error) { return 0, os.ErrDeadlineExceeded }

func TestOceanBaseW1IgnoresForgedMediaMarkerOnReplay(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, false)
	input := w1Fixture("A")
	attrs := input.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes()
	attrs.PutStr(MediaOriginalsAttribute, "untrusted")
	require.Zero(t, postW1Fixture(t, router, input, true).PartialSuccess().RejectedSpans())
	first := readW1Snapshot(t, db, cfg.TablePrefix, 'A')
	attrs.Remove(MediaOriginalsAttribute)
	require.Zero(t, postW1Fixture(t, router, input, false).PartialSuccess().RejectedSpans())
	require.Equal(t, first, readW1Snapshot(t, db, cfg.TablePrefix, 'A'))
	var attributes, payload string
	require.NoError(t, db.QueryRow("SELECT attributes,payload FROM "+spansTable(cfg.TablePrefix)+" WHERE trace_id=?", w1TestTraceID('A')).Scan(&attributes, &payload))
	require.NotContains(t, attributes, MediaOriginalsAttribute)
	require.NotContains(t, payload, MediaOriginalsAttribute)
}

func TestOceanBaseW1LegacyCutoverInvalidatesOnlyChangedTraces(t *testing.T) {
	db, strict, cfg := w1IntegrationRouter(t, false)
	require.Zero(t, postW1Fixture(t, strict, w1Fixture("AB"), true).PartialSuccess().RejectedSpans())
	unchanged := readW1Snapshot(t, db, cfg.TablePrefix, 'B')

	// Simulate a coordinated rollback, then a second startup using the environment switch.
	cfg.TraceWriteIsolationEnabled = false
	t.Setenv("SIGNOZ_AIVISION_TRACE_W1_ENABLED", "false")
	legacy := mux.NewRouter()
	require.NoError(t, AddToRouter(legacy, cfg, testLogger()))
	correction := w1Fixture("A")
	correction.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName("legacy edit")
	require.Zero(t, postW1Fixture(t, legacy, correction, false).PartialSuccess().RejectedSpans())
	for _, suffix := range []string{"trace_ingest_w1", "span_ingest_w1"} {
		var n int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+tableName(cfg.TablePrefix, suffix)+" WHERE trace_id=?", w1TestTraceID('A')).Scan(&n))
		require.Zero(t, n, suffix)
	}

	t.Setenv("SIGNOZ_AIVISION_TRACE_W1_ENABLED", "true")
	resumed := mux.NewRouter()
	require.NoError(t, AddToRouter(resumed, cfg, testLogger()))
	result := postW1Fixture(t, resumed, w1Fixture("ABC"), true).PartialSuccess()
	require.EqualValues(t, 1, result.RejectedSpans())
	require.Contains(t, result.ErrorMessage(), string(w1LegacyCapacityUnproven))
	var name string
	require.NoError(t, db.QueryRow("SELECT span_name FROM "+spansTable(cfg.TablePrefix)+" WHERE trace_id=?", w1TestTraceID('A')).Scan(&name))
	require.Equal(t, "legacy edit", name)
	require.Equal(t, unchanged, readW1Snapshot(t, db, cfg.TablePrefix, 'B'))
	require.EqualValues(t, 1, readW1Snapshot(t, db, cfg.TablePrefix, 'C').spans)
}

func TestOceanBaseW1MediaAccountingChangesAndDeletion(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, true)
	prefix := cfg.TablePrefix
	insert := w1Fixture("A")
	span := insert.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	span.Attributes().PutStr("output.value", `{"type":"file","mime_type":"application/pdf","data":"JVBERi1leGFtcGxl"}`)
	span.Attributes().PutStr(MediaOriginalsAttribute, "forged")
	require.Zero(t, postW1Fixture(t, router, insert, false).PartialSuccess().RejectedSpans())
	first := readW1Snapshot(t, db, prefix, 'A')
	// Charge the row as actually projected, including the second copy in payload.
	columns := "org_id,space_id,trace_id,span_id,parent_span_id,trace_state,span_name,span_kind,service_name,status_message,resource_schema_url,scope_schema_url,scope_name,scope_version,scope_attributes,resource_attributes,attributes,events,links,payload,run_id,session_id,user_id,agent_product,agent_name"
	var charged uint64
	query := "SELECT OCTET_LENGTH(" + strings.ReplaceAll(columns, ",", ")+OCTET_LENGTH(") + ") FROM " + spansTable(prefix) + " WHERE trace_id=?"
	require.NoError(t, db.QueryRow(query, w1TestTraceID('A')).Scan(&charged))
	require.Equal(t, charged, first.bytes)
	require.Zero(t, postW1Fixture(t, router, insert, true).PartialSuccess().RejectedSpans())
	require.Equal(t, first, readW1Snapshot(t, db, prefix, 'A'))

	// Simulate an independent coverage backfill advancing the rich source fence.
	_, err := db.Exec("UPDATE "+tableName(prefix, "trace_sources")+" SET source_revision=source_revision+1 WHERE trace_id=?", w1TestTraceID('A'))
	require.NoError(t, err)
	span.SetStartTimestamp(2000)
	span.SetName("corrected")
	require.Zero(t, postW1Fixture(t, router, insert, false).PartialSuccess().RejectedSpans())
	s := readW1Snapshot(t, db, prefix, 'A')
	require.EqualValues(t, 2, s.revision)
	require.EqualValues(t, 1, s.spans)
	require.EqualValues(t, 2000, s.minTime)
	require.Equal(t, s.minTime, s.maxTime)
	require.NoError(t, db.QueryRow(query, w1TestTraceID('A')).Scan(&charged))
	require.Equal(t, charged, s.bytes)

	f := deletionFixture{db: db, prefix: prefix, router: router}
	del := traceDeletionInput{deletionAgent: deletionAgent{"org", "trusted-space", "agent-a"}, RequestID: "delete-w1", ActorKey: "fixture-key", TraceIDs: []string{w1TestTraceID('A')}}
	result := f.command(t, "begin", del, http.StatusOK)
	require.Len(t, result.Sources, 1)
	span.SetName("blocked")
	busy := requestW1Fixture(t, router, insert, true)
	require.Equal(t, http.StatusServiceUnavailable, busy.Code)
	require.Equal(t, "1", busy.Header().Get("Retry-After"))
	require.Equal(t, s, readW1Snapshot(t, db, prefix, 'A'))
	f.command(t, "commit", del, http.StatusOK)
	f.command(t, "finish", del, http.StatusOK)
	// A late replay may not revive the deleted source or its accounting.
	require.EqualValues(t, 1, postW1Fixture(t, router, insert, false).PartialSuccess().RejectedSpans())
	for _, suffix := range []string{"traces", "trace_ingest_w1", "span_ingest_w1", "trace_media", "trace_media_original"} {
		var n int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+tableName(prefix, suffix)+" WHERE trace_id=?", w1TestTraceID('A')).Scan(&n))
		require.Zero(t, n, suffix)
	}
}

func TestOceanBaseW1DefaultTraceByteQuotaAndShrinkReplay(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, false)
	// The shared wrapper fits once on the wire, but the normalized rows
	// exceed 16 MiB per eight spans. All 63 must be committed in chunks.
	for first := 1; first <= 63; first += 8 {
		batch := w1LargeResourceFixture(first, min(first+7, 63), true)
		require.Zero(t, postW1Fixture(t, router, batch, false).PartialSuccess().RejectedSpans())
	}
	before := readW1Snapshot(t, db, cfg.TablePrefix, 'A')
	require.EqualValues(t, 63, before.spans)
	require.Greater(t, before.revision, uint64(8))
	require.Less(t, before.bytes, uint64(128<<20))
	mixed := w1LargeResourceFixture(64, 64, true)
	w1Fixture("B").ResourceSpans().At(0).CopyTo(mixed.ResourceSpans().AppendEmpty())
	result := postW1Fixture(t, router, mixed, false).PartialSuccess()
	require.EqualValues(t, 1, result.RejectedSpans())
	require.Contains(t, result.ErrorMessage(), string(w1TraceCapacityExceeded))
	before.rejected++
	require.Equal(t, before, readW1Snapshot(t, db, cfg.TablePrefix, 'A'))
	require.EqualValues(t, 1, readW1Snapshot(t, db, cfg.TablePrefix, 'B').spans)
	require.Zero(t, postW1Fixture(t, router, w1LargeResourceFixture(1, 1, false), false).PartialSuccess().RejectedSpans())
	require.Zero(t, postW1Fixture(t, router, mixed, false).PartialSuccess().RejectedSpans())
	after := readW1Snapshot(t, db, cfg.TablePrefix, 'A')
	require.EqualValues(t, 64, after.spans)
	require.Equal(t, before.revision+2, after.revision)
	require.EqualValues(t, 1, after.rejected)
	require.Greater(t, after.bytes, before.bytes)
	require.LessOrEqual(t, after.bytes, uint64(128<<20))

	// Two writes fit independently but not together. Race both and confirm
	// the rejected chunk still delivers the adjacent Trace in its envelope.
	started := make(chan struct{})
	replies := make(chan *httptest.ResponseRecorder, 2)
	for i := range 2 {
		input := w1LargeResourceFixture(65+i, 65+i, false)
		input.ResourceSpans().At(0).Resource().Attributes().PutStr("shared-body", strings.Repeat("x", 700<<10))
		w1Fixture(string(rune('C' + i))).ResourceSpans().At(0).CopyTo(input.ResourceSpans().AppendEmpty())
		encoded, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(input)
		require.NoError(t, err)
		go func() {
			req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(encoded))
			req.Header.Set(internalKeyHeader, "test-key")
			response := httptest.NewRecorder()
			<-started
			router.ServeHTTP(response, req)
			replies <- response
		}()
	}
	close(started)
	var denied int64
	for range 2 {
		response := <-replies
		require.Equal(t, http.StatusOK, response.Code)
		result := ptraceotlp.NewExportResponse()
		require.NoError(t, result.UnmarshalProto(response.Body.Bytes()))
		denied += result.PartialSuccess().RejectedSpans()
	}
	require.EqualValues(t, 1, denied)
	raced := readW1Snapshot(t, db, cfg.TablePrefix, 'A')
	require.Equal(t, after.revision+1, raced.revision)
	require.Equal(t, after.spans+1, raced.spans)
	require.LessOrEqual(t, raced.bytes, uint64(128<<20))
	for _, id := range []byte{'C', 'D'} {
		require.EqualValues(t, 1, readW1Snapshot(t, db, cfg.TablePrefix, id).spans)
	}
}

func w1LargeResourceFixture(first, last int, sharedBody bool) ptrace.Traces {
	traces := w1Fixture("A")
	resource := traces.ResourceSpans().At(0)
	if sharedBody {
		resource.Resource().Attributes().PutStr("shared-body", strings.Repeat("x", w1AttributeValueLimit-2))
	}
	spans := resource.ScopeSpans().At(0).Spans()
	base := ptrace.NewSpan()
	spans.At(0).CopyTo(base)
	spans.RemoveIf(func(ptrace.Span) bool { return true })
	for i := first; i <= last; i++ {
		span := spans.AppendEmpty()
		base.CopyTo(span)
		span.SetSpanID(pcommon.SpanID{byte(i)})
	}
	return traces
}

func w1IntegrationRouter(t *testing.T, rich bool) (*sql.DB, *mux.Router, Config) {
	t.Helper()
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		dsn = os.Getenv("SIGNOZ_TEST_SEEKDB_DSN")
	}
	if dsn == "" {
		t.Skip("set a dedicated SIGNOZ_TEST_OCEANBASE_DSN or SIGNOZ_TEST_SEEKDB_DSN")
	}
	t.Setenv("AIVISION_TRACE_DELETION_EPOCH", "fixture-v1")
	t.Setenv("SIGNOZ_TRACE_DELETION_KEY", "fixture-control")
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	cfg := Config{DSN: dsn, TablePrefix: fmt.Sprintf("w1_%x", time.Now().UnixNano()), OrgID: "org", InternalKey: "test-key", TraceWriteIsolationEnabled: true, ProjectionMaintenanceDisabled: !rich}
	w1DropFixtureTables(t, db, cfg.TablePrefix)
	router := mux.NewRouter()
	router.Use(middleware.NewRecovery(testLogger()).Wrap)
	require.NoError(t, AddToRouter(router, cfg, testLogger()))
	if rich {
		require.NoError(t, ResumeProjectionMaintenance(context.Background(), db, cfg.TablePrefix))
	}
	return db, router, cfg
}

func w1TestTraceID(id byte) string {
	trace := pcommon.TraceID{id}
	return hex.EncodeToString(trace[:])
}

func postW1Fixture(t *testing.T, router http.Handler, traces ptrace.Traces, isJSON bool) ptraceotlp.ExportResponse {
	t.Helper()
	response := requestW1Fixture(t, router, traces, isJSON)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	result := ptraceotlp.NewExportResponse()
	if isJSON {
		require.NoError(t, result.UnmarshalJSON(response.Body.Bytes()))
	} else {
		require.NoError(t, result.UnmarshalProto(response.Body.Bytes()))
	}
	return result
}

func requestW1Fixture(t *testing.T, router http.Handler, traces ptrace.Traces, isJSON bool) *httptest.ResponseRecorder {
	t.Helper()
	var body []byte
	var err error
	contentType := "application/x-protobuf"
	if isJSON {
		contentType = "application/json"
		body, err = (&ptrace.JSONMarshaler{}).MarshalTraces(traces)
	} else {
		body, err = (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	}
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(body))
	request.Header.Set(internalKeyHeader, "test-key")
	request.Header.Set("Content-Type", contentType)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	return response
}

func w1DropFixtureTables(t *testing.T, db *sql.DB, prefix string) {
	t.Helper()
	t.Cleanup(func() {
		rows, err := db.Query("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND LEFT(TABLE_NAME,?)=?", len(prefix)+1, prefix+"_")
		require.NoError(t, err)
		defer rows.Close()
		var tables []string
		for rows.Next() {
			var table string
			require.NoError(t, rows.Scan(&table))
			tables = append(tables, table)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		for _, table := range tables {
			_, err = db.Exec("DROP TABLE IF EXISTS `" + strings.ReplaceAll(table, "`", "``") + "`")
			require.NoError(t, err)
		}
	})
}

func TestW1TrialProvesBothStoresEmpty(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		raw, side  int
		fail       bool
	}{
		{"clean", "3", 0, 0, false}, {"legacy", "3", 1, 0, false}, {"orphan", "3", 0, 1, false}, {"both", "3", 1, 1, false}, {"inspection failure", "3", 0, 0, true}, {"original probes", "2", 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SIGNOZ_AIVISION_TRACE_ADMISSION_TRIAL", tc.mode)
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			ep := &endpoint{cfg: Config{TablePrefix: "test"}, tracesTable: spansTable("test")}
			group := &w1TraceGroup{key: traceSourceKey{"org", "space", "trace"}}
			mock.ExpectQuery("SELECT org_id,space_id,trace_id,write_revision.*FOR UPDATE").WithArgs("org", "space", "trace").WillReturnRows(sqlmock.NewRows([]string{"id"}))
			if tc.mode == "3" {
				q := mock.ExpectQuery("SELECT EXISTS.*test_traces.*EXISTS.*test_span_ingest_w1").WithArgs("org", "space", "trace", "org", "space", "trace")
				if tc.fail {
					q.WillReturnError(errors.New("inspection failed"))
				} else {
					q.WillReturnRows(sqlmock.NewRows([]string{"raw", "sidecar"}).AddRow(tc.raw, tc.side))
				}
			} else {
				for _, table := range []string{"test_traces", "test_span_ingest_w1"} {
					mock.ExpectQuery("SELECT 1 FROM .*"+table+".*LIMIT 1").WithArgs("org", "space", "trace").WillReturnRows(sqlmock.NewRows([]string{"one"}))
				}
			}
			state, reason, err := ep.readW1TraceState(t.Context(), tx, group)
			if tc.fail {
				require.ErrorContains(t, err, "inspection failed")
			} else {
				require.NoError(t, err)
			}
			if tc.raw != 0 || tc.side != 0 {
				require.Equal(t, w1LegacyCapacityUnproven, reason)
			} else {
				require.Empty(t, reason)
			}
			require.Equal(t, tc.mode == "3" && !tc.fail && tc.raw == 0 && tc.side == 0, state.emptyProven)
			mock.ExpectRollback()
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestW1TrialBoundsUseOnlyFreshCompleteInserts(t *testing.T) {
	state := w1TraceState{emptyProven: true, spans: 3}
	rows := []w1ChunkRow{{values: []any{"o", "s", "44"}}, {values: []any{"o", "s", "18446744073709551615"}}, {values: []any{"o", "s", "0"}}}
	lo, hi, ok := state.freshBounds(rows)
	require.True(t, ok)
	require.Zero(t, lo)
	require.Equal(t, ^uint64(0), hi)
	for _, existing := range []w1TraceState{{spans: 3}, {emptyProven: true, revision: 1, spans: 3}, {emptyProven: true, spans: 4}} {
		_, _, ok := existing.freshBounds(rows)
		require.False(t, ok)
	}
	rows[0].replace = true
	_, _, ok = state.freshBounds(rows)
	require.False(t, ok)
	rows[0] = w1ChunkRow{values: []any{"o", "s", "18446744073709551616"}}
	_, _, ok = state.freshBounds(rows)
	require.False(t, ok)
}
