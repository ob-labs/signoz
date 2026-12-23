package ingest

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

type deletionFixture struct {
	db     *sql.DB
	prefix string
	router *mux.Router
}

func newDeletionFixture(t *testing.T, dsn string, disableProjection bool) deletionFixture {
	t.Helper()
	return newScopedDeletionFixture(t, dsn, disableProjection, "ORG")
}

func newScopedDeletionFixture(t *testing.T, dsn string, disableProjection bool, configuredOrg string) deletionFixture {
	t.Helper()
	t.Setenv("AIVISION_TRACE_DELETION_EPOCH", "fixture-v1")
	if os.Getenv("AIVISION_DIAGNOSIS_STORAGE_KEY") == "" {
		t.Setenv("AIVISION_DIAGNOSIS_STORAGE_KEY", "fixture-discovery")
	}
	t.Setenv("SIGNOZ_TRACE_DELETION_KEY", "fixture-control")
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	prefix := fmt.Sprintf("rfc210_%x", time.Now().UnixNano())
	t.Cleanup(func() {
		defer db.Close()
		var tables []string
		rows, err := db.Query("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME LIKE ?", prefix+"_%")
		require.NoError(t, err)
		for rows.Next() {
			var table string
			require.NoError(t, rows.Scan(&table))
			tables = append(tables, table)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		for _, table := range tables {
			require.True(t, strings.HasPrefix(table, prefix+"_"))
		}
		if len(tables) > 0 {
			_, err := db.Exec("DROP TABLE " + strings.Join(tables, ","))
			require.NoError(t, err)
		}
	})
	router := mux.NewRouter()
	require.NoError(t, AddToRouter(router, Config{DSN: dsn, TablePrefix: prefix, OrgID: configuredOrg, InternalKey: "fixture-ingest", ProjectionMaintenanceDisabled: disableProjection}, slog.New(slog.DiscardHandler)))
	if !disableProjection {
		require.NoError(t, ResumeProjectionMaintenance(context.Background(), db, prefix))
	}
	return deletionFixture{db, prefix, router}
}

func (f deletionFixture) post(path string, key string, value any) *httptest.ResponseRecorder {
	body, _ := json.Marshal(value)
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if key == "fixture-ingest" {
		request.Header.Set(internalKeyHeader, key)
	} else {
		request.Header.Set("X-AIVision-Trace-Deletion-Key", key)
	}
	response := httptest.NewRecorder()
	f.router.ServeHTTP(response, request)
	return response
}

func (f deletionFixture) command(t *testing.T, op string, in traceDeletionInput, want int) traceDeletionResult {
	t.Helper()
	response := f.post("/v1/trace-deletions/"+op, "fixture-control", in)
	require.Equalf(t, want, response.Code, "%s: %s", op, response.Body.String())
	var result traceDeletionResult
	if want == http.StatusOK {
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &result))
	}
	return result
}

func testTraceData(scope deletionAgent, id string, spanID int, refs []traceDeletionSource) ptrace.Traces {
	traces := ptrace.NewTraces()
	rs := traces.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr(trustedOrgIDKey, scope.Org)
	rs.Resource().Attributes().PutStr(trustedSpaceIDKey, scope.Space)
	rs.Resource().Attributes().PutStr(trustedDeletionAgent, scope.Agent)
	rs.Resource().Attributes().PutStr(trustedUserIDKey, "fixture-user")
	rs.Resource().Attributes().PutStr("ant.agent.product", "fixture-agent")
	span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	b, _ := hex.DecodeString(id)
	var traceID pcommon.TraceID
	copy(traceID[:], b)
	span.SetTraceID(traceID)
	span.SetSpanID(pcommon.SpanID{byte(spanID)})
	span.SetName("fixture span")
	span.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(-time.Second)))
	span.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	if refs != nil {
		rs.Resource().Attributes().PutStr(diagnosisKeyID, "agentlens")
		rs.Resource().Attributes().PutStr("service.name", "agentlens")
		span.SetName("diagnosis_record")
		a := span.Attributes()
		a.PutStr("uuid", "test-result")
		a.PutStr("job_uuid", "test-job")
		a.PutStr("task_uuid", "test-task")
		a.PutStr("target_type", "trace")
		a.PutStr("target_id", refs[0].Trace)
		a.PutInt("attempt", 0)
		a.PutStr("record.body", "{}")
		rs.Resource().Attributes().PutBool(traceDeletionEvidencePublisher, true)
		value, _ := json.Marshal(refs)
		span.Attributes().PutStr(traceDeletionSourceRefs, string(value))
	}
	return traces
}

func (f deletionFixture) sendTraces(scope deletionAgent, id string, spanID int, refs []traceDeletionSource) *httptest.ResponseRecorder {
	return f.postOTLP("/v1/traces", testTraceData(scope, id, spanID, refs))
}

// Simulate the historical location of an artifact whose mixed trace survives
// cutover. Its publisher now writes only to the result table.
func (f deletionFixture) seedMixedEvidence(t *testing.T, projectionOff bool, emitter deletionAgent, artifact string, refs []traceDeletionSource) {
	t.Helper()
	ctx := context.Background()
	data := testTraceData(emitter, artifact, 1, refs)
	rows, err := buildSpanRows(data, emitter.Org)
	require.NoError(t, err)
	store := newTraceDeletionStore(f.db, f.prefix, emitter.Org)
	ep := endpoint{cfg: Config{TablePrefix: f.prefix, OrgID: emitter.Org, ProjectionMaintenanceDisabled: projectionOff}, db: f.db, tracesTable: spansTable(f.prefix), traceDeletion: &store}
	require.NoError(t, ep.insertBatch(ctx, ep.tracesTable, spanInsertColumns, spanUpsert, writeBatch{rows: rows}))
	require.Equal(t, 200, f.postOTLP("/v1/traces", data).Code)
	_, err = f.db.Exec("INSERT INTO "+tableName(f.prefix, "diagnosis_mixed")+" (org_id,space_id,trace_id,span_id) VALUES (?,?,?,?)", emitter.Org, emitter.Space, artifact, rows[0][4])
	require.NoError(t, err)
}

func (f deletionFixture) postOTLP(path string, data any) *httptest.ResponseRecorder {
	var raw []byte
	switch value := data.(type) {
	case ptrace.Traces:
		raw, _ = (&ptrace.JSONMarshaler{}).MarshalTraces(value)
	case plog.Logs:
		raw, _ = (&plog.JSONMarshaler{}).MarshalLogs(value)
	}
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(internalKeyHeader, "fixture-ingest")
	req.Header.Set(diagnosisModeHeader, diagnosisSplit)
	resp := httptest.NewRecorder()
	f.router.ServeHTTP(resp, req)
	return resp
}

func (f deletionFixture) sendLog(scope deletionAgent, id, uid string) *httptest.ResponseRecorder {
	logs := plog.NewLogs()
	rs := logs.ResourceLogs().AppendEmpty()
	rs.Resource().Attributes().PutStr(trustedOrgIDKey, scope.Org)
	rs.Resource().Attributes().PutStr(trustedSpaceIDKey, scope.Space)
	rs.Resource().Attributes().PutStr(trustedDeletionAgent, scope.Agent)
	logRecord := rs.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	b, _ := hex.DecodeString(id)
	var traceID pcommon.TraceID
	copy(traceID[:], b)
	logRecord.SetTraceID(traceID)
	logRecord.Attributes().PutStr("log.record.uid", uid)
	logRecord.Body().SetStr("trace-linked fixture log")
	logRecord.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	return f.postOTLP("/v1/logs", logs)
}

func (f deletionFixture) count(t *testing.T, table, trace string) int {
	t.Helper()
	n := 0
	require.NoError(t, f.db.QueryRow("SELECT COUNT(*) FROM "+tableName(f.prefix, table)+" WHERE org_id=? AND space_id=? AND trace_id=?", "ORG", "SPACE", trace).Scan(&n))
	return n
}

func TestTraceDeletionOceanBaseAndSeekDB(t *testing.T) {
	for _, name := range []string{"SIGNOZ_TEST_OCEANBASE_DSN", "SIGNOZ_TEST_SEEKDB_DSN"} {
		t.Run(name, func(t *testing.T) {
			dsn := os.Getenv(name)
			if dsn == "" {
				t.Skip("set dedicated engine test DSN")
			}
			for _, projectionOff := range []bool{false, true} {
				t.Run(fmt.Sprintf("projection_off=%t", projectionOff), func(t *testing.T) {
					f := newDeletionFixture(t, dsn, projectionOff)
					a := deletionAgent{"ORG", "SPACE", "agent-a"}
					b := deletionAgent{"ORG", "SPACE", "agent-b"}
					t.Run("owner and race ordering", func(t *testing.T) {
						racing := strings.Repeat("a", 32)
						disjoint := strings.Repeat("b", 32)
						require.Equal(t, 200, f.sendTraces(a, racing, 1, nil).Code)
						require.Equal(t, 200, f.sendTraces(a, disjoint, 1, nil).Code)
						request := traceDeletionInput{deletionAgent: a, RequestID: "cross-agent", ActorKey: "fixture-key", TraceIDs: []string{racing, disjoint}}
						require.Equal(t, 401, f.post("/v1/trace-deletions/begin", "fixture-ingest", request).Code)
						f.command(t, "begin", request, 200)
						gate := f.post("/v1/trace-deletions/gate", "fixture-ingest", a)
						require.Equal(t, 409, gate.Code)
						blocked := f.sendTraces(a, disjoint, 2, nil)
						require.Equal(t, 503, blocked.Code)
						require.Equal(t, "1", blocked.Header().Get("Retry-After"))
						// Same-span upsert overwrites the surviving row but may not
						// erase the historical Agent association used for eligibility.
						require.Equal(t, 200, f.sendTraces(b, racing, 1, nil).Code)
						f.command(t, "commit", request, 409)
						f.command(t, "cancel", request, 200)
						require.Equal(t, 1, f.count(t, "traces", racing))
						require.Equal(t, 1, f.count(t, "traces", disjoint))
						require.Equal(t, 0, f.count(t, markerDeletionTable, disjoint))

						request.RequestID = "reuse"
						request.TraceIDs = []string{disjoint}
						old := f.command(t, "begin", request, 200)
						require.Len(t, old.Sources, 1)
						var oldRevision int64
						if !projectionOff {
							require.NoError(t, f.db.QueryRow("SELECT source_revision FROM "+tableName(f.prefix, "trace_sources")+" WHERE org_id=? AND space_id=? AND trace_id=?", a.Org, a.Space, disjoint).Scan(&oldRevision))
						}
						f.command(t, "commit", request, 200)
						require.Equal(t, 0, f.count(t, "traces", disjoint))
						require.Equal(t, 200, f.sendTraces(b, disjoint, 1, nil).Code)
						f.command(t, "finish", request, 200)
						// Recovery can repeat the recorded command without reaching
						// the new Agent's incarnation.
						f.command(t, "commit", request, 200)
						f.command(t, "finish", request, 200)
						require.Equal(t, 200, f.sendTraces(a, disjoint, 2, nil).Code)
						require.Equal(t, 1, f.count(t, "traces", disjoint))
						resolved := f.command(t, "resolve", traceDeletionInput{deletionAgent: b, TraceIDs: []string{disjoint}}, 200)
						require.Len(t, resolved.Sources, 1)
						require.NotEqual(t, old.Sources[0].Source, resolved.Sources[0].Source)
						if !projectionOff {
							var newRevision int64
							require.NoError(t, f.db.QueryRow("SELECT source_revision FROM "+tableName(f.prefix, "trace_sources")+" WHERE org_id=? AND space_id=? AND trace_id=?", a.Org, a.Space, disjoint).Scan(&newRevision))
							require.Greater(t, newRevision, oldRevision)
							tx, err := f.db.Begin()
							require.NoError(t, err)
							defer func() { require.NoError(t, tx.Rollback()) }()
							_, _, err = LockProjectionMaintenance(context.Background(), tx, f.prefix)
							require.NoError(t, err)
							allowed, err := TraceProjectionWriteAllowed(context.Background(), tx, f.prefix, a.Org, a.Space, a.Agent, disjoint, oldRevision)
							require.NoError(t, err)
							require.False(t, allowed)
						}
					})
					t.Run("simultaneous commit and foreign write", func(t *testing.T) {
						trace := strings.Repeat("1", 32)
						require.Equal(t, 200, f.sendTraces(a, trace, 1, nil).Code)
						req := traceDeletionInput{deletionAgent: a, RequestID: "simultaneous", ActorKey: "fixture-key", TraceIDs: []string{trace}}
						f.command(t, "begin", req, 200)
						start := make(chan struct{})
						results := make(chan *httptest.ResponseRecorder, 2)
						go func() { <-start; results <- f.post("/v1/trace-deletions/commit", "fixture-control", req) }()
						foreign := make(chan *httptest.ResponseRecorder, 1)
						go func() { <-start; foreign <- f.sendTraces(b, trace, 2, nil) }()
						close(start)
						response := <-results
						write := <-foreign
						require.Equalf(t, 200, write.Code, "%s", write.Body.String())
						switch response.Code {
						case 200:
							f.command(t, "finish", req, 200)
							require.Equal(t, 1, f.count(t, "traces", trace))
						case 409:
							f.command(t, "cancel", req, 200)
							require.Equal(t, 2, f.count(t, "traces", trace))
						default:
							t.Fatalf("unexpected commit response %d: %s", response.Code, response.Body.String())
						}
					})
					t.Run("writer recovery and absent", func(t *testing.T) {
						missing := strings.Repeat("c", 32)
						req := traceDeletionInput{deletionAgent: a, RequestID: "missing", ActorKey: "fixture-key", WriterID: "interrupted", TraceIDs: []string{missing}}
						f.command(t, "release", req, 200)
						f.command(t, "admit", req, 409)
						req.WriterID = "active"
						f.command(t, "admit", req, 200)
						f.command(t, "begin", req, 409)
						f.command(t, "release", req, 200)
						f.command(t, "begin", req, 409)
						require.Equal(t, deletionRejectedBusy, f.command(t, "state", req, 200).Phase)
						req.RequestID = "missing-fresh"
						require.Empty(t, f.command(t, "begin", req, 200).Sources)
						delayed := req
						delayed.RequestID = "delayed-begin"
						f.command(t, "begin", delayed, 409)
						f.command(t, "commit", req, 200)
						f.command(t, "finish", req, 200)
						f.command(t, "begin", delayed, 409)
						require.Equal(t, 200, f.post("/v1/trace-deletions/gate", "fixture-ingest", a).Code)
						require.Equal(t, 0, f.count(t, markerDeletionTable, missing))
						require.Equal(t, 200, f.sendTraces(a, missing, 1, nil).Code)
						require.Equal(t, 1, f.count(t, "traces", missing))
					})
					t.Run("rejected ownership cannot later close the gate", func(t *testing.T) {
						trace := strings.Repeat("8", 32)
						_, err := StoreTraceMedia(context.Background(), f.db, f.prefix, a.Org, a.Space, a.Agent, trace, strings.Repeat("1", 16), "input", "application/pdf", []byte("%PDF-before-native-proof"))
						require.NoError(t, err)
						req := traceDeletionInput{deletionAgent: a, RequestID: "later-eligible", ActorKey: "fixture-key", TraceIDs: []string{trace}}
						f.command(t, "begin", req, 409)
						require.Equal(t, 200, f.sendTraces(a, trace, 1, nil).Code)
						f.command(t, "begin", req, 409)
						require.Equal(t, deletionRejectedScope, f.command(t, "state", req, 200).Phase)
						require.Equal(t, 200, f.post("/v1/trace-deletions/gate", "fixture-ingest", a).Code)
						var rejectedIDs string
						require.NoError(t, f.db.QueryRow("SELECT trace_ids FROM "+tableName(f.prefix, commandDeletionTable)+" WHERE "+deletionAgentWhere+" AND request_id=?", req.Org, req.Space, req.Agent, req.RequestID).Scan(&rejectedIDs))
						require.Equal(t, "[]", rejectedIDs)
						req.RequestID = "eligible-new-command"
						require.Len(t, f.command(t, "begin", req, 200).Sources, 1)
						f.command(t, "cancel", req, 200)
					})
					t.Run("log reassociation and media before native span", func(t *testing.T) {
						trace, other := strings.Repeat("2", 32), strings.Repeat("3", 32)
						require.Equal(t, 200, f.sendTraces(a, trace, 1, nil).Code)
						require.Equal(t, 200, f.sendTraces(b, other, 1, nil).Code)
						require.Equal(t, 200, f.sendLog(a, trace, "reused-log").Code)
						request := traceDeletionInput{deletionAgent: a, RequestID: "reassign-log", ActorKey: "fixture-key", TraceIDs: []string{trace}}
						f.command(t, "begin", request, 200)
						require.Equal(t, 200, f.sendLog(b, other, "reused-log").Code)
						f.command(t, "commit", request, 200)
						f.command(t, "finish", request, 200)
						require.Zero(t, f.count(t, "logs", trace))
						require.Equal(t, 1, f.count(t, "logs", other))

						mediaOnly := strings.Repeat("4", 32)
						_, err := StoreTraceMedia(context.Background(), f.db, f.prefix, a.Org, a.Space, a.Agent, mediaOnly, strings.Repeat("1", 16), "input", "application/pdf", []byte("%PDF-before-span"))
						require.NoError(t, err)
						request.RequestID = "media-without-source"
						request.TraceIDs = []string{mediaOnly}
						f.command(t, "begin", request, 409)
						require.Equal(t, 1, f.count(t, "trace_media", mediaOnly))
						require.Equal(t, 200, f.sendTraces(a, mediaOnly, 1, nil).Code)
						request.RequestID = "media-with-source"
						require.Len(t, f.command(t, "begin", request, 200).Sources, 1)
						f.command(t, "commit", request, 200)
						f.command(t, "finish", request, 200)
						require.Zero(t, f.count(t, "trace_media", mediaOnly))
					})
					t.Run("provenance without retained data is a no-op", func(t *testing.T) {
						t.Run("expired orphan attachment", func(t *testing.T) {
							trace := "21000000000000000000000000000001"
							owned := "21000000000000000000000000000002"
							_, err := StoreTraceMedia(context.Background(), f.db, f.prefix, a.Org, a.Space, a.Agent, trace, strings.Repeat("1", 16), "input", "application/pdf", []byte("%PDF-orphan"))
							require.NoError(t, err)
							require.Equal(t, 200, f.sendTraces(a, owned, 1, nil).Code)
							request := traceDeletionInput{deletionAgent: a, RequestID: "retained-orphan", ActorKey: "fixture-key", TraceIDs: []string{trace, owned}}
							f.command(t, "begin", request, 409)
							require.Equal(t, 1, f.count(t, "traces", owned))

							mediaTable := tableName(f.prefix, "trace_media")
							_, err = f.db.Exec("UPDATE "+mediaTable+" SET created_at=? WHERE trace_id=?", time.Now().Add(-31*24*time.Hour), trace)
							require.NoError(t, err)
							_, err = f.db.Exec("DELETE FROM "+mediaTable+" WHERE created_at < ? LIMIT 256", time.Now().Add(-30*24*time.Hour))
							require.NoError(t, err)
							require.Zero(t, f.count(t, "trace_media", trace))
							require.Equal(t, 1, f.count(t, ownershipDeletionTable, trace))

							request.RequestID = "expired-orphan"
							sources := f.command(t, "begin", request, 200).Sources
							require.Len(t, sources, 1)
							require.Equal(t, owned, sources[0].Trace)
							f.command(t, "commit", request, 200)
							f.command(t, "finish", request, 200)
							require.Zero(t, f.count(t, markerDeletionTable, trace))
							require.Equal(t, 1, f.count(t, markerDeletionTable, owned))
							require.Zero(t, f.count(t, "traces", owned))
							require.Equal(t, 200, f.sendTraces(a, trace, 1, nil).Code)
							require.Equal(t, 1, f.count(t, "traces", trace))
						})
						t.Run("reassigned final log", func(t *testing.T) {
							trace := "21000000000000000000000000000003"
							owned := "21000000000000000000000000000004"
							destination := "21000000000000000000000000000005"
							require.Equal(t, 200, f.sendLog(a, trace, "reassigned-final-log").Code)
							require.Equal(t, 200, f.sendTraces(a, owned, 1, nil).Code)
							request := traceDeletionInput{deletionAgent: a, RequestID: "retained-log", ActorKey: "fixture-key", TraceIDs: []string{trace, owned}}
							f.command(t, "begin", request, 409)
							require.Equal(t, 1, f.count(t, "traces", owned))

							require.Equal(t, 200, f.sendLog(b, destination, "reassigned-final-log").Code)
							require.Zero(t, f.count(t, "logs", trace))
							require.Equal(t, 1, f.count(t, ownershipDeletionTable, trace))

							request.RequestID = "reassigned-final-log"
							sources := f.command(t, "begin", request, 200).Sources
							require.Len(t, sources, 1)
							require.Equal(t, owned, sources[0].Trace)
							f.command(t, "commit", request, 200)
							f.command(t, "finish", request, 200)
							require.Zero(t, f.count(t, markerDeletionTable, trace))
							require.Equal(t, 1, f.count(t, markerDeletionTable, owned))
							require.Zero(t, f.count(t, "traces", owned))
							require.Equal(t, 1, f.count(t, "logs", destination))
						})
					})
					t.Run("typed statistics surviving raw expiry are retained", func(t *testing.T) {
						trace := "21000000000000000000000000000006"
						var version string
						require.NoError(t, f.db.QueryRow("SELECT VERSION()").Scan(&version))
						statements, err := TraceStatisticsDDLForVersion(f.prefix, version)
						require.NoError(t, err)
						for _, statement := range statements {
							_, err = f.db.Exec(statement)
							require.NoError(t, err)
						}
						require.Equal(t, 200, f.sendTraces(a, trace, 1, nil).Code)
						_, err = f.db.Exec("DELETE FROM "+tableName(f.prefix, "traces")+" WHERE org_id=? AND space_id=? AND trace_id=?", a.Org, a.Space, trace)
						require.NoError(t, err)
						if !projectionOff {
							require.Zero(t, f.count(t, "trace_projections", trace))
						}
						_, err = f.db.Exec("INSERT INTO "+tableName(f.prefix, "trace_statistics")+
							" (org_id,space_id,trace_id,source_revision,projection_context,receipt,eligible,span_count,generation_count,tool_count,error_count) VALUES (?,?,?,1,'fixture','fixture',TRUE,1,0,0,0)", a.Org, a.Space, trace)
						require.NoError(t, err)
						require.Zero(t, f.count(t, "traces", trace))
						request := traceDeletionInput{deletionAgent: a, RequestID: "statistics-only", ActorKey: "fixture-key", TraceIDs: []string{trace}}
						require.Len(t, f.command(t, "begin", request, 200).Sources, 1)
						f.command(t, "commit", request, 200)
						f.command(t, "finish", request, 200)
						require.Zero(t, f.count(t, "trace_statistics", trace))
						require.Equal(t, 1, f.count(t, markerDeletionTable, trace))
					})
					t.Run("legacy upsert cannot establish ownership", func(t *testing.T) {
						trace := strings.Repeat("5", 32)
						legacy := &endpoint{cfg: Config{TablePrefix: f.prefix, OrgID: a.Org, InternalKey: "fixture-ingest", MaxBodyBytes: defaultMaxBodyBytes, ProjectionMaintenanceDisabled: projectionOff}, db: f.db, tracesTable: spansTable(f.prefix), logger: slog.New(slog.DiscardHandler)}
						beforeCutover := mux.NewRouter()
						beforeCutover.HandleFunc("/v1/traces", legacy.handleTraces)
						old := deletionFixture{f.db, f.prefix, beforeCutover}
						require.Equal(t, 200, old.sendTraces(a, trace, 1, nil).Code)
						require.Equal(t, 200, old.sendTraces(b, trace, 1, nil).Code)
						require.Equal(t, 200, f.sendTraces(b, trace, 1, nil).Code)
						request := traceDeletionInput{deletionAgent: b, RequestID: "legacy", ActorKey: "fixture-key", TraceIDs: []string{trace}}
						f.command(t, "begin", request, 409)
						require.Equal(t, 1, f.count(t, "traces", trace))
					})
					t.Run("collating legacy scope cannot acquire ownership", func(t *testing.T) {
						const trace = "11111000000000000000000000000001"
						alias := deletionAgent{a.Org, strings.ToLower(a.Space), a.Agent}
						legacy := &endpoint{cfg: Config{TablePrefix: f.prefix, OrgID: a.Org, InternalKey: "fixture-ingest", MaxBodyBytes: defaultMaxBodyBytes, ProjectionMaintenanceDisabled: projectionOff}, db: f.db, tracesTable: spansTable(f.prefix), logger: slog.New(slog.DiscardHandler)}
						beforeCutover := mux.NewRouter()
						beforeCutover.HandleFunc("/v1/traces", legacy.handleTraces)
						old := deletionFixture{f.db, f.prefix, beforeCutover}
						require.Equal(t, 200, old.sendTraces(alias, trace, 1, nil).Code)
						require.Equal(t, 200, f.sendTraces(a, trace, 1, nil).Code)
						// Even if the ordinary upsert replaces the alias at its CI
						// key, its original presence permanently prevents proof.
						req := traceDeletionInput{deletionAgent: a, RequestID: "legacy-case", ActorKey: "fixture-key", TraceIDs: []string{trace}}
						f.command(t, "begin", req, 409)
						require.Equal(t, 1, f.count(t, "traces", trace))
					})
					t.Run("commit detects a collating foreign scope", func(t *testing.T) {
						const trace = "11111000000000000000000000000002"
						alias := deletionAgent{a.Org, strings.ToLower(a.Space), a.Agent}
						require.Equal(t, 200, f.sendTraces(a, trace, 1, nil).Code)
						req := traceDeletionInput{deletionAgent: a, RequestID: "foreign-case", ActorKey: "fixture-key", TraceIDs: []string{trace}}
						f.command(t, "begin", req, 200)
						require.Equal(t, 200, f.sendTraces(alias, trace, 2, nil).Code)
						f.command(t, "commit", req, 409)
						f.command(t, "cancel", req, 200)
						require.Equal(t, 2, f.count(t, "traces", trace))
					})
					t.Run("linked writes and stale evidence", func(t *testing.T) {
						trace := strings.Repeat("d", 32)
						artifact := strings.Repeat("e", 32)
						emitter := deletionAgent{"ORG", "SPACE", "agentlens"}
						resp := f.sendTraces(a, trace, 1, nil)
						require.Equalf(t, 200, resp.Code, resp.Body.String())
						require.Equal(t, 200, f.sendLog(a, trace, "a-log").Code)
						sources := f.command(t, "resolve", traceDeletionInput{deletionAgent: a, TraceIDs: []string{trace}}, 200).Sources
						require.Len(t, sources, 1)
						f.seedMixedEvidence(t, projectionOff, emitter, artifact, sources)
						require.Equal(t, 1, f.count(t, "traces", artifact))
						artifactIn := traceDeletionInput{deletionAgent: emitter, TraceIDs: []string{artifact}}
						before := f.command(t, "resolve", artifactIn, 200).Sources
						require.Len(t, before, 1)
						direct := traceDeletionInput{deletionAgent: emitter, RequestID: "direct-mixed", ActorKey: "fixture-key", TraceIDs: []string{artifact}}
						f.command(t, "begin", direct, 409)
						require.Equal(t, 1, f.count(t, "diagnosis_outputs", artifact))
						evidenceSpan := "0100000000000000"
						_, err := StoreTraceMedia(context.Background(), f.db, f.prefix, emitter.Org, emitter.Space, emitter.Agent, artifact, evidenceSpan, "input", "application/pdf", []byte("%PDF-evidence"))
						require.NoError(t, err)
						ref, err := StoreTraceMedia(context.Background(), f.db, f.prefix, a.Org, a.Space, a.Agent, trace, strings.Repeat("1", 16), "input", "application/pdf", []byte("%PDF-fixture"))
						require.NoError(t, err)
						require.NotEmpty(t, ref)
						req := traceDeletionInput{deletionAgent: a, RequestID: "derived", ActorKey: "fixture-key", TraceIDs: []string{trace}}
						f.command(t, "begin", req, 200)
						// An old publisher under the deletion gate gets a retry.
						require.Equal(t, 503, f.sendTraces(emitter, artifact, 2, sources).Code)
						f.command(t, "commit", req, 200)
						f.command(t, "finish", req, 200)
						require.Equal(t, 0, f.count(t, "logs", trace))
						require.Equal(t, 0, f.count(t, "trace_media", trace))
						require.Equal(t, 0, f.count(t, "traces", artifact))
						require.Equal(t, 0, f.count(t, "trace_media", artifact))
						require.Empty(t, f.command(t, "resolve", artifactIn, 200).Sources)
						if !projectionOff {
							var floor int64
							require.Zero(t, f.count(t, "trace_sources", artifact))
							require.NoError(t, f.db.QueryRow("SELECT revision_floor FROM "+tableName(f.prefix, ownershipDeletionTable)+" WHERE "+deletionTraceWhere, a.Org, a.Space, artifact).Scan(&floor))
							require.Greater(t, floor, int64(1))
							tx, err := f.db.Begin()
							require.NoError(t, err)
							allowed, err := TraceProjectionWriteAllowed(context.Background(), tx, f.prefix, a.Org, a.Space, emitter.Agent, artifact, floor-1)
							require.NoError(t, tx.Rollback())
							require.NoError(t, err)
							require.False(t, allowed, "a purged evidence copy still rejects its stale projection without a native Trace tombstone")
						}
						_, err = StoreTraceMedia(context.Background(), f.db, f.prefix, emitter.Org, emitter.Space, emitter.Agent, artifact, evidenceSpan, "input", "application/pdf", []byte("%PDF-revoked-evidence"))
						require.ErrorIs(t, err, errDeletedTraceReplay)
						require.Equal(t, 200, f.sendTraces(b, trace, 1, nil).Code)
						require.Equal(t, 200, f.sendTraces(emitter, artifact, 2, sources).Code)
						require.Equal(t, 0, f.count(t, "traces", artifact))
						require.Equal(t, 200, f.sendTraces(b, artifact, 1, nil).Code)
						after := f.command(t, "resolve", traceDeletionInput{deletionAgent: b, TraceIDs: []string{artifact}}, 200).Sources
						require.Len(t, after, 1)
						require.NotEqual(t, before[0].Source, after[0].Source)
						_, err = StoreTraceMedia(context.Background(), f.db, f.prefix, b.Org, b.Space, b.Agent, artifact, evidenceSpan, "input", "application/pdf", []byte("%PDF-new-agent"))
						require.NoError(t, err)
						_, err = StoreTraceMedia(context.Background(), f.db, f.prefix, a.Org, a.Space, a.Agent, trace, strings.Repeat("1", 16), "input", "application/pdf", []byte("%PDF-replay"))
						require.True(t, IsDeletedTraceReplay(err), fmt.Sprint(err))
					})
					t.Run("partial evidence purge preserves foreign media and source bounds", func(t *testing.T) {
						const source = "22222000000000000000000000000001"
						const artifact = "22222000000000000000000000000002"
						emitter := deletionAgent{a.Org, a.Space, "agentlens"}
						const span = "0100000000000000"
						require.Equal(t, 200, f.sendTraces(a, source, 1, nil).Code)
						refs := f.command(t, "resolve", traceDeletionInput{deletionAgent: a, TraceIDs: []string{source}}, 200).Sources
						require.Len(t, refs, 1)
						f.seedMixedEvidence(t, projectionOff, emitter, artifact, refs)
						require.Equal(t, 200, f.sendTraces(b, artifact, 2, nil).Code)
						otherEmitter := deletionAgent{emitter.Org, emitter.Space, strings.ToUpper(emitter.Agent)}
						otherSpace := deletionAgent{emitter.Org, strings.ToLower(emitter.Space), emitter.Agent}
						for _, media := range []deletionAgent{emitter, otherEmitter, otherSpace} {
							_, err := StoreTraceMedia(context.Background(), f.db, f.prefix, media.Org, media.Space, media.Agent, artifact, span, "input", "application/pdf", []byte("%PDF-scoped"))
							require.NoError(t, err)
						}
						req := traceDeletionInput{deletionAgent: a, RequestID: "partial-evidence", ActorKey: "fixture-key", TraceIDs: []string{source}}
						f.command(t, "begin", req, 200)
						f.command(t, "commit", req, 200)
						f.command(t, "finish", req, 200)
						require.Equal(t, 1, f.count(t, "traces", artifact))
						for media, want := range map[deletionAgent]int{emitter: 0, otherEmitter: 1, otherSpace: 1} {
							var count int
							require.NoError(t, f.db.QueryRow("SELECT COUNT(*) FROM "+tableName(f.prefix, "trace_media")+" WHERE BINARY space_id=BINARY ? AND BINARY agent_id=BINARY ? AND trace_id=?", media.Space, media.Agent, artifact).Scan(&count))
							require.Equal(t, want, count)
						}
						if !projectionOff {
							var timestamp, first, last, revision, floor int64
							var user, product string
							var valid bool
							require.NoError(t, f.db.QueryRow("SELECT timestamp FROM "+tableName(f.prefix, "traces")+" WHERE "+deletionTraceWhere, a.Org, a.Space, artifact).Scan(&timestamp))
							require.NoError(t, f.db.QueryRow("SELECT min_timestamp,max_timestamp,source_revision,user_id,agent_product,scope_valid FROM "+tableName(f.prefix, "trace_sources")+" WHERE "+deletionTraceWhere, a.Org, a.Space, artifact).Scan(&first, &last, &revision, &user, &product, &valid))
							require.True(t, valid)
							require.Equal(t, "fixture-user", user)
							require.Equal(t, "fixture-agent", product)
							require.Equal(t, timestamp, first)
							require.Equal(t, timestamp, last)
							require.NoError(t, f.db.QueryRow("SELECT revision_floor FROM "+tableName(f.prefix, ownershipDeletionTable)+" WHERE "+deletionTraceWhere, a.Org, a.Space, artifact).Scan(&floor))
							require.Equal(t, revision, floor)
							require.Greater(t, floor, int64(2))
						}
					})
				})
			}
		})
	}
}

func TestTraceDeletionRejectsCollatingMultiOrgUpsert(t *testing.T) {
	for _, env := range []string{"SIGNOZ_TEST_OCEANBASE_DSN", "SIGNOZ_TEST_SEEKDB_DSN"} {
		t.Run(env, func(t *testing.T) {
			dsn := os.Getenv(env)
			if dsn == "" {
				t.Skip("set dedicated engine test DSN")
			}
			a := deletionAgent{"ORG", "SPACE", "agent-a"}
			foreign := deletionAgent{"org", a.Space, a.Agent}
			for index, table := range []string{"traces", "logs"} {
				t.Run(table, func(t *testing.T) {
					f := newScopedDeletionFixture(t, dsn, true, "")
					id := fmt.Sprintf("%032x", index+1)
					request := traceDeletionInput{deletionAgent: a, RequestID: "multi-org-" + table, ActorKey: "fixture-key", TraceIDs: []string{id}}
					require.Equal(t, 200, f.sendTraces(a, id, 1, nil).Code)
					require.Equal(t, 200, f.sendLog(a, id, table+"-fixture-log").Code)
					f.command(t, "begin", request, 200)
					if table == "traces" {
						require.Equal(t, 200, f.sendTraces(foreign, id, 1, nil).Code)
					} else {
						require.Equal(t, 200, f.sendLog(foreign, id, table+"-fixture-log").Code)
					}
					// Preserve baseline OTLP upsert behavior. The raw PK keeps
					// the old org spelling, but its stamped owner is foreign.
					var resource string
					require.NoError(t, f.db.QueryRow("SELECT resource_attributes FROM "+tableName(f.prefix, table)+" WHERE BINARY org_id=BINARY ? AND space_id=? AND trace_id=?", a.Org, a.Space, id).Scan(&resource))
					require.Contains(t, resource, `"aivision.org.id":"org"`)
					f.command(t, "commit", request, 409)
					f.command(t, "cancel", request, 200)
					require.Equal(t, 1, f.count(t, table, id))
				})
			}
		})
	}
}

// Measure the configured protocol limit in a real storage transaction. This
// stays separate from the release scenarios so their fixture can run quickly.
func TestTraceDeletionBatchLimitTiming(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_TRACE_DELETION_TIMING_DSN")
	if dsn == "" {
		t.Skip("set dedicated timing database DSN")
	}
	fixture := newDeletionFixture(t, dsn, false)
	agent := deletionAgent{"ORG", "SPACE", "timing-agent"}
	traces := ptrace.NewTraces()
	resources := traces.ResourceSpans().AppendEmpty()
	resources.Resource().Attributes().PutStr(trustedSpaceIDKey, agent.Space)
	resources.Resource().Attributes().PutStr(trustedDeletionAgent, agent.Agent)
	resources.Resource().Attributes().PutStr(trustedUserIDKey, "timing-user")
	resources.Resource().Attributes().PutStr("ant.agent.product", "fixture-agent")
	spans := resources.ScopeSpans().AppendEmpty().Spans()
	ids := make([]string, 0, 1000)
	for n := 1; n <= 1000; n++ {
		id := fmt.Sprintf("%032x", n)
		value, err := hex.DecodeString(id)
		require.NoError(t, err)
		ids = append(ids, id)
		span := spans.AppendEmpty()
		var traceID pcommon.TraceID
		copy(traceID[:], value)
		span.SetTraceID(traceID)
		span.SetSpanID(pcommon.SpanID{1})
		span.SetName("batch timing")
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Now().Add(-time.Second)))
		span.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	}
	ingestStart := time.Now()
	response := fixture.postOTLP("/v1/traces", traces)
	require.Equalf(t, 200, response.Code, "%s", response.Body.String())
	ingestDuration := time.Since(ingestStart)
	request := traceDeletionInput{deletionAgent: agent, RequestID: "timing", ActorKey: "fixture-key", TraceIDs: ids}
	beginStart := time.Now()
	require.Len(t, fixture.command(t, "begin", request, 200).Sources, 1000)
	beginDuration := time.Since(beginStart)
	commitStart := time.Now()
	fixture.command(t, "commit", request, 200)
	commitDuration := time.Since(commitStart)
	fixture.command(t, "finish", request, 200)
	t.Logf("1000 IDs: ingest %s; begin %s; source commit %s; begin through finish %s", ingestDuration, beginDuration, commitDuration, time.Since(beginStart))
}
