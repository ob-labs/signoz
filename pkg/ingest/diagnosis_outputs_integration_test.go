package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

func postSplit(t *testing.T, f deletionFixture, traces ptrace.Traces, want int) {
	t.Helper()
	body, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(body))
	request.Header.Set(internalKeyHeader, "fixture-ingest")
	request.Header.Set(diagnosisModeHeader, diagnosisSplit)
	w := httptest.NewRecorder()
	f.router.ServeHTTP(w, request)
	require.Equal(t, want, w.Code, w.Body.String())
}

func TestDiagnosisStorageDB(t *testing.T) {
	for _, env := range []string{"SIGNOZ_TEST_SEEKDB_DSN", "SIGNOZ_TEST_OCEANBASE_DSN"} {
		t.Run(env, func(t *testing.T) {
			dsn := os.Getenv(env)
			if dsn == "" {
				t.Skip("set dedicated engine test DSN")
			}
			t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", diagnosisSplit)
			t.Setenv("AIVISION_DIAGNOSIS_STORAGE_KEY", "discovery-only")
			f := newDeletionFixture(t, dsn, false)
			control := tableName(f.prefix, "diagnosis_storage")
			var persistedID string
			require.NoError(t, f.db.QueryRow("SELECT installation_id FROM "+control+" WHERE id=1").Scan(&persistedID))
			require.Regexp(t, "^[0-9a-f]{32}$", persistedID)
			capability := func(want int) {
				request := httptest.NewRequest(http.MethodGet, "/v1/diagnosis-storage", nil)
				request.Header.Set(diagnosisKeyHeader, "discovery-only")
				w := httptest.NewRecorder()
				f.router.ServeHTTP(w, request)
				require.Equal(t, want, w.Code, w.Body.String())
				if want == http.StatusOK {
					var result diagnosisStorage
					require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
					require.Equal(t, diagnosisStorage{SchemaVersion: 1, InstallationID: persistedID, Mode: "split", Prefix: f.prefix, BusinessTable: f.prefix + "_traces", ResultTable: f.prefix + "_diagnosis_outputs"}, result)
				}
			}
			capability(200)
			ctx := context.Background()
			storage, _, err := configuredDiagnosisStorage(f.prefix, "fixture-ingest")
			require.NoError(t, err)
			require.NoError(t, storage.initialize(context.Background(), f.db))
			require.Equal(t, persistedID, storage.InstallationID)
			// Simulate a live switch to another fully provisioned database
			// with the same schema, prefix and mode.
			otherID := strings.Repeat("f", 32)
			if otherID == persistedID {
				otherID = strings.Repeat("e", 32)
			}
			_, err = f.db.Exec("UPDATE "+control+" SET installation_id=? WHERE id=1", otherID)
			require.NoError(t, err)
			capability(503)
			require.Error(t, storage.initialize(ctx, f.db))
			_, err = f.db.Exec("UPDATE "+control+" SET installation_id=? WHERE id=1", persistedID)
			require.NoError(t, err)
			capability(200)
			t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", diagnosisLegacy)
			require.Error(t, AddToRouter(mux.NewRouter(), Config{DSN: dsn, TablePrefix: f.prefix, InternalKey: "fixture-ingest"}, testLogger()))
			t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", diagnosisSplit)
			traces := ptrace.NewTraces()
			_, src := appendDiagnosisFixture(traces, false, 1)
			_, result := appendDiagnosisFixture(traces, true, 2)
			sourceID := traceIDString(src.TraceID())
			outputID := traceIDString(result.TraceID())
			unversioned := httptest.NewRequest(http.MethodPost, "/v1/traces", nil)
			unversioned.Header.Set(internalKeyHeader, "fixture-ingest")
			rejected := httptest.NewRecorder()
			f.router.ServeHTTP(rejected, unversioned)
			require.Equal(t, 400, rejected.Code)
			postSplit(t, f, traces, 200)
			postSplit(t, f, traces, 200)
			for _, table := range []string{"traces", "trace_sources"} {
				require.Equal(t, 1, f.count(t, table, sourceID))
				require.Equal(t, 0, f.count(t, table, outputID))
			}
			require.Equal(t, 1, f.count(t, "diagnosis_outputs", outputID))
			require.Equal(t, 0, f.count(t, "diagnosis_outputs", sourceID))
			// A change of Space permits reuse of a physical key. A new
			// version keeps the logical UUID but uses a fresh physical key.
			other := ptrace.NewTraces()
			res, _ := appendDiagnosisFixture(other, true, 2)
			res.PutStr(trustedSpaceIDKey, "SPACE-2")
			_, feedback := appendDiagnosisFixture(other, true, 8)
			feedback.Attributes().PutStr("record.body", "feedback")
			postSplit(t, f, other, 200)
			var total int
			require.NoError(t, f.db.QueryRow("SELECT COUNT(*) FROM "+diagnosisOutputsTable(f.prefix)).Scan(&total))
			require.Equal(t, 3, total)
			require.Equal(t, 1, f.count(t, "diagnosis_outputs", traceIDString(feedback.TraceID())))
			// A retry with a conflicting payload must also roll back its
			// unrelated business insert and projection.
			src.SetTraceID(pcommon.TraceID{3})
			result.Attributes().PutStr("record.body", "different")
			postSplit(t, f, traces, 409)
			require.Equal(t, 0, f.count(t, "traces", traceIDString(src.TraceID())))
			require.Equal(t, 0, f.count(t, "trace_sources", traceIDString(src.TraceID())))
			scope := deletionAgent{"ORG", "SPACE", "agent-a"}
			refs := f.command(t, "resolve", traceDeletionInput{deletionAgent: scope, TraceIDs: []string{sourceID}}, 200).Sources
			require.Len(t, refs, 1)
			encoded, err := json.Marshal(refs)
			require.NoError(t, err)
			evidence := ptrace.NewTraces()
			_, detail := appendDiagnosisFixture(evidence, true, 4)
			detail.Attributes().PutStr("target_id", sourceID)
			detail.Attributes().PutStr(traceDeletionSourceRefs, string(encoded))
			for i, statsScope := range []string{"owner", "global"} {
				_, sample := appendDiagnosisFixture(evidence, true, byte(5+i))
				sample.SetName("task_stats")
				sample.Attributes().PutStr("stats_scope", statsScope)
				sample.Attributes().PutStr("status", "succeeded")
				sample.Attributes().PutStr("owner_id", "")
				if statsScope == "owner" {
					sample.Attributes().PutStr("owner_id", "owner-a")
				}
				sample.Attributes().PutStr(traceDeletionSourceRefs, string(encoded))
			}
			// A business span with exactly the same key as the diagnostic
			// artifact retains its data, coverage and independent ownership.
			unrelated := ptrace.NewTraces()
			appendDiagnosisFixture(unrelated, false, 4)
			postSplit(t, f, unrelated, 200)
			postSplit(t, f, evidence, 200)
			request := traceDeletionInput{deletionAgent: scope, RequestID: "withdraw", ActorKey: "fixture-key", TraceIDs: []string{sourceID}}
			// Incomplete lineage blocks withdrawal, including all business
			// mutations. Repair it and retry the prepared command.
			f.command(t, "begin", request, 200)
			postSplit(t, f, evidence, 503)
			var original string
			require.NoError(t, f.db.QueryRow("SELECT attributes FROM "+diagnosisOutputsTable(f.prefix)+" WHERE trace_id=?", traceIDString(detail.TraceID())).Scan(&original))
			_, err = f.db.Exec("UPDATE "+diagnosisOutputsTable(f.prefix)+" SET attributes='{}' WHERE trace_id=?", traceIDString(detail.TraceID()))
			require.NoError(t, err)
			f.command(t, "commit", request, 409)
			require.Equal(t, 1, f.count(t, "traces", sourceID))
			_, err = f.db.Exec("UPDATE "+diagnosisOutputsTable(f.prefix)+" SET attributes=? WHERE trace_id=?", original, traceIDString(detail.TraceID()))
			require.NoError(t, err)
			f.command(t, "commit", request, 200)
			f.command(t, "finish", request, 200)
			postSplit(t, f, evidence, 200)
			for _, id := range []byte{4, 5, 6} {
				require.Equal(t, 0, f.count(t, "diagnosis_outputs", traceIDString(pcommon.TraceID{id})))
			}
			for _, table := range []string{"traces", "trace_sources"} {
				require.Equal(t, 1, f.count(t, table, traceIDString(detail.TraceID())))
			}
			late := ptrace.NewTraces()
			_, stale := appendDiagnosisFixture(late, true, 9)
			stale.Attributes().PutStr("target_id", sourceID)
			postSplit(t, f, late, 200)
			require.Equal(t, 0, f.count(t, "diagnosis_outputs", traceIDString(stale.TraceID())))
			require.Equal(t, 0, f.count(t, "traces", sourceID))
			require.Equal(t, 1, f.count(t, "diagnosis_outputs", outputID))
			restored := restoreDiagnosisStorage(t, f, diagnosisSplit)
			require.Equal(t, persistedID, restored.InstallationID)
			copy := deletionFixture{db: f.db, prefix: restored.Prefix}
			require.Equal(t, 1, copy.count(t, "traces", traceIDString(detail.TraceID())))
			require.Equal(t, 1, copy.count(t, "diagnosis_outputs", outputID))
			require.Equal(t, 0, copy.count(t, "diagnosis_outputs", traceIDString(detail.TraceID())))
			require.Equal(t, 1, copy.count(t, markerDeletionTable, sourceID))
			// Neither a partial backup nor a stripped control record can
			// authorize a fallback to the legacy writer.
			_, err = f.db.Exec("DROP TABLE " + tableName(restored.Prefix, markerDeletionTable))
			require.NoError(t, err)
			require.Error(t, restored.initialize(ctx, f.db))
			_, err = f.db.Exec("DROP TABLE " + tableName(restored.Prefix, "diagnosis_storage"))
			require.NoError(t, err)
			require.Error(t, restored.initialize(ctx, f.db))
			t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", diagnosisLegacy)
			_, _, err = configuredDiagnosisStorage(restored.Prefix, "fixture-ingest")
			require.Error(t, err)
			t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", diagnosisSplit)
			_, err = f.db.Exec("DROP TABLE " + diagnosisOutputsTable(f.prefix))
			require.NoError(t, err)
			capability(503)
			require.Error(t, storage.initialize(context.Background(), f.db))
			postSplit(t, f, traces, 500)
			require.Equal(t, 0, f.count(t, "traces", traceIDString(src.TraceID())))
		})
	}
}

func restoreDiagnosisStorage(t *testing.T, f deletionFixture, mode string) diagnosisStorage {
	t.Helper()
	copyPrefix := f.prefix + "_copy"
	require.Regexp(t, tablePrefixPattern, copyPrefix)
	for _, suffix := range []string{"diagnosis_storage", "diagnosis_mixed", "traces", "diagnosis_outputs", "logs", "metric_samples", "trace_media", "trace_media_quota", "trace_media_original",
		agentDeletionTable, writerDeletionTable, ownershipDeletionTable, commandDeletionTable, markerDeletionTable, evidenceDeletionTable, evidenceMediaDeletionTable} {
		from, to := tableName(f.prefix, suffix), tableName(copyPrefix, suffix)
		_, err := f.db.Exec("CREATE TABLE " + to + " LIKE " + from)
		require.NoError(t, err)
		cols, selectCols := "", "*"
		if suffix == "traces" || suffix == "diagnosis_outputs" {
			selectCols = spanColumnNames + ", updated_at"
			cols = "(" + selectCols + ")"
		}
		_, err = f.db.Exec("INSERT INTO " + to + cols + " SELECT " + selectCols + " FROM " + from)
		require.NoError(t, err)
	}
	storage, _, err := configuredDiagnosisStorage(copyPrefix, "fixture-ingest")
	require.NoError(t, err)
	require.Equal(t, mode, storage.Mode)
	require.NoError(t, storage.initialize(context.Background(), f.db))
	conflict := storage
	if mode == diagnosisSplit {
		conflict.Mode = diagnosisLegacy
	} else {
		conflict.Mode = diagnosisSplit
	}
	require.Error(t, conflict.initialize(context.Background(), f.db))
	return storage
}

func appendDiagnosisFixture(td ptrace.Traces, publisher bool, id byte) (pcommon.Map, ptrace.Span) {
	rs := td.ResourceSpans().AppendEmpty()
	res := rs.Resource().Attributes()
	res.PutStr(trustedOrgIDKey, "ORG")
	res.PutStr(trustedSpaceIDKey, "SPACE")
	res.PutStr(trustedDeletionAgent, "agent-a")
	res.PutStr(trustedUserIDKey, "user-a")
	res.PutStr("ant.agent.product", "fixture-agent")
	res.PutStr("service.name", "agentlens")
	if publisher {
		res.PutBool(traceDeletionEvidencePublisher, true)
		res.PutStr(diagnosisKeyID, "agentlens")
	}
	s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	s.SetName("diagnosis_record")
	s.SetTraceID(pcommon.TraceID{id})
	s.SetSpanID(pcommon.SpanID{id})
	s.SetStartTimestamp(1770000000000000001)
	s.SetEndTimestamp(1770000000000000999)
	a := s.Attributes()
	a.PutStr("job_uuid", "job")
	a.PutStr("task_uuid", "task")
	a.PutStr("uuid", "record")
	a.PutStr("target_type", "trace")
	a.PutStr("target_id", strings.Repeat("f", 32))
	a.PutInt("attempt", 1)
	a.PutStr("record.body", "{}")
	return res, s
}
