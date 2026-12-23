package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// The input is shared with AI Vision's AgentLens and gateway suites. Pin it
// here so a changed test vector must be reviewed by both repositories.
func TestDiagnosisStorageContract(t *testing.T) {
	path := os.Getenv("AIVISION_DIAGNOSIS_FIXTURE")
	if path == "" {
		t.Skip("set AIVISION_DIAGNOSIS_FIXTURE to agentlens/tests/fixtures/diagnosis_storage/v1.json")
	}
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "546860778f35c44c28cbe4dff470683eb170e05de8687583abff8894dc50bc11", fmt.Sprintf("%x", sha256.Sum256(raw)))
	var fixture struct {
		Version int `json:"schema_version"`
		Cases   []struct {
			ID                string
			Mode              string
			Repeat            int
			Reject            bool
			Business, Results []string
			Resources         []struct {
				Org, Space, Agent string
				Publisher         bool
				Spans             []struct {
					TraceID string `json:"trace_id"`
					SpanID  string `json:"span_id"`
					Name    string
					Attrs   map[string]any
				}
			}
		}
	}
	require.NoError(t, json.Unmarshal(raw, &fixture))
	require.Equal(t, 1, fixture.Version)
	require.NotEmpty(t, fixture.Cases)
	for _, tc := range fixture.Cases {
		t.Run(tc.ID, func(t *testing.T) {
			td := ptrace.NewTraces()
			for _, source := range tc.Resources {
				rs := td.ResourceSpans().AppendEmpty()
				a := rs.Resource().Attributes()
				a.PutStr(trustedOrgIDKey, source.Org)
				a.PutStr(trustedSpaceIDKey, source.Space)
				a.PutStr(trustedDeletionAgent, source.Agent)
				a.PutStr("service.name", "agentlens")
				if source.Publisher {
					a.PutBool(traceDeletionEvidencePublisher, true)
					a.PutStr(diagnosisKeyID, "agentlens")
				}
				spans := rs.ScopeSpans().AppendEmpty().Spans()
				for _, raw := range source.Spans {
					span := spans.AppendEmpty()
					span.SetName(raw.Name)
					trace, err := hex.DecodeString(raw.TraceID)
					require.NoError(t, err)
					span.SetTraceID(pcommon.TraceID(trace))
					id, err := hex.DecodeString(raw.SpanID)
					require.NoError(t, err)
					span.SetSpanID(pcommon.SpanID(id))
					if n, ok := raw.Attrs["attempt"].(float64); ok {
						raw.Attrs["attempt"] = int64(n)
					}
					require.NoError(t, span.Attributes().FromRaw(raw.Attrs))
				}
			}
			if tc.Mode == diagnosisLegacy {
				t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", tc.Mode)
				_, _, err := configuredDiagnosisStorage("signoz", "ingest")
				require.Error(t, err)
				return
			}
			ep := endpoint{storage: diagnosisStorage{Mode: tc.Mode}}
			require.Positive(t, tc.Repeat)
			for range tc.Repeat {
				batch, err := ep.traceBatch(td)
				require.Equal(t, tc.Reject, err != nil)
				keys := func(rows [][]any) []string {
					var out []string
					for _, row := range rows {
						out = append(out, fmt.Sprintf("%s/%s/%s/%s", row[0], row[1], row[3], row[4]))
					}
					return out
				}
				require.ElementsMatch(t, tc.Business, keys(batch.rows))
				require.ElementsMatch(t, tc.Results, keys(batch.outputs))
			}
		})
	}
}

func TestDiagnosisStorageAuthenticationAndMode(t *testing.T) {
	t.Setenv("SIGNOZ_TRACE_DELETION_KEY", "delete")
	t.Setenv("AIVISION_DIAGNOSIS_STORAGE_KEY", "")
	t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", "")
	_, _, err := configuredDiagnosisStorage("custom", "ingest")
	require.Error(t, err)
	t.Setenv("AIVISION_DIAGNOSIS_STORAGE_KEY", "discovery")
	defaults, _, err := configuredDiagnosisStorage("custom", "ingest")
	require.NoError(t, err)
	require.Equal(t, splitStorage("custom"), defaults)
	t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", "legacy")
	_, _, err = configuredDiagnosisStorage("custom", "ingest")
	require.Error(t, err)
	t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", "unknown")
	_, _, err = configuredDiagnosisStorage("custom", "ingest")
	require.Error(t, err)
	t.Setenv("AIVISION_DIAGNOSIS_STORAGE_MODE", "split")
	for _, bad := range []string{"", " ", "key ", "delete", "ingest"} {
		t.Setenv("AIVISION_DIAGNOSIS_STORAGE_KEY", bad)
		_, _, err = configuredDiagnosisStorage("custom", "ingest")
		require.Error(t, err)
	}
	t.Setenv("AIVISION_DIAGNOSIS_STORAGE_KEY", "discovery")
	_, _, err = configuredDiagnosisStorage("custom", "")
	require.Error(t, err)
	storage, key, err := configuredDiagnosisStorage("custom", "ingest")
	require.NoError(t, err)
	ep := endpoint{storage: storage, diagnosisKey: key, cfg: Config{InternalKey: "ingest"}, logger: testLogger()}
	for _, bad := range []string{"", "ingest", "delete"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/diagnosis-storage", nil)
		req.Header.Set(diagnosisKeyHeader, bad)
		res := httptest.NewRecorder()
		ep.handleDiagnosisStorage(res, req)
		require.Equal(t, http.StatusUnauthorized, res.Code)
		require.NotContains(t, res.Body.String(), "discovery")
	}
	for _, tc := range []struct {
		key, mode string
		want      int
	}{
		{"discovery", "split", 401}, {"ingest", "legacy", 400}, {"ingest", "", 400}, {"ingest", "split", 200},
	} {
		req := httptest.NewRequest(http.MethodPost, "/v1/traces", nil)
		req.Header.Set(internalKeyHeader, tc.key)
		if tc.mode != "" {
			req.Header.Set(diagnosisModeHeader, tc.mode)
		}
		res := httptest.NewRecorder()
		ep.handleTraces(res, req)
		require.Equal(t, tc.want, res.Code)
	}
}

func TestDiagnosisStorageRejectsInvalidIdentity(t *testing.T) {
	for _, id := range []string{"", "short", strings.Repeat("A", 32), strings.Repeat("0", 33), strings.Repeat("g", 32)} {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		storage := diagnosisStorage{Mode: diagnosisSplit, SchemaVersion: 1, Prefix: "test"}
		mock.ExpectQuery("SELECT COUNT.*information_schema.TABLES").WillReturnRows(sqlmock.NewRows([]string{"n"}).AddRow(1))
		mock.ExpectQuery("SELECT storage_mode,schema_version,ready,installation_id").WillReturnRows(sqlmock.NewRows([]string{"storage_mode", "schema_version", "ready", "installation_id"}).AddRow("split", 1, true, id))
		require.ErrorContains(t, storage.initialize(context.Background(), db), "installation ID")
		require.NoError(t, mock.ExpectationsWereMet())
		db.Close()
	}
}

func TestInvalidPublisherRejectsWholeBatch(t *testing.T) {
	ep := endpoint{storage: diagnosisStorage{Mode: diagnosisSplit}, cfg: Config{OrgID: "ORG"}}
	for name, mutate := range map[string]func(pcommon.Map, ptrace.Span){
		"publisher without key": func(r pcommon.Map, s ptrace.Span) { r.Remove(diagnosisKeyID) },
		"key without publisher": func(r pcommon.Map, s ptrace.Span) { r.Remove(traceDeletionEvidencePublisher) },
		"string marker":         func(r pcommon.Map, s ptrace.Span) { r.PutStr(traceDeletionEvidencePublisher, "true") },
		"mismatched org":        func(r pcommon.Map, s ptrace.Span) { r.PutStr(trustedOrgIDKey, "another") },
		"missing agent":         func(r pcommon.Map, s ptrace.Span) { r.Remove(trustedDeletionAgent) },
		"conflicting service":   func(r pcommon.Map, s ptrace.Span) { s.Attributes().PutStr("service.name", "other") },
		"missing body":          func(r pcommon.Map, s ptrace.Span) { s.Attributes().PutStr("record.body", " ") },
		"float attempt":         func(r pcommon.Map, s ptrace.Span) { s.Attributes().PutDouble("attempt", 1) },
		"bad refs":              func(r pcommon.Map, s ptrace.Span) { s.Attributes().PutStr(traceDeletionSourceRefs, "null") },
		"unknown span":          func(r pcommon.Map, s ptrace.Span) { s.SetName("other") },
		"child":                 func(r pcommon.Map, s ptrace.Span) { s.SetParentSpanID(pcommon.SpanID{7}) },
		"empty trace":           func(r pcommon.Map, s ptrace.Span) { s.SetTraceID(pcommon.TraceID{}) },
		"empty span":            func(r pcommon.Map, s ptrace.Span) { s.SetSpanID(pcommon.SpanID{}) },
	} {
		t.Run(name, func(t *testing.T) {
			td := ptrace.NewTraces()
			appendDiagnosisFixture(td, false, 1)
			appendDiagnosisFixture(td, true, 2)
			mutate(appendDiagnosisFixture(td, true, 3))
			batch, err := ep.traceBatch(td)
			require.ErrorIs(t, err, errInvalidDiagnosis)
			require.Empty(t, batch.rows)
			require.Empty(t, batch.outputs)
		})
	}
}

func TestDiagnosisEvidenceMustMatchTarget(t *testing.T) {
	td := ptrace.NewTraces()
	res, span := appendDiagnosisFixture(td, true, 1)
	ref := traceDeletionSource{deletionAgent{"ORG", "SPACE", "agent-a"}, strings.Repeat("f", 32), strings.Repeat("1", 32)}
	encode := func(refs ...traceDeletionSource) {
		raw, err := json.Marshal(refs)
		require.NoError(t, err)
		span.Attributes().PutStr(traceDeletionSourceRefs, string(raw))
	}
	encode(ref)
	require.True(t, validDiagnosisSpan(span, res))
	encode(ref, ref)
	require.False(t, validDiagnosisSpan(span, res))
	ref.Trace = strings.Repeat("e", 32)
	encode(ref)
	require.False(t, validDiagnosisSpan(span, res))
	span.Attributes().PutStr(traceDeletionSourceRefs, "[]")
	require.True(t, validDiagnosisSpan(span, res))
}

func TestDiagnosisStatusAndEnvelopeRoundTrip(t *testing.T) {
	ep := endpoint{storage: diagnosisStorage{Mode: diagnosisSplit}}
	for _, status := range []string{"failed", "succeeded", "canceled"} {
		td := ptrace.NewTraces()
		_, s := appendDiagnosisFixture(td, true, 1)
		s.SetName("task_stats")
		s.Events().AppendEmpty().SetName("event")
		s.Links().AppendEmpty().SetTraceID(pcommon.TraceID{9})
		s.Status().SetCode(ptrace.StatusCodeError)
		s.Attributes().PutStr("status", status)
		s.Attributes().PutStr("stats_scope", "owner")
		s.Attributes().PutStr("owner_id", "owner-1")
		s.Attributes().PutStr("record.body", "opaque body")
		rs := td.ResourceSpans().At(0)
		rs.ScopeSpans().At(0).Scope().Attributes().PutBool("scope-attr", true)
		baseline, err := buildSpanRows(td, "")
		require.NoError(t, err)
		appendDiagnosisFixture(td, false, 2)
		batch, err := ep.traceBatch(td)
		require.NoError(t, err)
		require.Len(t, batch.rows, 1)
		require.Equal(t, baseline, batch.outputs)
		require.Equal(t, 2, td.SpanCount())
	}
}

func TestDiagnosisSplitRetryAndAtomicity(t *testing.T) {
	for _, failure := range []string{"business", "output", "retry"} {
		t.Run(failure, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			ep := endpoint{db: db, cfg: Config{TablePrefix: "test"}, storage: diagnosisStorage{Mode: diagnosisSplit}, tracesTable: spansTable("test")}
			td := ptrace.NewTraces()
			appendDiagnosisFixture(td, false, 1)
			appendDiagnosisFixture(td, true, 2)
			batch, err := ep.traceBatch(td)
			require.NoError(t, err)
			for i := 0; i < 2; i++ {
				mock.ExpectBegin()
				mock.ExpectQuery("SELECT enabled,generation,schema_version").WillReturnRows(sqlmock.NewRows([]string{"enabled", "generation", "schema_version"}).AddRow(false, 0, 0))
				business := mock.ExpectPrepare("INSERT INTO " + ep.tracesTable).ExpectExec()
				if failure == "business" {
					business.WillReturnError(&mysql.MySQLError{Number: 1054})
					mock.ExpectRollback()
					break
				}
				business.WillReturnResult(sqlmock.NewResult(0, 1))
				output := mock.ExpectPrepare("INSERT INTO " + diagnosisOutputsTable("test")).ExpectExec()
				if failure == "output" {
					output.WillReturnError(&mysql.MySQLError{Number: 1054})
					mock.ExpectRollback()
					break
				}
				if i == 0 {
					output.WillReturnError(&mysql.MySQLError{Number: 1213})
					mock.ExpectRollback()
				} else {
					output.WillReturnResult(sqlmock.NewResult(0, 1))
					mock.ExpectCommit()
				}
			}
			err = ep.writeTraces(context.Background(), batch)
			require.Equal(t, failure != "retry", err != nil)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestTraceFailuresDoNotExposeEvidence(t *testing.T) {
	ep := endpoint{logger: testLogger()}
	w := httptest.NewRecorder()
	ep.reportTraceFailure(w, fmt.Errorf("failed sensitive-table with secret credential and %s", strings.Repeat("private", 32)))
	require.Equal(t, 500, w.Code)
	require.Equal(t, "Internal Server Error\n", w.Body.String())
}
