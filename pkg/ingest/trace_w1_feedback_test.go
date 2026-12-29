package ingest

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

const serviceHeader = "X-Signoz-W1-Service-Us"

// Exercise the native handler through commit. Delay the storage work to
// check that the response does not report only parsing or admission time.
func TestW1ServiceFeedback(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_ADMISSION_TRIAL", "4")
	for _, tc := range []struct {
		name, trial, request                           string
		unknownLength, bulk, commitError, wantFeedback bool
	}{
		{name: "success", trial: "1", request: "1", wantFeedback: true},
		{name: "trial off", request: "1"},
		{name: "absent", trial: "1"},
		{name: "unknown version", trial: "1", request: "2"},
		{name: "unknown length", trial: "1", request: "1", unknownLength: true},
		{name: "expanded bulk", trial: "1", request: "1", bulk: true},
		{name: "commit error", trial: "1", request: "1", commitError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL", tc.trial)
			db, m, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			ep := endpoint{cfg: Config{OrgID: "org", InternalKey: "test-key", TablePrefix: "test", ProjectionMaintenanceDisabled: true},
				db: db, logger: testLogger(), tracesTable: "test_traces", traceDeletion: &traceDeletionStore{prefix: "test"}}
			m.ExpectBegin()
			m.ExpectQuery("SELECT enabled,generation").WillReturnRows(sqlmock.NewRows([]string{"enabled"}))
			m.ExpectExec("INSERT INTO .*agent_id").WillReturnResult(sqlmock.NewResult(0, 1))
			m.ExpectQuery("SELECT gate_request").WillReturnRows(sqlmock.NewRows([]string{"gate"}).AddRow(""))
			m.ExpectExec("INSERT INTO .*provenance").WillReturnResult(sqlmock.NewResult(0, 1))
			m.ExpectQuery("SELECT org_id,space_id,trace_id,provenance").WillReturnRows(
				sqlmock.NewRows([]string{"org", "space", "trace", "provenance"}).AddRow("org", "trusted-space", w1TestTraceID('A'),
					`{"source_id":"fixture","native":true,"incomplete":true,"owners":["agent-a"]}`))
			m.ExpectQuery("SELECT org_id,space_id,trace_id,agent_id").WillReturnRows(sqlmock.NewRows([]string{"agent_id"}))
			m.ExpectQuery("SELECT org_id,space_id,trace_id,write_revision").WillReturnRows(sqlmock.NewRows([]string{"id"}))
			m.ExpectQuery("SELECT EXISTS.*test_traces.*EXISTS.*test_span_ingest_w1").WillReturnRows(sqlmock.NewRows([]string{"raw", "sidecar"}).AddRow(0, 0))
			m.ExpectExec("INSERT INTO test_traces").WillDelayFor(3 * time.Millisecond).WillReturnResult(sqlmock.NewResult(0, 1))
			m.ExpectExec("INSERT INTO .*test_span_ingest_w1").WillReturnResult(sqlmock.NewResult(0, 1))
			m.ExpectExec("INSERT INTO .*test_trace_ingest_w1").WillReturnResult(sqlmock.NewResult(0, 1))
			if tc.commitError {
				m.ExpectCommit().WillReturnError(errors.New("commit failed"))
			} else {
				m.ExpectCommit()
			}
			input := w1Fixture("A")
			if tc.bulk {
				input.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().PutStr("expanded", strings.Repeat("x", 40000))
			}
			res := requestW1Fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.request != "" {
					r.Header.Set("X-Signoz-W1-Feedback", tc.request)
				}
				if tc.unknownLength {
					r.ContentLength = -1
				}
				ep.handleW1Traces(w, r)
			}), input, false)
			require.NoError(t, m.ExpectationsWereMet())
			if tc.commitError {
				require.Equal(t, http.StatusServiceUnavailable, res.Code)
				require.Equal(t, "1", res.Header().Get("Retry-After"))
			} else {
				require.Equal(t, http.StatusOK, res.Code)
			}
			if tc.wantFeedback {
				us, err := strconv.ParseInt(res.Result().Header.Get(serviceHeader), 10, 64)
				require.NoError(t, err)
				require.GreaterOrEqual(t, us, int64(3000))
			} else {
				require.Empty(t, res.Result().Header.Values(serviceHeader))
			}
		})
	}
}

func TestW1ServiceFeedbackOmittedOnRejection(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL", "1")
	ep := endpoint{cfg: Config{OrgID: "org", InternalKey: "test-key"}, logger: testLogger()}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("X-Signoz-W1-Feedback", "1")
		ep.handleW1Traces(w, r)
	})
	unauthorized := requestW1Fixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(internalKeyHeader)
		handler.ServeHTTP(w, r)
	}), w1Fixture("A"), false)
	require.Equal(t, http.StatusUnauthorized, unauthorized.Code)
	require.Empty(t, unauthorized.Header().Values(serviceHeader))

	bulk := holdW1Bulk(t)
	busy := requestW1Fixture(t, handler, w1Fixture("AA"), false)
	require.Equal(t, http.StatusTooManyRequests, busy.Code)
	require.Equal(t, "1", busy.Header().Get("Retry-After"))
	require.Empty(t, busy.Header().Values(serviceHeader))
	bulk.release()
	bad := w1Fixture("A")
	bad.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetTraceID([16]byte{})
	partial := requestW1Fixture(t, handler, bad, false)
	require.Equal(t, http.StatusOK, partial.Code)
	receipt := ptraceotlp.NewExportResponse()
	require.NoError(t, receipt.UnmarshalProto(partial.Body.Bytes()))
	require.EqualValues(t, 1, receipt.PartialSuccess().RejectedSpans())
	require.Empty(t, partial.Header().Values(serviceHeader))
}
