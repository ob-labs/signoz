package aivision

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

// These are resource failures from valid queries, not malformed input. Exercise
// the actual preflight and HTTP error writer; no raw payload read may follow.
func TestTraceWindowResourceBoundsReturn413(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		traces, spans, bytes, maxBytes int64
	}{
		{"trace_count", 50001, 50001, 1024, 1024},
		{"span_count", 1, 500001, 1024, 1024},
		{"source_bytes", 6000, 6000, 512*1024*1024 + 1, 128 * 1024},
		{"single_span", 1, 1, 16*1024*1024 + 1, 16*1024*1024 + 1},
	} {
		for _, metrics := range []bool{false, true} {
			name := tc.name + "/window"
			if metrics {
				name = tc.name + "/metrics-window"
			}
			t.Run(name, func(t *testing.T) {
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				defer db.Close()
				store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
				mock.ExpectBegin()
				mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").WillReturnRows(
					sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(tc.traces, tc.spans, tc.bytes, tc.maxBytes))
				if metrics && (tc.bytes > traceWindowPayloadLimit || tc.maxBytes > traceSpanSourceByteLimit) {
					mock.ExpectQuery("SELECT i.trace_id,i.span_count.*HAVING").WillReturnRows(ownerProbeRows())
				}
				mock.ExpectRollback()
				result, err := store.traceWindowRepresentation(context.Background(), "org", windowTestParams(), true, traceWindowPayloadLimit, metrics)
				require.Error(t, err)
				require.Nil(t, result, "over-budget windows must not return partial success")
				w := httptest.NewRecorder()
				(&handler{}).writeBackendError(w, err)
				require.Equal(t, 413, w.Code, w.Body.String())
				var body map[string]any
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
				require.Equal(t, "error", body["status"])
				require.Contains(t, body["error"], "512 MiB source")
				require.NoError(t, mock.ExpectationsWereMet())
			})
		}
	}
}

func TestTraceWindowInvalidScopeRemains400(t *testing.T) {
	p := windowTestParams()
	p.SpaceID = strings.Repeat("s", 256)
	store := &oceanBaseStore{}
	result, err := store.traceWindow(context.Background(), "org", p, true)
	require.Error(t, err)
	require.Nil(t, result)
	w := httptest.NewRecorder()
	(&handler{}).writeBackendError(w, err)
	require.Equal(t, 400, w.Code, w.Body.String())
}

func TestBackendErrorPreservesClientAndRateLimitSemantics(t *testing.T) {
	h := &handler{logger: slog.New(slog.DiscardHandler)}
	cases := []struct {
		name        string
		err         error
		status      int
		retryAfter  string
		bodyMessage string
	}{
		{
			name:        "database invalid datatype",
			err:         &mysql.MySQLError{Number: 5874, Message: "invalid datatype"},
			status:      500,
			bodyMessage: "query failed",
		},
		{
			name:        "wrapped database invalid datatype",
			err:         errors.WrapInternalf(&mysql.MySQLError{Number: 5874, Message: "invalid datatype"}, errors.CodeInternal, "query failed"),
			status:      500,
			bodyMessage: "query failed",
		},
		{
			name:       "rate limited",
			err:        errors.New(errors.TypeTooManyRequests, errors.CodeInternal, "slow down").WithRetryAfter(2 * time.Second),
			status:     429,
			retryAfter: "2",
		},
		{
			name:        "invalid input",
			err:         errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid space_id"),
			status:      400,
			bodyMessage: "invalid space_id",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			h.writeBackendError(w, tc.err)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			if tc.retryAfter != "" {
				require.Equal(t, tc.retryAfter, w.Header().Get("Retry-After"))
			}
			if tc.bodyMessage != "" {
				require.Contains(t, w.Body.String(), tc.bodyMessage)
			}
		})
	}
}
