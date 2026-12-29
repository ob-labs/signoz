package aivision

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	cmock "github.com/SigNoz/clickhouse-go-mock"
	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/stretchr/testify/require"
)

type blockedSpanStore struct {
	nativeJSONTestStore
	db *sql.DB
}

func (s blockedSpanStore) SQLDB() *sql.DB { return s.db }

type blockedSpanHeader struct {
	*httptest.ResponseRecorder
	entered chan int
	resume  chan struct{}
}

func (w *blockedSpanHeader) WriteHeader(code int) {
	w.entered <- code
	<-w.resume
	w.ResponseRecorder.WriteHeader(code)
}

// Hold one shared query permit and stall the oversized response at its
// first transport call. A different Trace must be readable before the
// stalled client resumes. Mode 3 is the control for the same contention.
func TestIsolatedSpanBlocked413(t *testing.T) {
	for _, tc := range []struct {
		mode                     string
		occupied, ordinaryStatus int
	}{
		{"3", 2, http.StatusTooManyRequests},
		{"4", 1, http.StatusOK},
	} {
		t.Run("mode"+tc.mode, func(t *testing.T) {
			t.Setenv("SIGNOZ_AIVISION_TRACE_ADMISSION_TRIAL", tc.mode)
			t.Setenv("SIGNOZ_AIVISION_TRACE_BODY_TRIAL", "1")
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			if tc.mode == "3" {
				mock.ExpectBegin()
				mock.ExpectQuery("SELECT OCTET_LENGTH").WillReturnRows(
					sqlmock.NewRows([]string{"attr_size", "payload_size", "source_size"}).
						AddRow(bodyTrialFieldLimit+1, 2, bodyTrialFieldLimit+2048))
				mock.ExpectRollback()
			}
			store := blockedSpanStore{db: db}
			store.selectRows = func(_ string, args []any) telemetrystore.Rows {
				columns := []cmock.ColumnType{{Name: "trace_id", Type: "String"}, {Name: "span_id", Type: "String"}}
				var rows [][]any
				if tc.mode == "4" {
					columns = append(columns, cmock.ColumnType{Name: "body_route", Type: "String"})
					if slices.Contains(args, any("oversized")) {
						rows = [][]any{{"oversized", "span", "reject"}}
					} else if slices.Contains(args, any("ordinary")) {
						rows = [][]any{{"ordinary", "span", "direct"}}
					}
				} else if slices.Contains(args, any("ordinary")) {
					rows = [][]any{{"ordinary", "span"}}
				}
				return telemetrystore.AdaptClickHouseRows(telemetrystore.WrapRows(cmock.NewRows(columns, rows)), nil)
			}
			cfg := telemetrystore.NewConfigFactory().New().(telemetrystore.Config)
			cfg.Provider = "oceanbase"
			cfg.OceanBase.TablePrefix = "test"
			h := NewHandler(NewModule(instrumentationtest.New().ToProviderSettings(), store, nil, cfg)).(*handler)
			request := func(trace string) *http.Request {
				t.Helper()
				body, err := json.Marshal(nativeBatchRequest{SpaceID: "space", TraceID: trace, SpanIDs: []string{"span"}, From: 1, To: 2,
					Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: "agent"}}})
				require.NoError(t, err)
				req := httptest.NewRequest(http.MethodPost, "/api/v1/ai-vision/spans/batch?media_view=1", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				return req.WithContext(authtypes.NewContextWithClaims(t.Context(), authtypes.Claims{OrgID: "2dbfa818-a812-4595-b438-8093afeb4921"}))
			}

			require.Empty(t, traceQuerySlots)
			held := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
			require.True(t, h.admitTrace(t.Context(), held, &pointReads))
			defer held.release()
			slow := &blockedSpanHeader{ResponseRecorder: httptest.NewRecorder(), entered: make(chan int, 1), resume: make(chan struct{})}
			func() {
				req := request("oversized")
				done := make(chan struct{})
				go func() { defer close(done); h.SpanBatch(slow, req) }()
				defer func() { close(slow.resume); <-done }()
				select {
				case code := <-slow.entered:
					require.Equal(t, http.StatusRequestEntityTooLarge, code)
				case <-done:
					t.Fatal("oversized handler returned without writing a status")
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for oversized response")
				}
				require.Len(t, traceQuerySlots, tc.occupied)
				out := httptest.NewRecorder()
				h.SpanBatch(out, request("ordinary"))
				require.Equal(t, tc.ordinaryStatus, out.Code)
				if out.Code == http.StatusOK {
					var result struct{ Data nativeSpanBatchResponse }
					require.NoError(t, json.Unmarshal(out.Body.Bytes(), &result))
					require.Len(t, result.Data.Spans, 1)
					require.Equal(t, "ordinary", result.Data.Spans[0]["trace_id"])
					require.Equal(t, "span", result.Data.Spans[0]["span_id"])
				} else {
					require.Equal(t, "1", out.Header().Get("Retry-After"))
				}
				require.Len(t, traceQuerySlots, tc.occupied)
			}()
			require.Equal(t, http.StatusRequestEntityTooLarge, slow.Code)
			require.Contains(t, slow.Body.String(), errSpanBodyLimit.Error())
			require.Len(t, traceQuerySlots, 1)
			held.release()
			require.Empty(t, traceQuerySlots)
			require.Empty(t, pointReads.pending)
			require.Empty(t, smallTraceWrites)
			require.Zero(t, h.backend.bodyReads.active.Load())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
