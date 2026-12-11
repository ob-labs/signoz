package aivision

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/require"
)

type traceRecoveryFailureWriter struct {
	*httptest.ResponseRecorder
	calls  int
	failAt int
	fail   error
	cancel context.CancelFunc
}

func (w *traceRecoveryFailureWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.calls == w.failAt {
		return 0, w.fail
	}
	n, err := w.ResponseRecorder.Write(p)
	if w.calls == 1 && w.cancel != nil {
		w.cancel()
		// Allow database/sql's request-cancellation watcher to close the rows.
		time.Sleep(30 * time.Millisecond)
	}
	return n, err
}

func TestTraceRecoveryFailureCannotCompleteOrLeakSlot(t *testing.T) {
	for _, scenario := range []string{"count-mismatch", "row-error", "write-error", "writer-canceled", "request-canceled", "record-budget-after-first-span", "record-budget-before-first-span"} {
		t.Run(scenario, func(t *testing.T) {
			require.Empty(t, traceQuerySlots)
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			h := &handler{backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}, cfg: config{Enabled: true, MaxQueryRange: time.Hour, QueryTimeout: time.Second}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			request := httptest.NewRequest(http.MethodGet, strings.Replace(sessionRecoveryTestURL, "sessions/recovery", "recovery", 1), nil)
			request = request.WithContext(authtypes.NewContextWithClaims(ctx, authtypes.Claims{OrgID: valuer.GenerateUUID().StringValue()}))
			recorder := httptest.NewRecorder()
			w := &traceRecoveryFailureWriter{ResponseRecorder: recorder}
			count := 2
			rows := windowSpanRows()
			addRow := func(sid, attrs string) {
				rows.AddRow("abc", sid, `{"aivision.agent.id":"agent"}`, attrs, `[]`, `[]`, `{}`, "100000001", "100000002", 0)
			}
			if scenario != "record-budget-before-first-span" {
				addRow("one", `{"gen_ai.input.messages":"first"}`)
			}
			switch scenario {
			case "count-mismatch":
				count = 3
				addRow("two", `{}`)
			case "row-error":
				addRow("two", `{}`)
				rows.RowError(1, errors.New("injected row failure"))
			case "write-error", "writer-canceled":
				addRow("two", `{}`)
				w.failAt, w.fail = 2, io.ErrClosedPipe
				if scenario == "writer-canceled" {
					w.fail = context.Canceled
				}
			case "request-canceled":
				addRow("two", `{}`)
				w.cancel = cancel
			case "record-budget-after-first-span", "record-budget-before-first-span":
				// Legal raw JSON below 16 MiB expands above the encoded-record cap.
				addRow("two", `{"gen_ai.input.messages":"`+strings.Repeat("<", 3<<20)+`"}`)
				if scenario == "record-budget-before-first-span" {
					count = 1
				}
			}
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT COUNT").WillReturnRows(sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(1, count, 4<<20, 3<<20))
			mock.ExpectQuery("SELECT trace_id,").WillReturnRows(rows)
			mock.ExpectRollback()
			h.ReadModel(w, request)
			require.NotContains(t, recorder.Body.String(), `"kind":"complete"`)
			require.Empty(t, traceQuerySlots, "admission must release after failure")
			if scenario == "record-budget-after-first-span" {
				lines := strings.Split(strings.TrimSuffix(recorder.Body.String(), "\n"), "\n")
				require.Len(t, lines, 2)
				require.JSONEq(t, strings.TrimSpace(sessionRecoveryCapacityError), lines[1])
			} else if scenario == "record-budget-before-first-span" {
				require.Equal(t, http.StatusRequestEntityTooLarge, recorder.Code)
			}
			require.Eventually(t, func() bool { return mock.ExpectationsWereMet() == nil }, time.Second, time.Millisecond)
		})
	}
}

func TestTraceRecoverySlowClientDeadlineReleasesAdmission(t *testing.T) {
	require.Empty(t, traceQuerySlots)
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	h := &handler{backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}, cfg: config{Enabled: true, MaxQueryRange: time.Hour, QueryTimeout: time.Second}}
	rows := windowSpanRows().AddRow("abc", "one", `{"aivision.agent.id":"agent"}`, `{"gen_ai.input.messages":"`+strings.Repeat("x", 12<<20)+`"}`, `[]`, `[]`, `{}`, "100000001", "100000002", 0)
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT COUNT").WillReturnRows(sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(1, 1, 13<<20, 13<<20))
	mock.ExpectQuery("SELECT trace_id,").WillReturnRows(rows)
	mock.ExpectRollback()
	finished := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: valuer.GenerateUUID().StringValue()}))
		h.ReadModel(w, r)
	}))
	defer server.Close()
	response, err := server.Client().Get(server.URL + strings.Replace(sessionRecoveryTestURL, "sessions/recovery", "recovery", 1))
	require.NoError(t, err)
	defer response.Body.Close()
	// Deliberately leave the body unread so the 12 MiB Write blocks on TCP.
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("slow client retained the handler beyond its write deadline")
	}
	require.Empty(t, traceQuerySlots)
	require.Eventually(t, func() bool { return mock.ExpectationsWereMet() == nil }, time.Second, time.Millisecond)
}
