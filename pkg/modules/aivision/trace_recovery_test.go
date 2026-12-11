package aivision

import (
	"context"
	"encoding/json"
	"fmt"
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

func TestTraceRecoveryStreamsLargeTraceAsBoundedSpans(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	h := &handler{backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}, cfg: config{Enabled: true, MaxQueryRange: time.Hour, QueryTimeout: time.Minute}}
	org := valuer.GenerateUUID().StringValue()
	request := httptest.NewRequest(http.MethodGet, strings.Replace(sessionRecoveryTestURL, "sessions/recovery", "recovery", 1), nil)
	request = request.WithContext(authtypes.NewContextWithClaims(context.Background(), authtypes.Claims{OrgID: org}))
	w := httptest.NewRecorder()
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT COUNT").WillReturnRows(sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(1, 360, 360*70*1024, 70*1024))
	rows := windowSpanRows()
	attrs, err := json.Marshal(map[string]any{"gen_ai.input.messages": strings.Repeat("x", 70*1024)})
	require.NoError(t, err)
	for i := 0; i < 360; i++ {
		rows.AddRow("large", fmt.Sprintf("span-%04d", i), `{"aivision.agent.id":"agent"}`, string(attrs), `[]`, `[]`, `{}`, "100000001", "100000002", 0)
	}
	mock.ExpectQuery("SELECT trace_id,.*ORDER BY BINARY trace_id,timestamp,BINARY span_id").WillReturnRows(rows)
	mock.ExpectCommit()
	h.ReadModel(w, request)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String()[:min(w.Body.Len(), 1000)])
	require.Equal(t, "application/x-ndjson", w.Header().Get("Content-Type"))
	frames := strings.Split(strings.TrimSuffix(w.Body.String(), "\n"), "\n")
	require.Len(t, frames, 361)
	for i, line := range frames[:360] {
		require.Less(t, len(line), 80*1024)
		var frame map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &frame))
		require.Equal(t, "span", frame["kind"])
		require.Equal(t, "large", frame["traceId"])
		span := frame["span"].(map[string]any)
		require.Equal(t, fmt.Sprintf("span-%04d", i), span["span_id"])
		require.Equal(t, strings.Repeat("x", 70*1024), span["attributes"].(map[string]any)["gen_ai.input.messages"])
	}
	require.Contains(t, frames[360], `"contract":"native-trace-recovery-v1"`)
	require.Contains(t, frames[360], `"spanCount":360`)
	require.Contains(t, frames[360], `"traceCount":1`)
	require.NoError(t, mock.ExpectationsWereMet())
}
