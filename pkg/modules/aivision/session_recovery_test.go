package aivision

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

const sessionRecoveryTestURL = "/api/v1/ai-vision/traces/read-model/sessions/recovery?from=100&to=200&space_id=space&user=owner&agent_product=product&agent_uuid=agent"

func TestSessionRecoveryReturnsWholeTracesWithVerifiedScope(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	h := &handler{backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}, cfg: config{MaxQueryRange: time.Hour}}
	request := httptest.NewRequest(http.MethodGet, sessionRecoveryTestURL, nil)
	w := httptest.NewRecorder()
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT COUNT\\(DISTINCT BINARY trace_id\\)").
		WithArgs("org", "org", "space", "space", "owner", "owner", "product", "product", int64(100000000), int64(200000000)).
		WillReturnRows(sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(2, 3, 9000, 3000))
	rows := addWindowSpan(windowSpanRows(), "abc").AddRow("abc", "child", `{"aivision.agent.id":"agent"}`, `{"langfuse.session.id":"alias"}`, `[]`, `[]`, `{"attributes":{"input.value":"正文"}}`, "100000001", "100000002", 0)
	mock.ExpectQuery("SELECT trace_id,.*BINARY user_id=BINARY.*ORDER BY BINARY trace_id,timestamp,BINARY span_id").
		WithArgs("org", "org", "space", "space", "owner", "owner", "product", "product", int64(100000000), int64(200000000)).
		WillReturnRows(addWindowSpan(rows, "def"))
	mock.ExpectCommit()

	h.serveSessionRecovery(context.Background(), w, request, "org")

	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "application/x-ndjson", w.Header().Get("Content-Type"))
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	frames := strings.Split(strings.TrimSuffix(w.Body.String(), "\n"), "\n")
	require.Len(t, frames, 3)
	var got struct {
		Kind    string `json:"kind"`
		TraceID string `json:"traceId"`
		Spans   []struct {
			Attributes map[string]json.RawMessage `json:"attributes"`
		} `json:"spans"`
	}
	require.NoError(t, json.Unmarshal([]byte(frames[0]), &got))
	require.Equal(t, "trace", got.Kind)
	require.Equal(t, "abc", got.TraceID)
	require.Len(t, got.Spans, 2)
	require.Equal(t, "9007199254740993", string(got.Spans[0].Attributes["count"]))
	require.Equal(t, `"alias"`, string(got.Spans[1].Attributes["langfuse.session.id"]))
	require.Equal(t, `"正文"`, string(got.Spans[1].Attributes["input.value"]))
	require.Contains(t, frames[1], `"traceId":"def"`)
	require.JSONEq(t, `{"kind":"complete","contract":"native-session-recovery-v1","from":100,"to":200,"space_id":"space","user":"owner","agent_product":"product","agent_uuid":"agent","traceCount":2,"spanCount":3}`, frames[2])
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSessionRecoveryPreflightRejectsSourceBudget(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	h := &handler{backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}, cfg: config{MaxQueryRange: time.Hour}}
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT COUNT").WillReturnRows(sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).
		AddRow(traceWindowTraceLimit+1, traceWindowTraceLimit+1, 9000, 3000))
	mock.ExpectRollback()
	w := httptest.NewRecorder()
	h.serveSessionRecovery(context.Background(), w, httptest.NewRequest(http.MethodGet, sessionRecoveryTestURL, nil), "org")
	require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
	require.NotContains(t, w.Body.String(), `"kind":"complete"`)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSessionRecoveryNoCompletionAfterSnapshotChangesOrWriteBudget(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spans int
		limit int
	}{
		{name: "incomplete snapshot", spans: 3, limit: sessionRecoveryWireLimit},
		{name: "response budget exhausted after first Trace", spans: 2, limit: 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT COUNT").WillReturnRows(sqlmock.NewRows([]string{"traces", "spans", "bytes", "max_bytes"}).AddRow(2, tc.spans, 9000, 3000))
			mock.ExpectQuery("SELECT trace_id,").WillReturnRows(addWindowSpan(addWindowSpan(windowSpanRows(), "abc"), "def"))
			mock.ExpectRollback()
			w := httptest.NewRecorder()
			response := &sessionRecoveryResponse{w: w, remaining: tc.limit}
			err = store.streamSessionRecovery(context.Background(), "org", windowTestParams(), response.write)
			require.Error(t, err)
			require.Contains(t, w.Body.String(), `"traceId":"abc"`)
			require.NotContains(t, w.Body.String(), `"kind":"complete"`)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestSessionRecoveryRequiresExactNamedScopeAndExplicitTime(t *testing.T) {
	h := &handler{cfg: config{MaxQueryRange: time.Hour}}
	valid := httptest.NewRequest(http.MethodGet, strings.Replace(sessionRecoveryTestURL, "user=owner", "user=%20Owner%20", 1), nil)
	p, err := h.sessionRecoveryParams(valid)
	require.NoError(t, err)
	require.Equal(t, " Owner ", p.User)
	validID := strings.Repeat("😀", sessionRecoveryIDBytes/4)
	query := url.Values{"session_id": []string{" second ", validID}}
	p, err = h.sessionRecoveryParams(httptest.NewRequest(http.MethodGet, sessionRecoveryTestURL+"&"+query.Encode(), nil))
	require.NoError(t, err)
	require.Equal(t, []string{" second ", validID}, p.SessionIDs)
	for _, suffix := range []string{"&user=another", "&raw=true", "&projection_context=sha", "&session_id=seen&session_id=seen", "&session_id=", "&session_id=%ff", "&session_id=" + url.QueryEscape(validID+"a"), strings.Repeat("&session_id=a", sessionRecoveryIDLimit+1)} {
		_, err = h.sessionRecoveryParams(httptest.NewRequest(http.MethodGet, sessionRecoveryTestURL+suffix, nil))
		require.Error(t, err)
	}
	_, err = h.sessionRecoveryParams(httptest.NewRequest(http.MethodGet, strings.Replace(sessionRecoveryTestURL, "from=100&", "", 1), nil))
	require.Error(t, err)
	_, err = h.sessionRecoveryParams(httptest.NewRequest(http.MethodGet, strings.ReplaceAll(sessionRecoveryTestURL, "from=100&to=200", "from=9223372036854&to=9223372036856"), nil))
	require.Error(t, err)
}

func TestSessionRecoveryQueryMatchesAliasSupersetWithinOriginalScope(t *testing.T) {
	const scope = "org_id=? AND BINARY space_id=BINARY ? AND timestamp>=? AND timestamp<?"
	args := []any{"org", "space", 100, 200}
	selected, values := sessionRecoverySelection("traces", scope, args, []string{"One", "two "})
	require.Contains(t, selected, scope+" AND BINARY trace_id IN (SELECT BINARY trace_id FROM traces WHERE "+scope+" AND (")
	require.Contains(t, selected, "BINARY session_id IN (BINARY ?,BINARY ?)")
	legacyAttributes := "JSON_EXTRACT(" + nativeSpanPayloadObjectSQL("payload") + ", '$.attributes')"
	for _, key := range []string{"gen_ai.conversation.id", "langfuse.session.id", "session.id"} {
		require.Contains(t, selected, `BINARY JSON_UNQUOTE(JSON_EXTRACT(attributes, '$."`+key+`"')) IN (BINARY ?,BINARY ?)`)
		require.Contains(t, selected, `BINARY JSON_UNQUOTE(JSON_EXTRACT(`+legacyAttributes+`, '$."`+key+`"')) IN (BINARY ?,BINARY ?)`)
	}
	require.Equal(t, append(append([]any{}, args...), args...), values[:8])
	for i := 8; i < len(values); i += 2 {
		require.Equal(t, []any{"One", "two "}, values[i:i+2])
	}
	require.Len(t, values, 8+7*2)
}
