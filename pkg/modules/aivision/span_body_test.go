package aivision

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestBodyReadAdmission(t *testing.T) {
	var writing bool
	gate := bodyAdmission{writing: func() bool { return writing }}
	var first, second, third bodyLease
	require.True(t, gate.try(&first))
	require.True(t, gate.try(&second))
	require.False(t, gate.try(&third))
	writing = true
	second.release()
	require.False(t, gate.try(&third))
	first.release()
	require.True(t, gate.try(&third))
	writing = false
	require.True(t, gate.try(&first))
	third.release()
	first.release()
	require.Zero(t, gate.active.Load())
}

func TestBodyTrialScope(t *testing.T) {
	p := nativeListParams{SpaceID: "s", TraceID: "t", SpanIDs: []string{"p"}}
	require.Empty(t, scopedSpanAgent(p))
	p.Filters = []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "IN", Value: "a"}}
	require.Empty(t, scopedSpanAgent(p))
	p.Filters[0].Op = "="
	require.Equal(t, "a", scopedSpanAgent(p))
	p.SpanIDs = append(p.SpanIDs, "q")
	require.Empty(t, scopedSpanAgent(p))
	t.Setenv("SIGNOZ_AIVISION_TRACE_BODY_TRIAL", "")
	require.Nil(t, configuredBodyAdmission(&sql.DB{}))
	t.Setenv("SIGNOZ_AIVISION_TRACE_BODY_TRIAL", "1")
	require.Nil(t, configuredBodyAdmission(nil))
	require.False(t, configuredBodyAdmission(&sql.DB{}).dated)
	t.Setenv("SIGNOZ_AIVISION_TRACE_BODY_TRIAL", "dated")
	require.True(t, configuredBodyAdmission(&sql.DB{}).dated)
	require.Nil(t, configuredBodyAdmission(nil))
	t.Setenv("SIGNOZ_AIVISION_TRACE_BODY_TRIAL", "date")
	require.Nil(t, configuredBodyAdmission(&sql.DB{}))
}

func TestBodyTrialRejectsBeforeLoading(t *testing.T) {
	// No metadata transfer, original-body retry or second query on a refusal.
	for _, busy := range []bool{true, false} {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		gate := &bodyAdmission{writing: func() bool { return true }}
		store := oceanBaseStore{db: db, bodyReads: gate}
		var active, refused bodyLease
		require.True(t, gate.try(&active))
		size := bodyTrialThreshold
		if !busy {
			size = bodyTrialFieldLimit + 1
		}
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT OCTET_LENGTH.*FROM .*WHERE 1=1").WillReturnRows(sqlmock.NewRows([]string{"a", "p", "sum"}).AddRow(size, size, 2*size))
		mock.ExpectRollback()
		_, err = store.readScopedSpan(context.Background(), "org", "agent", nativeListParams{TraceID: "t", SpanIDs: []string{"p"}}, "1=1", nil, &refused)
		rr := httptest.NewRecorder()
		(&handler{}).writeBackendError(rr, err)
		if busy {
			require.Equal(t, http.StatusTooManyRequests, rr.Code)
			require.Equal(t, "1", rr.Header().Get("Retry-After"))
		} else {
			require.Equal(t, http.StatusRequestEntityTooLarge, rr.Code)
		}
		require.Nil(t, refused.gate)
		require.NoError(t, mock.ExpectationsWereMet())
		active.release()
		db.Close()
	}
}

func TestLargeSpanResponseReleasesExactlyOneQuerySlot(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		r := httptest.NewRecorder()
		require.True(t, acquireTraceQuery(r))
		w := spanQueryResponse{ResponseWriter: r}
		if explicit {
			w.WriteHeader(http.StatusOK)
		}
		_, err := w.Write([]byte("part 1"))
		require.NoError(t, err)
		require.Empty(t, traceQuerySlots)
		require.True(t, acquireTraceQuery(r))
		_, err = w.Write([]byte("part 2"))
		require.NoError(t, err)
		w.release()
		require.Len(t, traceQuerySlots, 1)
		releaseTraceQuery()
		require.Equal(t, "part 1part 2", r.Body.String())
	}
}
