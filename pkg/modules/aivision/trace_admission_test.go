package aivision

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/stretchr/testify/require"
)

func TestTraceAdmissionOptInAndPageClasses(t *testing.T) {
	const flag = "SIGNOZ_AIVISION_TRACE_ADMISSION_TRIAL"
	module := &Module{store: &oceanBaseStore{db: &sql.DB{}}}
	t.Setenv(flag, "")
	baseline := NewHandler(module).(*handler)
	require.False(t, baseline.trialAdmission)
	t.Setenv(flag, "1")
	require.True(t, NewHandler(module).(*handler).trialAdmission)
	require.False(t, NewHandler(&Module{store: &oceanBaseStore{}}).(*handler).trialAdmission)

	// A disabled handler still admits two reads of the same class.
	for i := 0; i < 2; i++ {
		slot := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
		require.True(t, baseline.admitTrace(t.Context(), slot, &literalReads))
		defer slot.release()
	}
	require.Empty(t, literalReads.active)
	require.Same(t, &interactiveReads, pageClass(nativeListParams{MetadataOnly: true, Keyword: "tool", SearchType: "name"}))
	require.Same(t, &bulkReads, pageClass(nativeListParams{}))
	for _, p := range []nativeListParams{
		{MetadataOnly: true, InputKeyword: "test"},
		{MetadataOnly: true, Keyword: "test", SearchType: "input"},
		{MetadataOnly: true, Keyword: "test", SearchType: "output"},
		{Keyword: "test", SearchType: "output"},
	} {
		require.Same(t, &literalReads, pageClass(p))
	}
}

func TestTraceAdmissionClassAndGlobalLimits(t *testing.T) {
	h := &handler{trialAdmission: true}
	for _, class := range []*traceClass{&literalReads, &bulkReads} {
		func() {
			first := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
			require.True(t, h.admitTrace(t.Context(), first, class))
			defer first.release()
			blocked := httptest.NewRecorder()
			require.False(t, h.admitTrace(t.Context(), &spanQueryResponse{ResponseWriter: blocked}, class))
			require.Equal(t, http.StatusTooManyRequests, blocked.Code)
			require.Equal(t, "1", blocked.Header().Get("Retry-After"))
			require.Empty(t, class.pending)
			require.Len(t, class.active, 1)
			// Class pressure must not consume the spare global permit.
			next := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
			require.True(t, h.admitTrace(t.Context(), next, &interactiveReads))
			defer next.release()
			require.False(t, acquireTraceQuery(httptest.NewRecorder()))
		}()
		require.Empty(t, traceQuerySlots)
		require.Empty(t, class.active)
	}
}

func TestTraceAdmissionPendingAndCancellation(t *testing.T) {
	// A full queue refuses new arrivals even with global capacity available.
	class := traceClass{pending: make(chan struct{}, 1), active: make(chan struct{}, 1)}
	class.pending <- struct{}{}
	require.False(t, class.acquire(t.Context(), false, false))
	<-class.pending
	stopped, stop := context.WithCancel(t.Context())
	stop()
	require.False(t, class.acquire(stopped, false, false))

	// Cancel a waiter that already acquired its class but is waiting on
	// an unrelated global query. The existing jobs must retain both permits.
	for i := 0; i < 2; i++ {
		require.True(t, acquireTraceQuery(httptest.NewRecorder()))
		defer releaseTraceQuery()
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan bool, 1)
	go func() { done <- class.acquire(ctx, false, false) }()
	require.Eventually(t, func() bool { return len(class.active) == 1 && len(class.pending) == 1 }, time.Second, time.Millisecond)
	cancel()
	require.False(t, <-done)
	require.Empty(t, class.pending)
	require.Empty(t, class.active)
	require.Len(t, traceQuerySlots, 2)
}

type admissionProbe struct {
	*httptest.ResponseRecorder
	inspect func()
	fault   string
}

func (p *admissionProbe) WriteHeader(code int) {
	p.inspect()
	if p.fault == "panic" {
		panic("transport panic")
	}
	p.ResponseRecorder.WriteHeader(code)
}
func (p *admissionProbe) Write(b []byte) (int, error) {
	p.inspect()
	if p.fault == "disconnect" {
		return 0, io.ErrClosedPipe
	}
	return p.ResponseRecorder.Write(b)
}

func TestTraceAdmissionSerializedResponse(t *testing.T) {
	// Determine the actual render.Success envelope overhead. The payload alone
	// is below the threshold on both sides of the encoded response boundary.
	sample := httptest.NewRecorder()
	writeJSON(sample, http.StatusOK, "x")
	n := traceSmallResponseBytes - sample.Body.Len() + 1
	for _, tc := range []struct {
		name   string
		size   int
		detach bool
	}{
		{"exact limit", n, true},
		{"one over", n + 1, false},
		{"writers busy", 1, false},
		{"capacity error", 1, false},
		{"disconnect", 1, true},
		{"panic", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &handler{trialAdmission: true}
			require.Empty(t, smallTraceWrites)
			if tc.name == "writers busy" {
				for i := 0; i < cap(smallTraceWrites); i++ {
					smallTraceWrites <- struct{}{}
					defer func() { <-smallTraceWrites }()
				}
			}
			occupied := len(smallTraceWrites)
			checks := 0
			out := &admissionProbe{ResponseRecorder: httptest.NewRecorder(), fault: tc.name}
			out.inspect = func() {
				checks++
				if tc.detach {
					require.Empty(t, traceQuerySlots)
					require.Empty(t, literalReads.active)
					require.Len(t, smallTraceWrites, occupied+1)
				} else {
					require.Len(t, traceQuerySlots, 1)
					require.Len(t, literalReads.active, 1)
					require.Len(t, smallTraceWrites, occupied)
				}
			}
			send := func() {
				slot := spanQueryResponse{ResponseWriter: out}
				require.True(t, h.admitTrace(t.Context(), &slot, &literalReads))
				defer slot.release()
				writer := &smallTraceResponse{slot: &slot}
				if tc.name == "capacity error" {
					h.writeBackendError(writer, errSpanBodyLimit)
					return
				}
				writeJSON(writer, http.StatusOK, strings.Repeat("x", tc.size))
			}
			if tc.name == "panic" {
				require.PanicsWithValue(t, "transport panic", send)
			} else {
				send()
				require.Equal(t, 2, checks)
				if tc.name == "capacity error" {
					require.Equal(t, http.StatusRequestEntityTooLarge, out.Code)
					require.Empty(t, out.Header().Get("Retry-After"))
				} else {
					require.Equal(t, http.StatusOK, out.Code)
					if tc.name != "disconnect" {
						require.Equal(t, tc.size+sample.Body.Len()-1, out.Body.Len())
					}
				}
			}
			require.Empty(t, traceQuerySlots)
			require.Empty(t, literalReads.active)
			require.Len(t, smallTraceWrites, occupied)
		})
	}
}

func TestScheduledTraceAdmissionRequiresNativeOptIn(t *testing.T) {
	const key = "SIGNOZ_AIVISION_TRACE_ADMISSION_TRIAL"
	m := &Module{store: &oceanBaseStore{db: &sql.DB{}}}
	for _, mode := range []string{"", "1", "2", "true", "3", "4", "5"} {
		t.Setenv(key, mode)
		h := NewHandler(m).(*handler)
		require.Equal(t, mode == "1" || mode == "2" || mode == "3" || mode == "4", h.trialAdmission)
		require.Equal(t, mode == "2" || mode == "3" || mode == "4", h.scheduled)
		require.False(t, NewHandler(&Module{store: &oceanBaseStore{}}).(*handler).scheduled)
	}
}

func TestScheduledTraceHeavyHandoffAndCancellation(t *testing.T) {
	h := &handler{trialAdmission: true, scheduled: true}
	raw := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
	require.True(t, h.admitTrace(t.Context(), raw, &bulkReads))
	defer raw.release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	bg := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
	done := make(chan bool, 1)
	go func() { done <- h.admitTrace(ctx, bg, &projectionReads) }()
	require.Eventually(t, func() bool { return len(projectionReads.active) == 1 }, time.Second, time.Millisecond)
	point := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
	require.True(t, h.admitTrace(t.Context(), point, &pointReads))
	defer point.release()
	require.Len(t, traceQuerySlots, 2)
	cancel()
	require.False(t, <-done)
	require.Empty(t, projectionReads.active)
	require.Empty(t, projectionReads.pending)
	require.Len(t, traceQuerySlots, 2)
	// The raw handler is now serializing. Its response is still bounded,
	// yet the same projector can immediately claim the released capacity.
	raw.releaseQuery()
	require.True(t, h.admitTrace(t.Context(), bg, &projectionReads))
	defer bg.release()
	raw.releaseQuery()
	require.Len(t, bulkReads.active, 1)
	require.Len(t, heavyTraceReads, 1)
	require.Len(t, traceQuerySlots, 2)
	bg.release()
	raw.release()
	point.release()
	require.Empty(t, bulkReads.active)
	require.Empty(t, heavyTraceReads)
	require.Empty(t, traceQuerySlots)
}

func TestScheduledPointReadersKeepFourPending(t *testing.T) {
	h := &handler{trialAdmission: true, scheduled: true}
	for i := 0; i < 2; i++ {
		require.True(t, acquireTraceQuery(httptest.NewRecorder()))
	}
	done := make(chan bool, 4)
	for i := 0; i < 4; i++ {
		go func() {
			slot := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
			ok := h.admitTrace(t.Context(), slot, &pointReads)
			if ok {
				slot.release()
			}
			done <- ok
		}()
	}
	require.Eventually(t, func() bool { return len(pointReads.pending) == 4 }, 100*time.Millisecond, time.Millisecond)
	full := httptest.NewRecorder()
	require.False(t, h.admitTrace(t.Context(), &spanQueryResponse{ResponseWriter: full}, &pointReads))
	require.Equal(t, http.StatusTooManyRequests, full.Code)
	releaseTraceQuery()
	releaseTraceQuery()
	for i := 0; i < 4; i++ {
		require.True(t, <-done)
	}
	require.Empty(t, pointReads.pending)
	require.Empty(t, traceQuerySlots)
}

func TestScheduledProjectorRejectsBeforeSQL(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	h := &handler{trialAdmission: true, scheduled: true, backend: &oceanBaseStore{db: db}, cfg: config{Enabled: true, QueryTimeout: time.Second}}
	for _, tc := range []struct {
		method, path, body string
		class              *traceClass
	}{
		{"GET", "dirty?space_id=s&projection_context=" + strings.Repeat("a", 64), "", &projectionReads},
		{"GET", "batch-snapshot?space_id=s&trace_ids=%5B%22abc%22%5D", "", &projectionReads},
		{"POST", "batch-publish", `{"projections":[]}`, &projectionWrites},
		{"POST", "backfill", `{"space_id":"s","limit":1}`, &projectionWrites},
	} {
		func() {
			for i := 0; i < cap(tc.class.pending); i++ {
				tc.class.pending <- struct{}{}
				defer func() { <-tc.class.pending }()
			}
			req := httptest.NewRequest(tc.method, "/api/v1/ai-vision/traces/read-model/"+tc.path, strings.NewReader(tc.body))
			req = req.WithContext(authtypes.NewContextWithClaims(req.Context(), authtypes.Claims{OrgID: supplementTestOrg}))
			w := httptest.NewRecorder()
			h.ReadModel(w, req)
			require.Equal(t, http.StatusTooManyRequests, w.Code, tc.path)
			require.Equal(t, "1", w.Header().Get("Retry-After"))
			require.Empty(t, traceQuerySlots)
		}()
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestScheduledPublicationDoesNotBorrowReaders(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	for i := 0; i < 2; i++ {
		require.True(t, acquireTraceQuery(httptest.NewRecorder()))
		defer releaseTraceQuery()
	}
	h := &handler{trialAdmission: true, scheduled: true, backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}, cfg: config{Enabled: true, QueryTimeout: time.Second}}
	p := validProjection()
	p.UserID, p.AgentProduct = "owner", "product"
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT source_revision,user_id,agent_product,scope_valid").WithArgs(supplementTestOrg, p.SpaceID, p.TraceID).WillReturnRows(sqlmock.NewRows([]string{"revision", "user", "product", "valid"}).AddRow(2, "owner", "product", true))
	mock.ExpectCommit()
	body, err := json.Marshal(map[string]any{"projections": []traceProjection{p}})
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, "/api/v1/ai-vision/traces/read-model/batch-publish", bytes.NewReader(body))
	r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: supplementTestOrg}))
	w := &admissionProbe{ResponseRecorder: httptest.NewRecorder(), inspect: func() {
		require.Empty(t, projectionWrites.active)
		require.Len(t, traceQuerySlots, 2)
	}}
	h.ReadModel(w, r)
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), "source_revision_changed")
	require.NoError(t, mock.ExpectationsWereMet())
	require.Empty(t, projectionWrites.active)
	require.Empty(t, smallTraceWrites)
}

func TestScheduledRawWaitBehindProjector(t *testing.T) {
	h := &handler{trialAdmission: true, scheduled: true}
	bg := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
	require.True(t, h.admitTrace(t.Context(), bg, &projectionReads))
	defer bg.release()
	// The caller can always cancel sooner than either scheduling budget.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	require.False(t, h.admitTrace(ctx, &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}, &rawReads))
	require.Empty(t, bulkReads.active)
	require.Len(t, traceQuerySlots, 1)
	raw := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
	done := make(chan bool, 1)
	go func() { done <- h.admitTrace(t.Context(), raw, &rawReads) }()
	require.Eventually(t, func() bool { return len(bulkReads.active) == 1 }, time.Second, time.Millisecond)
	point := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
	require.True(t, h.admitTrace(t.Context(), point, &pointReads))
	defer point.release()
	select {
	case <-done:
		t.Fatal("raw request did not wait for the running projector")
	case <-time.After(traceAdmissionWait + 25*time.Millisecond):
	}
	bg.release()
	require.True(t, <-done)
	require.Len(t, traceQuerySlots, 2)
	raw.release()
	point.release()
	require.Empty(t, traceQuerySlots)
	require.Empty(t, heavyTraceReads)
}

func TestIsolatedProjectorHandoff(t *testing.T) {
	// A queued interactive request gets a turn before SQL. Even sustained
	// pressure cannot block the projector for the full admission budget.
	pointReads.pending <- struct{}{}
	defer func() { <-pointReads.pending }()
	for _, class := range []*traceClass{&projectionReads, &projectionWrites} {
		h := &handler{trialAdmission: true, scheduled: true, isolated: true}
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		slot := &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
		require.False(t, h.admitTrace(ctx, slot, class))
		cancel()
		require.Empty(t, class.active)
		require.Empty(t, class.pending)
		require.Empty(t, traceQuerySlots)
		require.Empty(t, heavyTraceReads)
		slot = &spanQueryResponse{ResponseWriter: httptest.NewRecorder()}
		require.True(t, h.admitTrace(t.Context(), slot, class))
		slot.release()
		require.Empty(t, class.active)
		require.Empty(t, traceQuerySlots)
	}
}
