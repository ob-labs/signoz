package ingest

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

func holdW1Bulk(t *testing.T) *w1Admission {
	t.Helper()
	req := httptest.NewRequest("POST", "/v1/traces", nil)
	req.ContentLength = w1SmallLimit + 1
	lease := &w1Admission{}
	require.True(t, lease.acquire(req))
	t.Cleanup(lease.release)
	require.True(t, BodyWriteActive())
	return lease
}

func TestOceanBaseW1BulkIsolation(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL", "1")
	t.Setenv(retryEnv, "true")
	t.Setenv(receiptPackEnv, "true")
	db, router, cfg := w1IntegrationRouter(t, true)
	// Hold one bulk slot and one small slot, as if two writers were parked
	// on different database locks. Another small delivery must still commit.
	bulk := holdW1Bulk(t)
	require.True(t, acquireW1Admission(t.Context()))
	defer func() { <-w1Admissions }()
	input := w1Fixture("AB")
	busy := requestW1Fixture(t, router, input, true)
	require.Equal(t, http.StatusTooManyRequests, busy.Code)
	require.Equal(t, "1", busy.Header().Get("Retry-After"))
	hashes, err := ReadTraceReceipts(t.Context(), db, cfg.TablePrefix, 1, 128)
	require.NoError(t, err)
	require.Empty(t, hashes)
	require.Zero(t, postW1Fixture(t, router, w1Fixture("A"), false).PartialSuccess().RejectedSpans())
	first := readW1Snapshot(t, db, cfg.TablePrefix, 'A')
	require.EqualValues(t, 1, first.revision)
	bulk.release()
	// Retrying the original delivery must preserve A and write B exactly once.
	require.Zero(t, postW1Fixture(t, router, input, true).PartialSuccess().RejectedSpans())
	require.Equal(t, first, readW1Snapshot(t, db, cfg.TablePrefix, 'A'))
	require.EqualValues(t, 1, readW1Snapshot(t, db, cfg.TablePrefix, 'B').revision)
	hashes, err = ReadTraceReceipts(t.Context(), db, cfg.TablePrefix, 1, 128)
	require.NoError(t, err)
	require.Len(t, hashes, 2)
}

func TestW1SmallDeliveriesReachStorageDespiteBulkPressure(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL", "1")
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	ep := endpoint{cfg: Config{OrgID: "org", InternalKey: "test-key"}, db: db, logger: testLogger()}
	bulk := holdW1Bulk(t)
	require.True(t, acquireW1Admission(t.Context()))
	defer func() { <-w1Admissions }()
	for _, isJSON := range []bool{true, false} {
		media := w1Fixture("M")
		media.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().PutStr("input.value", "data:image/png;base64,!!")
		evidence := w1Fixture("E")
		evidence.ResourceSpans().At(0).Resource().Attributes().PutBool(traceDeletionEvidencePublisher, true)
		largeRow := w1Fixture("L")
		largeRow.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().PutStr("expanded", strings.Repeat("x", 40000))
		for _, input := range []ptrace.Traces{w1Fixture("AA"), w1Fixture("AB"), media, evidence, largeRow} {
			res := requestW1Fixture(t, http.HandlerFunc(ep.handleW1Traces), input, isJSON)
			require.Equal(t, http.StatusTooManyRequests, res.Code, res.Body.String())
			require.Equal(t, "1", res.Header().Get("Retry-After"))
		}
		// Reach BeginTx and fail there, proving that bulk pressure did not
		// throttle an ordinary request, even with the other small slot busy.
		mock.ExpectBegin().WillReturnError(errors.New("fixture database busy"))
		res := requestW1Fixture(t, http.HandlerFunc(ep.handleW1Traces), w1Fixture("N"), isJSON)
		require.Equal(t, http.StatusServiceUnavailable, res.Code)
		require.NoError(t, mock.ExpectationsWereMet())
	}
	bulk.release()
	require.Empty(t, w1BulkAdmissions)
}

func TestW1UntrustedLengthCannotOccupySmallSlotForBulkTransfer(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL", "1")
	bulk := holdW1Bulk(t)
	ep := endpoint{cfg: Config{OrgID: "org", InternalKey: "test-key"}, logger: testLogger()}
	wire := bytes.Repeat([]byte{1}, w1SmallLimit+2)
	for _, n := range []int64{-1, 1, w1SmallLimit, w1SmallLimit + 2} {
		body := &w1CountedBody{Reader: bytes.NewReader(wire)}
		req := httptest.NewRequest("POST", "/v1/traces", body)
		req.ContentLength = n
		req.Header.Set(internalKeyHeader, "test-key")
		reply := httptest.NewRecorder()
		ep.handleW1Traces(reply, req)
		require.Equal(t, http.StatusTooManyRequests, reply.Code)
		if n > w1SmallLimit {
			require.Zero(t, body.readBytes)
		} else {
			require.Equal(t, w1SmallLimit+1, body.readBytes)
			require.Equal(t, "close", reply.Header().Get("Connection"))
		}
		require.Empty(t, w1Admissions)
	}
	bulk.release()
	require.False(t, BodyWriteActive())
	for _, sz := range []int{w1SmallLimit, w1SmallLimit + 2} {
		req := httptest.NewRequest("POST", "/v1/traces", bytes.NewReader(wire[:sz]))
		req.ContentLength = -1
		var lease w1Admission
		require.True(t, lease.acquire(req))
		t.Cleanup(lease.release)
		data, err := lease.read(httptest.NewRecorder(), req, w1EnvelopeByteLimit)
		require.NoError(t, err)
		require.Equal(t, wire[:sz], data)
		require.Equal(t, sz > w1SmallLimit, lease.slots == w1BulkAdmissions)
		require.True(t, BodyWriteActive())
		lease.release()
		require.False(t, BodyWriteActive())
	}
}

// Slow chunked uploads must neither reserve normal writes nor bypass their limit.
func TestW1SlowUnknownBodiesLeaveOrdinarySlotsFree(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL", "1")
	for range 2 {
		r, w := io.Pipe()
		t.Cleanup(func() { w.Close(); r.Close() })
		req := httptest.NewRequest("POST", "/v1/traces", r)
		require.EqualValues(t, -1, req.ContentLength)
		var a w1Admission
		require.True(t, a.acquire(req))
		t.Cleanup(a.release)
		done := make(chan error, 1)
		go func() { _, err := a.read(httptest.NewRecorder(), req, w1EnvelopeByteLimit); done <- err }()
		_, err := w.Write([]byte{1})
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, w.Close())
			require.NoError(t, <-done)
			require.True(t, a.ready())
			require.True(t, a.slots == w1Admissions)
		})
	}
	require.Len(t, w1UnknownBodies, 2)
	for range 2 {
		lease := new(w1Admission)
		require.True(t, lease.acquire(httptest.NewRequest("POST", "/v1/traces", strings.NewReader("small"))))
		t.Cleanup(lease.release)
	}
	require.Len(t, w1Admissions, 2)
	require.Empty(t, w1BulkAdmissions)
}

func TestW1ChunkedSmallCannotBypassNormalBudget(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL", "1")
	for range cap(w1Admissions) {
		require.True(t, acquireW1Admission(t.Context()))
		defer func() { <-w1Admissions }()
	}
	req := httptest.NewRequest("POST", "/v1/traces", strings.NewReader("small"))
	req.ContentLength = -1
	var a w1Admission
	require.True(t, a.acquire(req))
	defer a.release()
	require.False(t, a.ready())
	require.Empty(t, w1UnknownBodies)
	require.Empty(t, w1BulkAdmissions)
}
