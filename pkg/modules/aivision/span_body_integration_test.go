package aivision

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/SigNoz/signoz/pkg/telemetrystore/oceanbasetelemetrystore"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/stretchr/testify/require"
)

// The explicit option and frozen input hash are both required. The legacy
// source never receives writes or retroactive proof of deletion ownership.
func TestOceanBaseSpanBodyTrial(t *testing.T) {
	dir, dsn := os.Getenv("AIV_BODY_REPLAY_DIR"), os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dir == "" || dsn == "" || os.Getenv("AIV_BODY_SERVICE_TEST") != "1" {
		t.Skip("isolated frozen replay only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	data, err := os.ReadFile(filepath.Join(dir, "s7-fields.json"))
	require.NoError(t, err)
	require.Equal(t, "f06006614dcf7829b9885168487f912a8b09227f36304915189db7dcfee261a0", fmt.Sprintf("%x", sha256.Sum256(data)))
	var f struct {
		Scope  ingest.BodySpan
		Tables struct {
			Traces [][]any `json:"trace_ingest_w1"`
			Spans  [][]any `json:"span_ingest_w1"`
		}
	}
	require.NoError(t, json.Unmarshal(data, &f))
	big := f.Scope
	big.Prefix, big.Trace, big.Span = "frozen8", "88888888888888888888888888888888", "0000000000000001"
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	var spans int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM frozen8_traces WHERE org_id=? AND space_id=?", big.Org, big.Space).Scan(&spans))
	require.Equal(t, 278, spans)
	t.Setenv("AIVISION_TRACE_DELETION_EPOCH", "body-trial-"+bodyTrialNonce())
	_, err = ingest.PrepareBodyTrial(ctx, db, big, false)
	require.ErrorIs(t, err, ingest.ErrBodyUnavailable)
	t.Log("legacy frozen8 publication refused before any fixture writes")

	// Both handlers use the same disposable copy, including its row SCNs.
	// Keep unrelated projection initialization out of this body-only test.
	t.Setenv("SIGNOZ_AIVISION_PROJECTION_MAINTENANCE_ENABLED", "false")
	big.Prefix = managedBodyTrialCopy(t, ctx, db, big, f.Tables.Traces, f.Tables.Spans)
	small := big
	small.Trace = "11111111111111111111111111111111"
	cfg := telemetrystore.NewConfigFactory().New().(telemetrystore.Config)
	cfg.Provider = "oceanbase"
	cfg.OceanBase.DSN = dsn
	cfg.OceanBase.TablePrefix = big.Prefix
	settings := instrumentationtest.New().ToProviderSettings()
	backend, err := oceanbasetelemetrystore.New(ctx, settings, cfg)
	require.NoError(t, err)
	defer backend.(interface{ Close() error }).Close()
	makeHandler := func(flag string) *handler {
		t.Setenv("SIGNOZ_AIVISION_TRACE_BODY_TRIAL", flag)
		return NewHandler(NewModule(settings, backend, nil, cfg)).(*handler)
	}
	before, after := makeHandler("0"), makeHandler("1")
	require.Nil(t, before.backend.bodyReads)
	require.NotNil(t, after.backend.bodyReads)
	params := func(s ingest.BodySpan) nativeListParams {
		return nativeListParams{SpaceID: s.Space, TraceID: s.Trace, SpanIDs: []string{s.Span}, AgentProduct: s.Product, User: s.User, From: 1797078050000, To: 1797078060000, Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: s.Agent}}}
	}
	request := func(s ingest.BodySpan) *http.Request {
		t.Helper()
		p := params(s)
		payload, err := json.Marshal(nativeBatchRequest{SpaceID: p.SpaceID, TraceID: p.TraceID, SpanIDs: p.SpanIDs, From: p.From, To: p.To, User: p.User, AgentProduct: p.AgentProduct, Filters: p.Filters})
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ai-vision/spans/batch?media_view=1", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req = req.WithContext(authtypes.NewContextWithClaims(ctx, authtypes.Claims{OrgID: s.Org}))
		return req
	}
	read := func(h *handler, s ingest.BodySpan) (*httptest.ResponseRecorder, int64) {
		req := request(s)
		out := httptest.NewRecorder()
		start := time.Now()
		h.SpanBatch(out, req)
		return out, time.Since(start).Microseconds()
	}
	// Compare the complete serialized Span including source_row_revision.
	// Map ordering is irrelevant. Never log bodies on an assertion failure.
	type observation struct {
		Size   int
		Digest [32]byte
	}
	fingerprint := func(out *httptest.ResponseRecorder) observation {
		t.Helper()
		require.Equal(t, 200, out.Code)
		decoder := json.NewDecoder(bytes.NewReader(out.Body.Bytes()))
		decoder.UseNumber()
		var response struct{ Data nativeSpanBatchResponse }
		require.NoError(t, decoder.Decode(&response))
		require.Equal(t, 1, len(response.Data.Spans))
		row := response.Data.Spans[0]
		require.NotEmpty(t, row["source_row_revision"])
		raw, err := json.Marshal(row)
		require.NoError(t, err)
		return observation{len(raw), sha256.Sum256(raw)}
	}
	route := func(s ingest.BodySpan, expected string) {
		t.Helper()
		var l bodyLease
		defer l.release()
		result, err := after.backend.readSpanBatch(ctx, s.Org, params(s), &l)
		require.NoError(t, err)
		require.Equal(t, 1, len(result.Spans))
		require.Equal(t, expected, l.path)
	}
	slow, dt := read(before, big)
	target := fingerprint(slow)
	require.Greater(t, target.Size, 12<<20)
	smallOut, _ := read(before, small)
	ordinary := fingerprint(smallOut)
	miss, missTime := read(after, big)
	require.Equal(t, target, fingerprint(miss))
	route(big, "fallback")
	route(small, "direct")
	require.NoError(t, ingest.CreateBodyTrial(ctx, db, big.Prefix))
	building := time.Now()
	require.NoError(t, ingest.PublishBodyTrial(ctx, db, big))
	prepared := time.Since(building).Microseconds()
	hit, first := read(after, big)
	require.Equal(t, target, fingerprint(hit))
	route(big, "blocks")
	t.Logf("first_us raw=%d miss=%d build=%d blocks=%d canonical_span_bytes=%d", dt, missTime, prepared, first, target.Size)
	bad := big
	bad.Agent = "foreign"
	denied, _ := read(after, bad)
	require.Equal(t, http.StatusOK, denied.Code)
	require.Less(t, denied.Body.Len(), 512)
	var empty struct{ Data nativeSpanBatchResponse }
	require.NoError(t, json.Unmarshal(denied.Body.Bytes(), &empty))
	require.NotNil(t, empty.Data.Spans)
	require.Empty(t, empty.Data.Spans)
	// Alternating order. Parsing and checking the envelope happens after timing.
	timings := map[string][]int64{}
	for n := 0; n < 12; n++ {
		for j := 0; j < 2; j++ {
			h, key := before, "off"
			if (n+j)%2 == 1 {
				h, key = after, "on"
			}
			for i, id := range []ingest.BodySpan{small, big} {
				out, micros := read(h, id)
				want, name := ordinary, "ordinary-"
				if i == 1 {
					want, name = target, "large-"
				}
				require.Equal(t, want, fingerprint(out))
				timings[name+key] = append(timings[name+key], micros)
			}
		}
	}
	// Profile the actual read, media and encoder functions separately from
	// the HTTP timings above. No profiling clocks are used for those samples.
	if os.Getenv("AIV_BODY_PROFILE") == "1" {
		for round := 0; round < 12; round++ {
			for j := 0; j < 2; j++ {
				h, key := before, "off"
				if (round+j)%2 == 1 {
					h, key = after, "on"
				}
				out := httptest.NewRecorder()
				var phases ingest.BodyReadTimings
				lease := bodyLease{measure: &phases}
				p := params(big)
				begin := time.Now()
				res, err := h.backend.readSpanBatch(ctx, big.Org, p, &lease)
				atRead := time.Now()
				if err == nil {
					err = h.backend.enrichTraceMedia(ctx, big.Org, res.Spans)
				}
				atMedia := time.Now()
				if err == nil {
					writeJSON(out, http.StatusOK, res)
				}
				atEnd := time.Now()
				lease.release()
				require.NoError(t, err)
				require.Equal(t, target, fingerprint(out))
				if key == "on" {
					require.Equal(t, "blocks", lease.path)
					require.Positive(t, phases.Blocks)
				}
				record, err := json.Marshal(map[string]any{
					"mode": key, "round": round, "read": atRead.Sub(begin).Microseconds(),
					"media": atMedia.Sub(atRead).Microseconds(), "encode_copy": atEnd.Sub(atMedia).Microseconds(),
					"scope": phases.Scope.Microseconds(), "source": phases.Source.Microseconds(),
					"hash_sql": phases.Hash.Microseconds(), "views": phases.Views.Microseconds(),
					"blocks": phases.Blocks.Microseconds(), "extract": phases.Extract.Microseconds(),
				})
				require.NoError(t, err)
				t.Logf("PROFILE_US %s", record)
			}
		}
	}
	// Both slow outputs must keep their body leases, without occupying
	// either shared query slot. A third large read cannot bypass the cap.
	func() {
		for i := 0; i < 2; i++ {
			finish := pauseSpanOutput(t, after, request(big))
			defer func() { require.Equal(t, target, fingerprint(finish())) }()
		}
		require.EqualValues(t, 2, after.backend.bodyReads.active.Load())
		require.Empty(t, traceQuerySlots)
		third, blocked := read(after, big)
		require.Equal(t, http.StatusTooManyRequests, third.Code)
		require.Equal(t, "1", third.Header().Get("Retry-After"))
		sibling, elapsed := read(after, small)
		require.Equal(t, ordinary, fingerprint(sibling))
		t.Logf("TWO_BLOCKS large=429 reject_us=%d ordinary=200 ordinary_us=%d", blocked, elapsed)
		// Confirm that a separate write completes while both clients are
		// blocked. Report overlap only when the publication spans the read.
		other := big
		other.Span = "0000000000000003"
		done := make(chan struct{})
		var writeErr error
		var duration time.Duration
		go func() {
			defer close(done)
			start := time.Now()
			writeErr = ingest.PublishBodyTrial(ctx, db, other)
			duration = time.Since(start)
		}()
		defer func() { <-done }()
		require.Eventually(t, ingest.BodyWriteActive, 3*time.Second, time.Millisecond)
		neighbor, us := read(after, small)
		stillWriting := ingest.BodyWriteActive()
		require.Equal(t, ordinary, fingerprint(neighbor))
		<-done
		require.NoError(t, writeErr)
		require.EqualValues(t, 2, after.backend.bodyReads.active.Load())
		t.Logf("TWO_WRITER ordinary=200 ordinary_us=%d writer_window_us=%d active_at_read_end=%t", us, duration.Microseconds(), stillWriting)
	}()
	require.Zero(t, after.backend.bodyReads.active.Load())
	require.Empty(t, traceQuerySlots)
	// Reproduce a slow client while a second publication is queued for a
	// real writer connection. Hold both boundaries explicitly, without sleeps
	// or synthetic pressure flags. Readers use the separate application pool.
	gate := after.backend.bodyReads
	func() {
		pause := make(chan struct{})
		started := make(chan struct{})
		sent := make(chan struct{})
		slowClient := &pausedBodyResponse{ResponseRecorder: httptest.NewRecorder(), writing: started, resume: pause, ctx: ctx}
		req := request(big)
		go func() { defer close(sent); after.SpanBatch(slowClient, req) }()
		defer func() { close(pause); <-sent }()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		require.EqualValues(t, 1, gate.active.Load())
		db.SetMaxOpenConns(1)
		reserved, e := db.Conn(ctx)
		require.NoError(t, e)
		published := make(chan error, 1)
		other := big
		other.Span = "0000000000000002"
		go func() { published <- ingest.PublishBodyTrial(ctx, db, other) }()
		defer func() {
			require.NoError(t, reserved.Close())
			require.NoError(t, <-published)
		}()
		require.Eventually(t, func() bool { return ingest.BodyWriteActive() && db.Stats().WaitCount > 0 }, 3*time.Second, time.Millisecond)
		retry, rejected := read(after, big)
		require.Equal(t, http.StatusTooManyRequests, retry.Code)
		require.Equal(t, "1", retry.Header().Get("Retry-After"))
		neighbor, adjacent := read(after, small)
		require.Equal(t, ordinary, fingerprint(neighbor))
		t.Logf("slow client and queued writer: second large=429 retry_after_s=1 reject_us=%d ordinary=200 ordinary_us=%d", rejected, adjacent)
	}()
	require.False(t, ingest.BodyWriteActive())
	require.Zero(t, gate.active.Load())
	resumed, _ := read(after, big)
	require.Equal(t, target, fingerprint(resumed))
	// Detach the first chunk. Its authorized source must NOT mask corruption.
	_, err = db.ExecContext(ctx, "DELETE FROM "+big.Prefix+"_trace_body_blocks WHERE ordinal=0")
	require.NoError(t, err)
	refused, _ := read(after, big)
	require.Equal(t, http.StatusNotFound, refused.Code)
	require.Less(t, refused.Body.Len(), 512)
	neighbor, _ := read(after, small)
	require.Equal(t, ordinary, fingerprint(neighbor))
	require.Zero(t, gate.active.Load())
	t.Log("verified fallback, selected pair, wrong-agent exclusion, retry admission and corrupt-block isolation")
	res, err := json.Marshal(timings)
	require.NoError(t, err)
	t.Logf("SERVICE_US %s", res)
}

func bodyTrialNonce() string {
	var bytes [16]byte
	_, _ = rand.Read(bytes[:])
	return hex.EncodeToString(bytes[:])
}

// Only the pinned synthetic corpus may be copied. Register fresh ownership in
// this private test fixture to simulate a coordinated writer. Never backfill
// the legacy provenance or transfer an existing source ID into a new epoch.
func managedBodyTrialCopy(t *testing.T, ctx context.Context, db *sql.DB, s ingest.BodySpan, traces, spans [][]any) string {
	t.Helper()
	require.Len(t, traces, 10)
	require.Len(t, spans, 278)
	prefix := "bodytrial_" + bodyTrialNonce()[:20]
	guard, nonce := prefix+"_owner", bodyTrialNonce()
	var schema string
	var count int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema))
	require.NotEmpty(t, schema)
	const inventory = "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND LEFT(TABLE_NAME,?)=?"
	require.NoError(t, db.QueryRowContext(ctx, inventory, len(prefix)+1, prefix+"_").Scan(&count))
	require.Zero(t, count)
	_, err := db.ExecContext(ctx, "CREATE TABLE "+guard+" (nonce VARBINARY(32) PRIMARY KEY)")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO "+guard+" (nonce) VALUES (?)", nonce)
	require.NoError(t, err)
	sources := []string{"traces", "trace_ingest_w1", "span_ingest_w1", "trace_delete_ownership", "trace_delete_agents", "trace_delete_markers"}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		// Never enumerate a wildcard for deletion. Check this run's database
		// and nonce first, then remove only the fixed set of fixture tables.
		var owned int
		require.NoError(t, db.QueryRowContext(cleanup, "SELECT COUNT(*) FROM "+guard+" WHERE DATABASE()=? AND nonce=?", schema, nonce).Scan(&owned))
		require.Equal(t, 1, owned)
		for _, name := range append(sources, "logs", "trace_body_blocks", "trace_body_views", "projection_maintenance", "owner") {
			_, err := db.ExecContext(cleanup, "DROP TABLE IF EXISTS "+prefix+"_"+name)
			require.NoError(t, err)
		}
		require.NoError(t, db.QueryRowContext(cleanup, inventory, len(prefix)+1, prefix+"_").Scan(&owned))
		require.Zero(t, owned)
	})
	for _, name := range sources {
		_, err := db.ExecContext(ctx, "CREATE TABLE "+prefix+"_"+name+" LIKE frozen8_"+name)
		require.NoError(t, err)
	}
	// The frozen body-only corpus has no Pilot events. The common status
	// projection still resolves its log columns on both read paths.
	_, err = db.ExecContext(ctx, "CREATE TABLE "+prefix+"_logs (org_id VARCHAR(255),space_id VARCHAR(255),trace_id VARCHAR(32),span_id VARCHAR(16),user_id VARCHAR(255),agent_product VARCHAR(255),session_id VARCHAR(255),resource_attributes LONGTEXT,"+ingest.LogQueryAttributesColumn+" LONGTEXT)")
	require.NoError(t, err)
	insert := func(want int64, statement string, args ...any) {
		t.Helper()
		result, err := db.ExecContext(ctx, "INSERT INTO "+prefix+"_"+statement, args...)
		require.NoError(t, err)
		n, err := result.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, want, n)
	}
	insert(1, "trace_delete_agents SELECT * FROM frozen8_trace_delete_agents WHERE org_id=? AND space_id=? AND agent_id=? AND gate_request=''", s.Org, s.Space, s.Agent)
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM frozen8_trace_delete_markers WHERE org_id=? AND space_id=?", s.Org, s.Space).Scan(&count))
	require.Zero(t, count)
	const key = " WHERE org_id=? AND space_id=? AND trace_id=? AND BINARY org_id=BINARY ? AND BINARY space_id=BINARY ? AND BINARY trace_id=BINARY ?"
	for _, row := range traces {
		id := row[2].(string)
		insert(1, "trace_ingest_w1 SELECT * FROM frozen8_trace_ingest_w1"+key+" AND agent_uuid=? AND user_id=? AND agent_product=?", s.Org, s.Space, id, s.Org, s.Space, id, s.Agent, s.User, s.Product)
		insert(int64(row[7].(float64)), "span_ingest_w1 SELECT * FROM frozen8_span_ingest_w1"+key, s.Org, s.Space, id, s.Org, s.Space, id)
		provenance, err := json.Marshal(map[string]any{
			"source_id": bodyTrialNonce(), "epoch": os.Getenv("AIVISION_TRACE_DELETION_EPOCH"),
			"native": true, "owners": []string{s.Agent},
		})
		require.NoError(t, err)
		insert(1, "trace_delete_ownership (org_id,space_id,trace_id,provenance) VALUES (?,?,?,?)", s.Org, s.Space, id, string(provenance))
	}
	// Skip generated columns and bound each INSERT SELECT to one known Span.
	const fields = "org_id,space_id,timestamp,trace_id,span_id,parent_span_id,trace_state,flags,span_name,span_kind,service_name," +
		"start_time_unix_nano,end_time_unix_nano,duration_nano,status_code,status_message,resource_schema_url,scope_schema_url," +
		"scope_name,scope_version,scope_attributes,resource_attributes,attributes,events,links,payload,run_id,session_id,user_id,agent_product,agent_name"
	for _, row := range spans {
		id, span := row[2], row[3]
		insert(1, "traces ("+fields+") SELECT "+fields+" FROM frozen8_traces"+key+" AND span_id=? AND BINARY span_id=BINARY ? AND BINARY user_id=BINARY ? AND BINARY agent_product=BINARY ?",
			s.Org, s.Space, id, s.Org, s.Space, id, span, span, s.User, s.Product)
	}
	t.Log("isolated synthetic copy with fresh test ownership: 10 Traces, 278 Spans")
	return prefix
}

// The native handler writes the full JSON response once after encoding.
type pausedBodyResponse struct {
	*httptest.ResponseRecorder
	ctx             context.Context
	writing, resume chan struct{}
}

func (w *pausedBodyResponse) Write(data []byte) (int, error) {
	close(w.writing)
	select {
	case <-w.resume:
		return w.ResponseRecorder.Write(data)
	case <-w.ctx.Done():
		return 0, w.ctx.Err()
	}
}

// Block at the first response write, after the real JSON encoder has
// finished. Always join the handler, even when an assertion fails.
func pauseSpanOutput(t *testing.T, h *handler, req *http.Request) func() *httptest.ResponseRecorder {
	t.Helper()
	ctx, cancel := context.WithTimeout(req.Context(), 90*time.Second)
	start, resume, sent := make(chan struct{}), make(chan struct{}), make(chan struct{})
	out := &pausedBodyResponse{ResponseRecorder: httptest.NewRecorder(), writing: start, resume: resume, ctx: ctx}
	go func() { defer close(sent); h.SpanBatch(out, req.WithContext(ctx)) }()
	select {
	case <-start:
		return func() *httptest.ResponseRecorder { close(resume); <-sent; cancel(); return out.ResponseRecorder }
	case <-sent:
		cancel()
		t.Fatal("handler returned without writing")
	case <-ctx.Done():
		cancel()
		<-sent
		t.Fatal(ctx.Err())
	}
	return nil
}
