package ingest

import (
	"database/sql/driver"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// Force a uniqueness violation in the second fact INSERT, after two raw
// batches, one fact batch, and the version claims have already run.
func TestOceanBaseW1BatchRollbackAndReplay(t *testing.T) {
	t.Setenv(retryEnv, "true")
	t.Setenv(receiptPackEnv, "true")
	db, router, cfg := w1IntegrationRouter(t, true)
	prefix := cfg.TablePrefix
	facts := tableName(prefix, w1SpanTable)
	_, err := db.Exec("ALTER TABLE " + facts + " ADD UNIQUE KEY w1_batch_fault (timestamp)")
	require.NoError(t, err)

	batch := w1LargeResourceFixture(1, 66, false)
	spans := batch.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	for i := range spans.Len() {
		spans.At(i).SetStartTimestamp(pcommon.Timestamp(1001 + min(i, 64)))
	}
	w1Fixture("C").ResourceSpans().At(0).CopyTo(batch.ResourceSpans().AppendEmpty())
	response := requestW1Fixture(t, router, batch, false)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.Equal(t, "1", response.Header().Get("Retry-After"))
	require.NotContains(t, response.Body.String(), "w1_batch_fault")

	receipts := func(n int) {
		t.Helper()
		hashes, err := ReadTraceReceipts(t.Context(), db, prefix, 1, 128)
		require.NoError(t, err)
		require.Len(t, hashes, n)
	}
	countA := func(table string, n int) {
		t.Helper()
		var count int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+tableName(prefix, table)+" WHERE trace_id=?", w1TestTraceID('A')).Scan(&count))
		require.Equal(t, n, count)
	}
	for _, table := range []string{"traces", w1SpanTable, w1TraceTable, "trace_sources"} {
		countA(table, 0)
	}
	receipts(1)
	other := readW1Snapshot(t, db, prefix, 'C')
	require.EqualValues(t, 1, other.revision)

	_, err = db.Exec("ALTER TABLE " + facts + " DROP INDEX w1_batch_fault")
	require.NoError(t, err)
	require.Zero(t, postW1Fixture(t, router, batch, false).PartialSuccess().RejectedSpans())
	receipts(67)
	before := readW1Snapshot(t, db, prefix, 'A')
	require.EqualValues(t, 66, before.spans)
	require.EqualValues(t, 1, before.revision)
	require.EqualValues(t, 1001, before.minTime)
	require.EqualValues(t, 1065, before.maxTime)

	// The prior version of a corrected Span must not win on a late replay.
	correction := w1LargeResourceFixture(66, 68, false)
	correction.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName("corrected")
	require.Zero(t, postW1Fixture(t, router, correction, false).PartialSuccess().RejectedSpans())
	require.Zero(t, postW1Fixture(t, router, batch, false).PartialSuccess().RejectedSpans())
	receipts(70)
	after := readW1Snapshot(t, db, prefix, 'A')
	require.EqualValues(t, 68, after.spans)
	require.EqualValues(t, 2, after.revision)
	require.EqualValues(t, 1000, after.minTime)
	require.Equal(t, other, readW1Snapshot(t, db, prefix, 'C'))
	countA("traces", 68)
	countA(w1SpanTable, 68)
	var changed, revision, total int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+spansTable(prefix)+" WHERE trace_id=? AND span_name='corrected'", w1TestTraceID('A')).Scan(&changed))
	require.Equal(t, 1, changed)
	require.NoError(t, db.QueryRow("SELECT source_revision FROM "+tableName(prefix, "trace_sources")+" WHERE trace_id=?", w1TestTraceID('A')).Scan(&revision))
	require.Equal(t, 2, revision)
	require.NoError(t, db.QueryRow("SELECT SUM(normalized_bytes) FROM "+facts+" WHERE trace_id=?", w1TestTraceID('A')).Scan(&total))
	require.EqualValues(t, after.bytes, total)
}

func fixtureBatchSpans(n int) [][]any {
	var rows [][]any
	for i := 0; i < n; i++ {
		r := make([]any, 31)
		r[0], r[1], r[2], r[3], r[4] = "org", "space", "120", "abc", fmt.Sprintf("%016x", i+1)
		rows = append(rows, r)
	}
	return rows
}

func TestLegacySpanInsertBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sizes []int
		huge  bool
	}{{"256", []int{64, 64, 64, 64}, false}, {"oversized", []int{1, 1, 1}, true}} {
		t.Run(tc.name, func(t *testing.T) {
			db, m, e := sqlmock.New()
			require.NoError(t, e)
			defer db.Close()
			m.ExpectBegin()
			tx, e := db.Begin()
			require.NoError(t, e)
			n := 0
			for _, v := range tc.sizes {
				n += v
			}
			rs := fixtureBatchSpans(n)
			if tc.huge {
				rs[1][25] = strings.Repeat("x", 1<<20)
			}
			i := 0
			for _, v := range tc.sizes {
				args := make([]driver.Value, 0, v*31)
				for _, row := range rs[i : i+v] {
					for _, field := range row {
						args = append(args, field)
					}
				}
				m.ExpectExec("INSERT INTO test_traces.*ON DUPLICATE KEY UPDATE").WithArgs(args...).WillReturnResult(sqlmock.NewResult(0, int64(v)))
				i += v
			}
			require.NoError(t, insertSpanChunks(t.Context(), tx, "test_traces", rs))
			m.ExpectRollback()
			require.NoError(t, tx.Rollback())
			require.NoError(t, m.ExpectationsWereMet())
			t.Log("legacy statements rows per chunk", tc.sizes)
		})
	}
}

func TestTraceSourcesBatchedByScope(t *testing.T) {
	db, m, e := sqlmock.New()
	require.NoError(t, e)
	defer db.Close()
	m.ExpectBegin()
	tx, e := db.Begin()
	require.NoError(t, e)
	var rows [][]any
	for i := 201; i > 0; i-- {
		rows = append(rows, []any{"org", "space", "1", fmt.Sprintf("%032x", i)})
	}
	rows = append(rows, rows[0], []any{"org", "space2", "1", "xyz"})
	keys := traceSourceKeys(rows)
	require.Len(t, keys, 202)
	for _, rg := range [][2]int{{0, 200}, {200, 202}} {
		var args []driver.Value
		for i := rg[0]; i < rg[1]; i++ {
			if i == 201 {
				args = append(args, "org", "space2", "xyz")
			} else {
				args = append(args, "org", "space", fmt.Sprintf("%032x", i+1))
			}
		}
		m.ExpectExec("INSERT INTO .*trace_sources.*ON DUPLICATE KEY UPDATE").WithArgs(args...).WillReturnResult(sqlmock.NewResult(0, 0))
	}
	require.NoError(t, lockTraceSources(t.Context(), tx, "test", keys))
	ep := &endpoint{tracesTable: "test_traces", cfg: Config{TablePrefix: "test"}}
	for _, rg := range [][2]int{{0, 200}, {200, 201}, {201, 202}} {
		args := []driver.Value{"org", keys[rg[0]].SpaceID}
		for i := rg[0]; i < rg[1]; i++ {
			args = append(args, keys[i].TraceID)
		}
		m.ExpectExec("INSERT INTO .*trace_sources.*ON DUPLICATE KEY UPDATE").WithArgs(args...).WillReturnResult(sqlmock.NewResult(0, 0))
	}
	require.NoError(t, ep.dirtyTraceSources(t.Context(), tx, rows))
	m.ExpectRollback()
	require.NoError(t, tx.Rollback())
	require.NoError(t, m.ExpectationsWereMet())
	t.Log("203 input rows over 2 spaces: sorted distinct placeholders 200+2, dirty 200+1+1")
}

func TestW1BatchedRawAndFactInserts(t *testing.T) {
	// Each fixture contributes 30 bytes to the raw key/timestamp and 110
	// bytes to the facts including its digest and numeric argument budget.
	const fullPair = 1<<20 - 2*(30+110)
	for _, tc := range []struct {
		name    string
		sizes   []int // -1 represents an exact replacement
		payload int
	}{
		{"256 new", []int{64, 64, 64, 64}, 0},
		{"exact byte limit", []int{2}, fullPair},
		{"combined limit", []int{1, 1}, fullPair + 1},
		{"one larger row", []int{1, 1, 1}, 1 << 20},
		{"ordered replacements", []int{2, -1, -1, 3, -1}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			ep := &endpoint{tracesTable: "test_traces", cfg: Config{TablePrefix: "test"}}
			group := &w1TraceGroup{key: traceSourceKey{"org", "space", "abc"}}
			count := 0
			for _, size := range tc.sizes {
				count += max(size, 1)
			}
			state := w1TraceState{spans: uint64(count), emptyProven: true}
			var rows []w1ChunkRow
			for i, values := range fixtureBatchSpans(count) {
				for j := 5; j < len(values); j++ {
					values[j] = ""
				}
				if i == 1 {
					values[25] = strings.Repeat("x", tc.payload)
				}
				item := &w1SpanCandidate{id: values[4].(string), signature: fmt.Sprintf("%064x", i+1)}
				rows = append(rows, w1ChunkRow{candidate: item, values: values, stored: uint64(120 + i)})
				state.bytes += uint64(120 + i)
			}
			offset := 0
			for _, size := range tc.sizes {
				if size < 0 {
					rows[offset].replace = true
					state.revision = 1
					state.emptyProven = false
					mock.ExpectExec("UPDATE test_traces SET .*BINARY span_id").WillReturnResult(sqlmock.NewResult(0, 1))
					mock.ExpectExec("UPDATE .*test_span_ingest_w1.* SET timestamp=").WillReturnResult(sqlmock.NewResult(0, 1))
					offset++
					continue
				}
				var raw, facts []driver.Value
				for _, row := range rows[offset : offset+size] {
					for _, v := range row.values {
						raw = append(raw, v)
					}
					facts = append(facts, "org", "space", "abc", row.values[4], "120", int64(row.stored), row.candidate.signature)
				}
				tuples := func(width int) string {
					tuple := "(?" + strings.Repeat(",?", width-1) + ")"
					return regexp.QuoteMeta(" VALUES "+tuple+strings.Repeat(","+tuple, size-1)) + "$"
				}
				mock.ExpectExec("INSERT INTO test_traces.*" + tuples(31)).WithArgs(raw...).WillReturnResult(sqlmock.NewResult(0, int64(size)))
				mock.ExpectExec("INSERT INTO .*test_span_ingest_w1.*" + tuples(7)).WithArgs(facts...).WillReturnResult(sqlmock.NewResult(0, int64(size)))
				offset += size
			}
			if state.revision > 0 {
				mock.ExpectQuery("SELECT MIN.*MAX.*test_span_ingest_w1").WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow(120, 120))
				mock.ExpectExec("UPDATE .*test_trace_ingest_w1.*AND write_revision=").WithArgs(120, 120, state.bytes, state.spans, 0, 0, "org", "space", "abc", 1).WillReturnResult(sqlmock.NewResult(0, 1))
			} else {
				mock.ExpectExec("INSERT INTO .*test_trace_ingest_w1").WithArgs("org", "space", "abc", 120, 120, state.bytes, state.spans, 0, "", "", "").WillReturnResult(sqlmock.NewResult(0, 1))
			}
			mock.ExpectCommit()
			require.NoError(t, ep.storeW1Rows(t.Context(), tx, group, state, rows, false, 0))
			require.NoError(t, tx.Commit())
			require.NoError(t, mock.ExpectationsWereMet())
			t.Log("W1 paired raw/fact insert sizes (-1 exact replacement)", tc.sizes)
		})
	}
}
