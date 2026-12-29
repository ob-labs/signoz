package ingest

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
)

func TestReceiptPackActivation(t *testing.T) {
	for _, tc := range []struct {
		value                   string
		retry, enabled, invalid bool
	}{
		{"", false, false, false}, {"false", true, false, false}, {"true", true, true, false}, {"true", false, false, true}, {"on", true, false, true},
	} {
		t.Setenv(receiptPackEnv, tc.value)
		on, err := receiptPackEnabled(tc.retry)
		require.Equal(t, tc.invalid, err != nil)
		require.Equal(t, tc.enabled, on)
	}
}

func packedFixture(i int) string {
	var v [32]byte
	v[0] = 255
	v[1] = 211
	v[2] = 254
	binary.BigEndian.PutUint64(v[24:], uint64(i))
	return string(v[:])
}

func TestReceiptPackFullPath(t *testing.T) {
	root := packedFixture(0)[:1]
	pages := receiptPages{root: {}}
	dirty := map[string]bool{}
	const capacity = len(receiptBits) * receiptPageSize
	for i := capacity - 1; i >= 0; i-- {
		ok, err := pages.add(packedFixture(i), dirty)
		require.NoError(t, err)
		require.True(t, ok)
	}
	require.Len(t, pages, len(receiptBits))
	require.Len(t, dirty, len(pages))
	ok, err := pages.add(packedFixture(capacity), dirty)
	require.NoError(t, err)
	require.False(t, ok, "overflow must stay hot")
	for k, p := range pages {
		data := p.encode(1, k)
		require.Len(t, data, 4002)
		got, err := decodeReceiptPage(1, k, data)
		require.NoError(t, err)
		require.Equal(t, p, got)
		_, err = decodeReceiptPage(2, k, data)
		require.ErrorIs(t, err, errReceiptFormat)
		data[len(data)-1] ^= 1
		_, err = decodeReceiptPage(1, k, data)
		require.ErrorIs(t, err, errReceiptFormat)
	}
	for i := range capacity {
		ok, err := pages.contains(packedFixture(i))
		require.NoError(t, err)
		require.True(t, ok)
	}
	ok, err = pages.contains(packedFixture(capacity))
	require.NoError(t, err)
	require.False(t, ok)
	delete(pages, receiptPath(packedFixture(0))[2])
	_, err = pages.contains(packedFixture(0))
	require.ErrorIs(t, err, errReceiptFormat, "missing referenced page")
}

func TestReceiptPackAllPrefixes(t *testing.T) {
	pages := receiptPages{}
	for i := range 256 {
		pages[string([]byte{byte(i)})] = &receiptPage{}
	}
	dirty := map[string]bool{}
	hash := func(i int) string {
		d := sha256.Sum256([]byte(strconv.Itoa(i)))
		return string(d[:])
	}
	const n = 16380 * 4
	for i := range n {
		ok, err := pages.add(hash(i), dirty)
		if !ok || err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}
	for k, p := range pages {
		got, err := decodeReceiptPage(2, k, p.encode(2, k))
		require.NoError(t, err)
		pages[k] = got
	}
	for i := range 2 * n {
		ok, err := pages.contains(hash(i))
		if ok != (i < n) || err != nil {
			t.Fatalf("check %d: %v", i, err)
		}
	}
}

func TestReceiptPackRollbackAfterPageWrite(t *testing.T) {
	for _, truncated := range []bool{false, true} {
		t.Run(fmt.Sprintf("truncation=%t", truncated), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			k := packedFixture(1)
			page := (&receiptPage{}).encode(1, k[:1])
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT packed FROM").WillReturnRows(sqlmock.NewRows([]string{"packed"}).AddRow(page))
			mock.ExpectQuery("SELECT h.receipt_key,h.packed FROM").WillReturnRows(sqlmock.NewRows([]string{"receipt_key", "packed"}).AddRow([]byte(k), []byte{}))
			mock.ExpectQuery("SELECT receipt_key,packed FROM").WillReturnRows(sqlmock.NewRows([]string{"receipt_key", "packed"}).AddRow([]byte(k[:1]), page))
			mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 1))
			failed := errors.New("injected failure")
			stored := (&receiptPage{suffixes: []string{k[1:]}}).encode(1, k[:1])
			if truncated {
				stored = stored[:len(stored)-1]
			}
			mock.ExpectQuery("SELECT receipt_key,packed FROM").WillReturnRows(sqlmock.NewRows([]string{"receipt_key", "packed"}).AddRow([]byte(k[:1]), stored))
			if !truncated {
				mock.ExpectExec("DELETE FROM").WillReturnError(failed)
			} else {
				failed = errReceiptFormat
			}
			mock.ExpectRollback()
			n, err := PackTraceReceipts(t.Context(), db, "sample", 1, k[0])
			require.ErrorIs(t, err, failed)
			require.Zero(t, n)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOceanBaseReceiptPack(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		dsn = os.Getenv("SIGNOZ_TEST_SEEKDB_DSN")
	}
	if dsn == "" {
		t.Skip("set dedicated engine test DSN")
	}
	t.Setenv(retryEnv, "true")
	t.Setenv(receiptPackEnv, "true")
	for _, w1 := range []bool{false, true} {
		t.Run(fmt.Sprintf("w1=%t", w1), func(t *testing.T) {
			t.Setenv("SIGNOZ_AIVISION_TRACE_W1_ENABLED", strconv.FormatBool(w1))
			f := newScopedDeletionFixture(t, dsn, false, "org")
			ctx := t.Context()
			read := func(signal int) []string {
				h, err := ReadTraceReceipts(ctx, f.db, f.prefix, signal, 64)
				require.NoError(t, err)
				return h
			}
			post := func(name string) {
				tr := w1Fixture("A")
				tr.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName(name)
				require.Equal(t, 200, f.postOTLP("/v1/traces", tr).Code)
				data := plog.NewLogs()
				r := data.ResourceLogs().AppendEmpty()
				tr.ResourceSpans().At(0).Resource().CopyTo(r.Resource())
				rec := r.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
				rec.Attributes().PutStr("log.record.uid", "uid")
				rec.Body().SetStr(name)
				require.Equal(t, 200, f.postOTLP("/v1/logs", data).Code)
			}
			require.Empty(t, read(1))
			post("old")
			old := read(1)
			require.Len(t, old, 1)
			hash, err := hex.DecodeString(old[0])
			require.NoError(t, err)
			post("new")
			before := map[int][]string{1: read(1), 2: read(2)}
			for signal, keys := range before {
				require.Len(t, keys, 2)
				moved := 0
				if signal == 1 {
					// Competing packers must not open a gap for the old version.
					start := make(chan struct{})
					type result struct {
						n   int
						err error
					}
					done := make(chan result, 2)
					for range 2 {
						go func() {
							<-start
							n, err := PackTraceReceipts(ctx, f.db, f.prefix, signal, hash[0])
							done <- result{n, err}
						}()
					}
					tr := w1Fixture("A")
					tr.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName("old")
					close(start)
					status := f.postOTLP("/v1/traces", tr).Code
					for range 2 {
						r := <-done
						if !retryableStorageError(r.err) {
							require.NoError(t, r.err)
						}
						moved += r.n
					}
					require.Contains(t, []int{200, 503}, status)
				}
				for _, h := range keys {
					hash, err := hex.DecodeString(h)
					require.NoError(t, err)
					n, err := PackTraceReceipts(ctx, f.db, f.prefix, signal, hash[0])
					require.NoError(t, err)
					moved += n
				}
				require.Equal(t, 2, moved)
				_, err := ReadTraceReceipts(ctx, f.db, f.prefix, signal, 1)
				require.Error(t, err)
			}
			require.NoError(t, configureReceipts(ctx, f.db, f.prefix, true, true))
			for _, retry := range []bool{false, true} {
				require.ErrorIs(t, configureReceipts(ctx, f.db, f.prefix, retry, false), errReceiptFormat)
			}
			// A corrupt page must not turn a recoverable outage into a
			// permanent OTLP rejection or allow a stale overwrite.
			table := tableName(f.prefix, retryTable)
			var page []byte
			require.NoError(t, f.db.QueryRow("SELECT packed FROM "+table+" WHERE signal_type=1 AND receipt_key=?", hash[:1]).Scan(&page))
			setPage := func(data []byte) {
				_, err := f.db.Exec("UPDATE "+table+" SET packed=? WHERE signal_type=1 AND receipt_key=?", data, hash[:1])
				require.NoError(t, err)
			}
			setPage(page[:len(page)-1])
			stale := w1Fixture("A")
			stale.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName("old")
			response := f.postOTLP("/v1/traces", stale)
			require.Equal(t, 503, response.Code)
			require.Equal(t, "1", response.Header().Get("Retry-After"))
			setPage(page)
			post("old")
			for signal, keys := range before {
				require.Equal(t, keys, read(signal))
			}
			for table, col := range map[string]string{"logs": "body_text", "traces": "span_name", "trace_sources": "source_revision"} {
				var got string
				require.NoError(t, f.db.QueryRow("SELECT "+col+" FROM "+tableName(f.prefix, table)).Scan(&got))
				if table == "trace_sources" {
					require.Equal(t, "2", got)
				} else {
					require.Equal(t, "new", got)
				}
			}
		})
	}
}

func TestReceiptPackIncompatibleWriterModes(t *testing.T) {
	for _, tc := range []struct {
		name            string
		v2, retry, pack bool
	}{
		{"no_automatic_conversion", false, true, true},
		{"disable_packing", true, true, false},
		{"disable_both", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			columns := sqlmock.NewRows([]string{"COLUMN_NAME", "DATA_TYPE", "width", "nullable"}).AddRow("signal_type", "tinyint", 0, "NO")
			if tc.v2 {
				columns.AddRow("receipt_key", "varbinary", 32, "NO").AddRow("packed", "varbinary", 4002, "NO")
			} else {
				columns.AddRow("version_hash", "binary", 32, "NO")
			}
			mock.ExpectQuery("FROM information_schema.COLUMNS").WillReturnRows(columns)
			mock.ExpectQuery("FROM information_schema.STATISTICS").WillReturnRows(sqlmock.NewRows([]string{"n", "valid"}).AddRow(2, 2))
			require.ErrorIs(t, configureReceipts(t.Context(), db, "sample", tc.retry, tc.pack), errReceiptFormat)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestReceiptPackMixedProbe(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	cold, hot, fresh := packedFixture(1), packedFixture(2), packedFixture(3)
	root := cold[:1]
	p := &receiptPage{suffixes: []string{cold[1:]}}
	key := func(hash string) string { return hex.EncodeToString([]byte(hash)) }
	batch := []string{key(cold), key(hot), key(fresh)}
	seen := map[string]bool{batch[0]: true, batch[1]: true, batch[2]: true}
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT receipt_key,packed FROM .* FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"receipt_key", "packed"}).AddRow(root, p.encode(1, root)).AddRow(hot, []byte{}))
	mock.ExpectRollback()
	tx, err := db.Begin()
	require.NoError(t, err)
	d := (&endpoint{cfg: Config{TablePrefix: "sample"}, traceRetry: true, receiptPack: true}).deliveryVersions(true)
	require.NoError(t, d.checkPacked(t.Context(), tx, batch, seen))
	require.Equal(t, map[string]bool{key(fresh): true}, seen)
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestReceiptPackConcurrentRawInitialization(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("FROM information_schema.COLUMNS").WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME", "DATA_TYPE", "width", "nullable"}))
	mock.ExpectQuery("FROM information_schema.TABLES").WillReturnRows(sqlmock.NewRows([]string{"cnt"}).AddRow(0))
	mock.ExpectExec("CREATE TABLE").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("FROM information_schema.TABLES").WillReturnRows(sqlmock.NewRows([]string{"cnt"}).AddRow(1))
	require.ErrorIs(t, ensurePackedReceiptSchema(t.Context(), db, "sample"), errReceiptFormat)
	require.NoError(t, mock.ExpectationsWereMet())
}
