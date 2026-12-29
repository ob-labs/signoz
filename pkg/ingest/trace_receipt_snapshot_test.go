package ingest

import (
	"context"
	"database/sql"
	"encoding/hex"
	"net/http"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestReceiptSnapshotScope(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	require.NoError(t, err)
	defer tx.Rollback()
	key := packedFixture(1)
	for _, tc := range []struct {
		name               string
		signal             int
		snapshot           *sql.Tx
		includeHot, locked bool
	}{
		{"w1", 1, tx, true, false},
		{"packer", 1, tx, false, true},
		{"log", 2, tx, true, true},
		{"unbound", 1, nil, true, true},
		{"another transaction", 1, &sql.Tx{}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := deliveryVersions{table: "receipts", signal: tc.signal, packed: true, snapshotTx: tc.snapshot}
			query := "^SELECT receipt_key,packed FROM receipts WHERE .* ORDER BY receipt_key"
			if tc.locked {
				query += " FOR UPDATE"
			}
			rows := sqlmock.NewRows([]string{"receipt_key", "packed"}).AddRow([]byte(key[:1]), (&receiptPage{}).encode(tc.signal, key[:1]))
			if tc.includeHot {
				rows.AddRow([]byte(key), []byte{})
			}
			mock.ExpectQuery(query + "$").WillReturnRows(rows).RowsWillBeClosed()
			pages, hot, err := d.loadPages(t.Context(), tx, []string{key}, tc.includeHot)
			require.NoError(t, err)
			require.Contains(t, pages, key[:1])
			require.Equal(t, tc.includeHot, hot[key])
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOceanBaseW1ReceiptSnapshot(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL", "1")
	t.Setenv(retryEnv, "true")
	t.Setenv(receiptPackEnv, "true")
	db, router, cfg := w1IntegrationRouter(t, true)
	prefix := cfg.TablePrefix
	old := w1Fixture("A")
	require.Zero(t, postW1Fixture(t, router, old, false).PartialSuccess().RejectedSpans())
	receipts := func() []string {
		h, err := ReadTraceReceipts(t.Context(), db, prefix, 1, 16)
		require.NoError(t, err)
		return h
	}
	oldKeys := receipts()
	require.Len(t, oldKeys, 1)
	oldHash, err := hex.DecodeString(oldKeys[0])
	require.NoError(t, err)
	moved, err := PackTraceReceipts(t.Context(), db, prefix, 1, oldHash[0])
	require.NoError(t, err)
	require.Equal(t, 1, moved)
	newer := w1Fixture("A")
	newer.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName("corrected")
	require.Zero(t, postW1Fixture(t, router, newer, false).PartialSuccess().RejectedSpans())
	corrected := readW1Snapshot(t, db, prefix, 'A')
	require.EqualValues(t, 2, corrected.revision)
	before := receipts()
	require.Len(t, before, 2)

	fresh := w1Fixture("B")
	plan, err := planW1TraceInput(t.Context(), fresh, cfg.OrgID)
	require.NoError(t, err)
	key := plan.groups[0].items[0].signature
	newHash, err := hex.DecodeString(key)
	require.NoError(t, err)
	// Stand in for a packer holding each delivery's root. The old hash
	// exists only in the page. B must create a fresh hot receipt.
	locker, err := db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	require.NoError(t, err)
	defer locker.Rollback()
	for _, root := range [][]byte{oldHash[:1], newHash[:1]} {
		var page []byte
		require.NoError(t, locker.QueryRowContext(t.Context(), "SELECT packed FROM "+tableName(prefix, retryTable)+" WHERE signal_type=1 AND receipt_key=? FOR UPDATE", root).Scan(&page))
		require.NotEmpty(t, page)
	}
	bounded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		router.ServeHTTP(w, r.WithContext(ctx))
	})
	require.Zero(t, postW1Fixture(t, bounded, old, false).PartialSuccess().RejectedSpans())
	require.Zero(t, postW1Fixture(t, bounded, fresh, false).PartialSuccess().RejectedSpans())
	require.NoError(t, locker.Rollback())
	require.ElementsMatch(t, append(before, key), receipts())
	require.Equal(t, corrected, readW1Snapshot(t, db, prefix, 'A'))
	require.EqualValues(t, 1, readW1Snapshot(t, db, prefix, 'B').revision)
	var name string
	require.NoError(t, db.QueryRow("SELECT span_name FROM "+spansTable(prefix)+" WHERE trace_id=?", w1TestTraceID('A')).Scan(&name))
	require.Equal(t, "corrected", name)
	t.Log("locked receipt roots: packed replay ignored, correction retained, fresh trace committed once")
}
