package ingest

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// No service startup DDL. Each independent experiment owns two new tables.
func newBodyTables(t *testing.T, db *sql.DB) (string, string) {
	t.Helper()
	var nonce [10]byte
	_, err := rand.Read(nonce[:])
	require.NoError(t, err)
	name := "trial8_" + hex.EncodeToString(nonce[:])
	create := func(suffix, columns string) string {
		table := tableName(name, suffix)
		_, err := db.Exec("CREATE TABLE " + table + " (" + columns + ")")
		require.NoError(t, err)
		t.Cleanup(func() {
			// The server may complete DDL after the client times out.
			// Retry only our random, successfully created table name.
			var cleanupErr error
			for attempt := 0; attempt < 3; attempt++ {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				_, cleanupErr = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+table)
				cancel()
				if cleanupErr == nil {
					return
				}
				t.Logf("trial cleanup attempt %d failed: %v", attempt+1, cleanupErr)
				if attempt < 2 {
					time.Sleep(time.Duration(attempt+1) * time.Second)
				}
			}
			require.NoError(t, cleanupErr)
		})
		return table
	}
	return create("blocks", "object_id BINARY(32) NOT NULL,ordinal INT UNSIGNED NOT NULL,data MEDIUMBLOB NOT NULL,digest BINARY(32) NOT NULL,PRIMARY KEY(object_id,ordinal)"),
		create("views", "view_id BINARY(32) PRIMARY KEY, object_id BINARY(32) NOT NULL,object_bytes BIGINT NOT NULL,byte_start BIGINT NOT NULL,field_bytes BIGINT NOT NULL")
}

func commitPair(ctx context.Context, db *sql.DB, o BodyCheck, item BodyCheckItem, chunks, views string, minBytes int64) ([2]packedBody, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return [2]packedBody{}, err
	}
	defer tx.Rollback()
	pair, err := publishBodyPair(ctx, tx, o, item, chunks, views, minBytes)
	if err != nil {
		return [2]packedBody{}, err
	}
	return pair, tx.Commit()
}

func TestOceanBasePackedBodyIsolation(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, true)
	ctx := context.Background()
	chunks, views := newBodyTables(t, db)
	in := w1Fixture("ABC")
	in.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().PutStr("text", strings.Repeat("测试😀", 20000))
	require.Zero(t, postW1Fixture(t, router, in, true).PartialSuccess().RejectedSpans())
	o := bodyFixture(cfg.TablePrefix)
	a := o.Items[0]
	b, c := a, a
	b.Trace, c.Trace = w1TestTraceID('B'), w1TestTraceID('C')
	// B simulates a different mapper. Change a byte without changing the
	// ledger size, before taking the offline snapshot.
	_, err := db.Exec("UPDATE "+spansTable(o.Prefix)+" SET payload=REPLACE(payload,'prod-a','prod-b') WHERE trace_id=?", b.Trace)
	require.NoError(t, err)
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = publishBodyPair(ctx, tx, o, c, chunks, views, 0)
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())
	for _, table := range []string{chunks, views} {
		var count int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&count))
		require.Zero(t, count)
	}
	first, err := commitPair(ctx, db, o, a, chunks, views, 0)
	require.NoError(t, err)
	separate, err := commitPair(ctx, db, o, b, chunks, views, 0)
	require.NoError(t, err)
	last, err := commitPair(ctx, db, o, c, chunks, views, 0)
	require.NoError(t, err)
	require.Equal(t, first[0].object, first[1].object)
	require.NotEqual(t, separate[0].object, separate[1].object)
	check := func(v packedBody, scope BodyCheck) error {
		tx, e := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if e != nil {
			return e
		}
		defer tx.Rollback()
		r, e := v.open(ctx, tx, scope, chunks, views)
		if e != nil {
			return e
		}
		h := sha256.New()
		if _, e = io.Copy(h, r); e != nil {
			return e
		}
		if hex.EncodeToString(h.Sum(nil)) != v.item.SHA256 {
			return errors.New("incorrect reassembly")
		}
		return nil
	}
	for _, p := range [][2]packedBody{first, separate, last} {
		for _, v := range p {
			require.NoError(t, check(v, o))
		}
	}
	foreign := o
	foreign.Agent = "agent-b"
	require.ErrorIs(t, check(first[0], foreign), errBodyMismatch)
	_, err = db.Exec("UPDATE "+chunks+" SET digest=UNHEX(REPEAT('00',32)) WHERE object_id=? AND ordinal=0", first[0].object[:])
	require.NoError(t, err)
	require.Error(t, check(first[0], o))
	require.Error(t, check(first[1], o))
	require.NoError(t, check(last[0], o))
	_, err = db.Exec("UPDATE "+views+" SET object_id=? WHERE view_id=?", last[1].object[:], separate[1].key[:])
	require.NoError(t, err)
	require.Error(t, check(separate[1], o))
	require.NoError(t, check(separate[0], o))
	_, err = db.Exec("UPDATE "+tableName(o.Prefix, w1TraceTable)+" SET write_revision=write_revision+1 WHERE trace_id=?", b.Trace)
	require.NoError(t, err)
	require.ErrorIs(t, check(separate[0], o), sql.ErrNoRows)
	_, err = db.Exec("INSERT INTO "+tableName(o.Prefix, markerDeletionTable)+" (org_id,space_id,trace_id,agent_id) VALUES ('org','trusted-space',?,'agent-a')", c.Trace)
	require.NoError(t, err)
	require.ErrorIs(t, check(last[0], o), sql.ErrNoRows)
}
