package ingest

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestFrozenBodyRestart runs once per process in a disposable database.
// The organizer supplies a fresh prefix for publish and reuses it for recover.
// No test-local state, files or DSN are persisted as part of a descriptor.
func TestFrozenBodyRestart(t *testing.T) {
	dir, dsn := os.Getenv("AIV_BODY_REPLAY_DIR"), os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	phase, id := os.Getenv("AIV_RESTART_PHASE"), os.Getenv("AIV_RESTART_ID")
	if dir == "" || dsn == "" || phase == "" || id == "" {
		t.Skip("explicit isolated restart fixture only")
	}
	require.Regexp(t, regexp.MustCompile("^r9[a-f0-9]{12}$"), id)
	require.Contains(t, []string{"publish", "recover", "isolation"}, phase)
	read := func(file, sha string, dst any) {
		data, err := os.ReadFile(filepath.Join(dir, file))
		require.NoError(t, err)
		require.Equal(t, sha, fmt.Sprintf("%x", sha256.Sum256(data)))
		require.NoError(t, json.Unmarshal(data, dst))
	}
	var fixture struct{ Scope BodyCheck }
	read("s7-fields.json", "f06006614dcf7829b9885168487f912a8b09227f36304915189db7dcfee261a0", &fixture)
	scope := fixture.Scope
	scope.Prefix = "frozen8"
	read("fixture-body.json", "191ac6fdd6142145f186c2af5bd42e5d8729affbcecd5140eaf64efd3b00295d", &scope.Items)
	require.True(t, scope.valid())
	require.Len(t, scope.Items, 5)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, verifyW1WriteSchema(ctx, db, scope.Prefix))
	if phase == "isolation" {
		checkReplayContinuation(t, ctx, db, scope)
		return
	}
	blocks, views, manifest := tableName(id, "blocks"), tableName(id, "views"), tableName(id, "manifest")
	begin := func() *sql.Tx {
		tx, e := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		require.NoError(t, e)
		return tx
	}
	// The lookup key binds the full scope, Trace, Span and W1 revision.
	// The independent field digests select the corresponding immutable views.
	source := func(i BodyCheckItem) BodyCheckItem {
		i.Field, i.SHA256 = "attributes", ""
		return i
	}
	if phase == "publish" {
		for _, ddl := range []string{
			blocks + " (object_id BINARY(32) NOT NULL,ordinal INT UNSIGNED NOT NULL,data MEDIUMBLOB NOT NULL,digest BINARY(32) NOT NULL,PRIMARY KEY(object_id,ordinal))",
			views + " (view_id BINARY(32) PRIMARY KEY,object_id BINARY(32) NOT NULL,object_bytes BIGINT NOT NULL,byte_start BIGINT NOT NULL,field_bytes BIGINT NOT NULL)",
			manifest + " (span_key BINARY(32) PRIMARY KEY,attr_sha BINARY(32) NOT NULL,payload_sha BINARY(32) NOT NULL,attr_bytes BIGINT NOT NULL,payload_bytes BIGINT NOT NULL,attr_offset BIGINT NOT NULL)",
		} {
			_, err = db.ExecContext(ctx, "CREATE TABLE "+ddl)
			require.NoError(t, err)
		}
		publish := func(pin BodyCheckItem) {
			tx := begin()
			defer tx.Rollback()
			i := source(pin)
			key := bodyKey(scope, i)
			// commitPair commits internally. Enclose its lower-level writer
			// and the manifest in a single transaction, one per Span.
			pair, e := publishBodyPair(ctx, tx, scope, i, blocks, views, 0)
			require.NoError(t, e)
			a, p := pair[0], pair[1]
			require.True(t, a.item == pin || p.item == pin, "frozen digest changed")
			_, e = tx.ExecContext(ctx, "INSERT INTO "+manifest+
				" (span_key,attr_sha,payload_sha,attr_bytes,payload_bytes,attr_offset) VALUES (?,UNHEX(?),UNHEX(?),?,?,?)",
				key[:], a.item.SHA256, p.item.SHA256, a.size, p.size, a.start)
			require.NoError(t, e)
			require.NoError(t, tx.Commit())
		}
		for _, i := range scope.Items {
			publish(i)
		}
		t.Logf("published %d independent Span manifests and %d field views", len(scope.Items), 2*len(scope.Items))
		return
	}

	verify := func(tx *sql.Tx, pin BodyCheckItem) (int64, error) {
		key := bodyKey(scope, source(pin))
		var a, p []byte
		var n, m, offset int64
		e := tx.QueryRowContext(ctx, "SELECT attr_sha,payload_sha,attr_bytes,payload_bytes,attr_offset FROM "+manifest+
			" WHERE span_key=?", key[:]).Scan(&a, &p, &n, &m, &offset)
		if e != nil {
			return 0, e
		}
		if len(a) != 32 || len(p) != 32 || n <= 0 || m <= 0 || n > shadowComponentMax || m > shadowComponentMax ||
			(offset != 0 && (offset != int64(len(attrPrefix)) || n > m-offset)) {
			return 0, errBodyMismatch
		}
		payload := pin
		payload.Field, payload.SHA256 = "payload", hex.EncodeToString(p)
		v := packedBody{item: pin, key: bodyKey(scope, pin), total: m, size: m, object: bodyKey(scope, payload)}
		if pin.Field == "attributes" {
			if pin.SHA256 != hex.EncodeToString(a) {
				return 0, errBodyMismatch
			}
			v.start, v.size = offset, n
			if offset == 0 {
				v.total, v.object = n, v.key
			}
		} else if pin != payload {
			return 0, errBodyMismatch
		}
		reader, e := v.open(ctx, tx, scope, blocks, views)
		if e != nil {
			return 0, e
		}
		h := sha256.New()
		size, e := io.Copy(h, reader)
		if e != nil {
			return size, e
		}
		if size != v.size || hex.EncodeToString(h.Sum(nil)) != pin.SHA256 {
			return size, errBodyMismatch
		}
		return size, nil
	}
	for j, i := range scope.Items {
		tx := begin()
		size, e := verify(tx, i)
		require.NoError(t, tx.Rollback())
		require.NoError(t, e)
		t.Logf("recovered pin=%d field=%s bytes=%d digest=verified", j, i.Field, size)
	}
	// Redirect the historical view to the ordinary object. The reader must
	// reject it before returning any bytes and still read the ordinary item.
	tx := begin()
	defer tx.Rollback()
	old, ordinary := scope.Items[1], scope.Items[4]
	oldKey, otherKey := bodyKey(scope, old), bodyKey(scope, ordinary)
	result, err := tx.ExecContext(ctx, "UPDATE "+views+" SET object_id=? WHERE view_id=?", otherKey[:], oldKey[:])
	require.NoError(t, err)
	changed, err := result.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, changed)
	size, err := verify(tx, old)
	require.ErrorContains(t, err, "unexpected shadow content chunk count")
	require.Zero(t, size)
	_, err = verify(tx, ordinary)
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())
	t.Log("redirected historical view refused with zero bytes, ordinary view verified, mutation rolled back")
}

// Exercise the failure path without waiting for another database stall.
// Expire one item at admission and request a stale revision on another.
// The surrounding records must still commit and be readable in a new snapshot.
func checkReplayContinuation(t *testing.T, ctx context.Context, db *sql.DB, scope BodyCheck) {
	chunks, views := newBodyTables(t, db)
	trial := bodyTrial{db, scope, chunks, views}
	var verified []int
	err := visitReplayItems(ctx, len(scope.Items), func(work context.Context, index int) error {
		pin := scope.Items[index]
		item := pin
		item.Field, item.SHA256 = "attributes", ""
		switch index {
		case 1:
			expired, stop := context.WithTimeout(work, 0)
			defer stop()
			work = expired
		case 3:
			item.Revision++
		}
		pair, e := commitPair(work, db, scope, item, chunks, views, 0)
		if e != nil {
			return e
		}
		for _, v := range pair {
			if v.item != pin {
				continue
			}
			if _, _, e = trial.verify(work, v); e != nil {
				return e
			}
			verified = append(verified, index)
		}
		return nil
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.Equal(t, []int{0, 2, 4}, verified)
	var count int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+views).Scan(&count))
	require.Equal(t, 6, count)
	t.Log("injected deadline at pin 1, stale revision at pin 3, pins 0/2/4 committed and verified")
}

func TestReplayStopsOnParentCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var visits int
	err := visitReplayItems(ctx, 4, func(_ context.Context, index int) error {
		visits++
		if index == 0 {
			return errBodyLimit
		}
		cancel()
		return nil
	})
	require.Equal(t, 2, visits)
	require.ErrorIs(t, err, errBodyLimit)
	require.ErrorIs(t, err, context.Canceled)
}
