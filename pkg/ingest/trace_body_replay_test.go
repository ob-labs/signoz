package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

// The replay uses an explicit synthetic database and a fixed manifest.
// The only writes are to the two randomly named experiment tables.
type bodyTrial struct {
	db            *sql.DB
	scope         BodyCheck
	chunks, views string
}
type bodyTiming struct {
	Source, Packed, SourceTotal, PackedTotal int64
}

type bodyTarget struct {
	scratch *[6]shadowChunk
	v       packedBody
	n       int64
	first   [32]byte
}

func (b bodyTrial) readFirst(ctx context.Context, target bodyTarget, packed bool) (dataMicros, totalMicros int64, err error) {
	started := time.Now()
	tx, err := b.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	v := target.v
	src, err := v.check(ctx, tx, b.scope)
	if err != nil {
		return 0, 0, err
	}
	var data []byte
	t := time.Now()
	if packed && !v.direct {
		reader, e := v.openChecked(ctx, tx, b.scope, b.chunks, b.views, target.scratch)
		if e != nil {
			return 0, 0, e
		}
		data, _, err = reader.page(0, 0)
	} else {
		data, err = src.read(ctx, tx, v.item.Field, 0, target.n)
	}
	dataMicros = time.Since(t).Microseconds()
	if err != nil {
		return 0, 0, err
	}
	if err = tx.Rollback(); err != nil {
		return 0, 0, err
	}
	totalMicros = time.Since(started).Microseconds()
	if int64(len(data)) != target.n || sha256.Sum256(data) != target.first {
		return 0, 0, errBodyMismatch
	}
	return dataMicros, totalMicros, nil
}

// bodyPairs alternates order within a pair. Four workers select different
// components of the same frozen dataset. All workers must finish before DDL.
func (b bodyTrial) bodyPairs(ctx context.Context, targets []bodyTarget, n int) ([][]bodyTiming, error) {
	out := make([][]bodyTiming, len(targets))
	errs := make([]error, len(targets))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for index, target := range targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for k := -2; k < n; k++ {
				var row bodyTiming
				for step := 0; step < 2; step++ {
					packed := (k+step+index)%2 == 0
					data, total, err := b.readFirst(ctx, target, packed)
					if err != nil {
						errs[index] = err
						return
					}
					if packed {
						row.Packed, row.PackedTotal = data, total
					} else {
						row.Source, row.SourceTotal = data, total
					}
				}
				if k >= 0 {
					out[index] = append(out[index], row)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			return nil, e
		}
	}
	return out, nil
}

type literalCandidate struct {
	input, output string
}

func (b bodyTrial) verify(ctx context.Context, v packedBody) (bodyTarget, literalCandidate, error) {
	var literal literalCandidate
	target := bodyTarget{v: v}
	tx, err := b.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return target, literal, err
	}
	defer tx.Rollback()
	var reader io.Reader
	var first []byte
	if v.direct {
		src, e := v.check(ctx, tx, b.scope)
		if e != nil {
			return target, literal, e
		}
		// The direct arm is bounded by the experiment's 1 MiB pivot.
		// Only the untimed full-field verification reads multiple ranges.
		if src.bytes >= trialPivot {
			return target, literal, errBodyLimit
		}
		var buf bytes.Buffer
		for off := int64(0); off < src.bytes; off += shadowReadBatch {
			part, e := src.read(ctx, tx, v.item.Field, off, min(src.bytes-off, shadowReadBatch))
			if e != nil {
				return target, literal, e
			}
			buf.Write(part)
		}
		d := buf.Bytes()
		end := min(len(d), shadowRangeDefault)
		for end < len(d) && !utf8.RuneStart(d[end]) {
			end++
		}
		if !utf8.Valid(d) {
			return target, literal, errBodyMismatch
		}
		first = d[:end]
		reader = &buf
	} else {
		window, e := v.open(ctx, tx, b.scope, b.chunks, b.views)
		if e != nil {
			return target, literal, e
		}
		first, _, err = window.page(0, 0)
		if err != nil {
			return target, literal, err
		}
		reader = window
	}
	target.n, target.first = int64(len(first)), sha256.Sum256(first)
	sum := sha256.New()
	if v.item.Field == "attributes" {
		var complete bool
		literal.input, literal.output, complete = readBodyLiteral(io.TeeReader(reader, sum))
		if !complete {
			return target, literal, fmt.Errorf("incomplete synthetic candidate")
		}
	} else if _, err = io.Copy(sum, reader); err != nil {
		return target, literal, err
	}
	if hex.EncodeToString(sum.Sum(nil)) != v.item.SHA256 {
		return target, literal, errBodyMismatch
	}
	return target, literal, tx.Rollback()
}

// An experiment setting derived from the gap between sampled field sizes.
const trialPivot int64 = 1 << 20

// Continue after local failures, including an individual transaction's
// deadline. Never report timing samples for a partial or cancelled corpus.
func visitReplayItems(ctx context.Context, count int, visit func(context.Context, int) error) error {
	var failed []error
	for index := 0; index < count; index++ {
		if ctx.Err() != nil {
			break
		}
		work, stop := context.WithTimeout(ctx, 20*time.Second)
		err := visit(work, index)
		stop()
		if err != nil {
			failed = append(failed, fmt.Errorf("item %d: %w", index+1, err))
		}
	}
	return errors.Join(append(failed, ctx.Err())...)
}

func TestFrozenPackedReplay(t *testing.T) {
	minBytes := trialPivot
	if os.Getenv("AIV_BODY_PACK_ALL") == "1" {
		minBytes = 0
	}
	dir := os.Getenv("AIV_BODY_REPLAY_DIR")
	if dir == "" {
		t.Skip("explicit isolated synthetic replay only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	read := func(name, hash string, dst any) {
		data, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		require.Equal(t, hash, fmt.Sprintf("%x", sha256.Sum256(data)))
		require.NoError(t, json.Unmarshal(data, dst))
	}
	var fixture struct{ Scope BodyCheck }
	read("s7-fields.json", "f06006614dcf7829b9885168487f912a8b09227f36304915189db7dcfee261a0", &fixture)
	scope := fixture.Scope
	scope.Prefix = "frozen8"
	read("fixture-body.json", "191ac6fdd6142145f186c2af5bd42e5d8729affbcecd5140eaf64efd3b00295d", &scope.Items)
	require.True(t, scope.valid())
	connect := func() *sql.DB {
		db, err := sql.Open("mysql", os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN"))
		require.NoError(t, err)
		db.SetMaxOpenConns(5)
		db.SetMaxIdleConns(5)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	db := connect()
	require.NoError(t, verifyW1WriteSchema(ctx, db, scope.Prefix))
	if os.Getenv("AIV_BODY_POOL_TRIAL") == "1" {
		require.Equal(t, trialPivot, minBytes)
		require.NotEqual(t, "1", os.Getenv("AIV_BODY_BURSTS"))
		compareReaderPools(ctx, t, scope, db, connect(), connect())
		return
	}
	chunks, views := newBodyTables(t, db)
	query := "SELECT f.trace_id,f.span_id,w.write_revision FROM " + tableName(scope.Prefix, w1SpanTable) + " f JOIN " + tableName(scope.Prefix, w1TraceTable) + " w USING(org_id,space_id,trace_id) WHERE BINARY f.org_id=BINARY ? AND BINARY f.space_id=BINARY ? ORDER BY f.trace_id,f.span_id LIMIT 279"
	rows, err := db.QueryContext(ctx, query, scope.Org, scope.Space)
	require.NoError(t, err)
	defer rows.Close()
	var items []BodyCheckItem
	for rows.Next() {
		item := BodyCheckItem{Field: "attributes"}
		require.NoError(t, rows.Scan(&item.Trace, &item.Span, &item.Revision))
		items = append(items, item)
	}
	require.NoError(t, rows.Err())
	require.Len(t, items, 278)
	var all []packedBody
	var source, shared, stored, blocks, count, direct, directCount int64
	start := time.Now()
	publishErr := visitReplayItems(ctx, len(items), func(work context.Context, index int) error {
		pair, e := commitPair(work, db, scope, items[index], chunks, views, minBytes)
		if e != nil {
			return e
		}
		all = append(all, pair[:]...)
		source += pair[0].size + pair[1].size
		if pair[0].direct {
			direct += pair[0].size + pair[1].size
			directCount += 2
		}
		if pair[0].object == pair[1].object {
			shared += pair[0].size
		}
		return nil
	})
	build := time.Since(start).Milliseconds()
	// Use a different pool for all verification and measurements.
	trial := bodyTrial{connect(), scope, chunks, views}
	start = time.Now()
	pinned := map[BodyCheckItem]bodyTarget{}
	literals := map[string][]literalCandidate{}
	verifyErr := visitReplayItems(ctx, len(all), func(work context.Context, index int) error {
		v := all[index]
		target, candidate, e := trial.verify(work, v)
		if e != nil {
			return e
		}
		pinned[v.item] = target
		if v.item.Field == "attributes" {
			literals[v.item.Trace] = append(literals[v.item.Trace], candidate)
		}
		return nil
	})
	verify := time.Since(start).Milliseconds()
	require.NoError(t, errors.Join(publishErr, verifyErr), "verified %d of %d fields; timing withheld on any failure", len(pinned), 2*len(items))
	require.Len(t, pinned, 2*len(items))
	require.NoError(t, trial.db.QueryRowContext(ctx, "SELECT COALESCE(SUM(OCTET_LENGTH(data)),0),COUNT(*) FROM "+chunks).Scan(&stored, &blocks))
	require.NoError(t, trial.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+views).Scan(&count))
	t.Logf("written %d views, %d blocks in %d ms", count, blocks, build)
	require.Equal(t, int64(556), count+directCount)
	require.Equal(t, int64(297646430), source)
	if minBytes == 0 {
		require.Equal(t, int64(148719055), shared)
	} else {
		require.Equal(t, int64(26), count)
		require.Equal(t, int64(81791489), shared)
	}
	require.Equal(t, source-shared, stored+direct)
	require.Len(t, literals, 10)
	// Fixture-only candidate evidence. No general claim about final values
	// across updates, root fallback or reader-visible search completeness.
	matches := map[string]string{}
	for _, tc := range []struct{ field, query, expected string }{
		{"input", "归档回查", "89"}, {"input", "累计容量验证", "4"}, {"input", "正常归档预案", "a"},
		{"input", "归档验证完成", ""}, {"output", "归档验证完成", "89"}, {"input", "hhhh", ""}, {"output", "qqqq", ""},
	} {
		var ids string
		for _, id := range strings.Split("123456789a", "") {
			for _, l := range literals[strings.Repeat(id, 32)] {
				text := l.input
				if tc.field == "output" {
					text = l.output
				}
				if strings.Contains(text, tc.query) {
					ids += id
					break
				}
			}
		}
		require.Equal(t, tc.expected, ids)
		matches[tc.field+" "+tc.query] = ids
	}
	t.Logf("verified %d fields, %d fixture-only queries in %d ms", len(all), len(matches), verify)
	var selected []bodyTarget
	for _, item := range scope.Items {
		target, ok := pinned[item]
		require.True(t, ok, "pinned field changed")
		selected = append(selected, target)
	}
	if os.Getenv("AIV_BODY_BURSTS") == "1" {
		require.Equal(t, trialPivot, minBytes)
		trial.bursts(ctx, t, selected)
		return
	}
	results := map[string][]bodyTiming{}
	for idx, target := range selected {
		pairs, e := trial.bodyPairs(ctx, []bodyTarget{target}, 100)
		require.NoError(t, e)
		results[fmt.Sprintf("single_%d", idx)] = pairs[0]
	}
	for _, scenario := range []struct {
		name    string
		indexes []int
	}{
		{"ordinary", []int{0, 4, 0, 4}}, {"mixed", []int{0, 1, 4, 3}},
	} {
		var targets []bodyTarget
		for _, i := range scenario.indexes {
			targets = append(targets, selected[i])
		}
		pairs, e := trial.bodyPairs(ctx, targets, 50)
		require.NoError(t, e)
		for j, i := range scenario.indexes {
			key := fmt.Sprintf("%s_%d", scenario.name, i)
			results[key] = append(results[key], pairs[j]...)
		}
	}
	data, err := json.Marshal(map[string]any{"samples_us": results, "build_ms": build, "verify_ms": verify, "fields": count + directCount, "block_views": count, "direct_bytes": direct, "min_bytes": minBytes, "shared_bytes": shared, "chunks": blocks, "original_bytes": source, "stored_data_bytes": stored, "candidate_trace_ids": matches})
	require.NoError(t, err)
	t.Logf("BODY_RESULT %s", data)
}
