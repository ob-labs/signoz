package ingest

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

// These bounds apply only to the disposable comparison. They are not new
// limits on accepted data or permission to materialize a whole Trace.
const shadowComponentMax = 8 << 20
const shadowReadBatch = 4 * shadowChunkBytes

// BodyCheck describes a bounded experiment on synthetic W1 data. It is not
// a public content request. No credentials or body values enter the report.
type BodyCheck struct {
	Prefix, Org, Space, Agent, Product, User string
	PinnedOrg                                bool
	Items                                    []BodyCheckItem
	Samples                                  int
}

type BodyCheckItem struct {
	Trace, Span, Field string
	Revision           uint64
	SHA256             string
}

type BodyCheckResult struct {
	State                  string
	Bytes                  int64
	Chunks, Pages          int
	BuildMicros            int64
	RawMicros, ChunkMicros []int64
}

func (o BodyCheck) valid() bool {
	if !tablePrefixPattern.MatchString(o.Prefix) || len(o.Items) == 0 || len(o.Items) > 16 || o.Samples < 0 || o.Samples > 50 {
		return false
	}
	for _, v := range []string{o.Org, o.Space, o.Agent, o.Product, o.User} {
		if !w1ValidText(v, 255) || v == "" || strings.TrimSpace(v) != v {
			return false
		}
	}
	return true
}

func (i BodyCheckItem) valid() bool {
	switch i.Field {
	case "attributes", "payload", "events", "links":
	default:
		return false
	}
	if i.SHA256 != "" {
		b, err := hex.DecodeString(i.SHA256)
		if err != nil || len(b) != sha256.Size || i.SHA256 != strings.ToLower(i.SHA256) {
			return false
		}
	}
	return i.Revision > 0 && acceptsTraceDeletionID(i.Trace) && mediaSpanID.MatchString(i.Span) && i.Span != "0000000000000000"
}

// CheckTraceBodies reads one fixed W1 revision per item. Each item's shadow
// writes are private to a repeatable-read transaction that only rolls back.
// No production table is created, mutated or used as a fallback on refusal.
func CheckTraceBodies(ctx context.Context, db *sql.DB, o BodyCheck) (results []BodyCheckResult, err error) {
	if !o.valid() {
		return nil, fmt.Errorf("invalid shadow scope or budget")
	}
	if err = verifyW1WriteSchema(ctx, db, o.Prefix); err != nil {
		return nil, err
	}
	var nonce [12]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	// seekdb MySQL mode does not provide connection-local temporary tables.
	// Never reuse a pre-existing name, even on a retry.
	table := tableName("aiv_body_trial", hex.EncodeToString(nonce[:]))
	_, err = db.ExecContext(ctx, "CREATE TABLE "+table+" (ordinal INT UNSIGNED NOT NULL PRIMARY KEY, data MEDIUMBLOB NOT NULL, digest BINARY(32) NOT NULL)")
	if err != nil {
		return nil, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, e := db.ExecContext(cleanup, "DROP TABLE "+table); e != nil {
			err = errors.Join(err, fmt.Errorf("clean up %s: %w", table, e))
		}
	}()
	for _, i := range o.Items {
		if ctx.Err() != nil {
			return results, ctx.Err()
		}
		if !i.valid() {
			results = append(results, BodyCheckResult{State: "invalid_selection"})
			continue
		}
		work, cancel := context.WithTimeout(ctx, 20*time.Second)
		result, e := o.checkBody(work, db, table, i)
		cancel()
		if e != nil {
			result = BodyCheckResult{State: "failed"}
			err = errors.Join(err, fmt.Errorf("item %d: %w", len(results), e))
		}
		results = append(results, result)
	}
	return results, err
}

type shadowSource struct {
	stamp     string
	owner     traceOwnership
	timestamp uint64 // Verified W1 nanoseconds for this exact physical row.
	sql       string
	args      []any
	bytes     int64
}

// Require a current ledger, an exact physical key, a positive span fact and
// matching authorization scope. An old projection or a trace ID alone cannot
// select a body. All later statements use this same snapshot and exact key.
func (o BodyCheck) source(ctx context.Context, tx *sql.Tx, i BodyCheckItem) (s shadowSource, err error) {
	key := []any{o.Org, o.Space, i.Trace, o.Org, o.Space, i.Trace}
	ledger := "SELECT 1 FROM " + tableName(o.Prefix, w1TraceTable) + " WHERE " + storedDeletionTraceWhere +
		" AND BINARY agent_uuid=BINARY ? AND BINARY agent_product=BINARY ? AND BINARY user_id=BINARY ? AND write_revision=? AND accepted_spans>0"
	var one int
	if err = tx.QueryRowContext(ctx, ledger, append(key, o.Agent, o.Product, o.User, i.Revision)...).Scan(&one); err != nil {
		return s, err
	}
	store := newTraceDeletionStore(nil, o.Prefix, "")
	gate, err := store.traceFence(ctx, tx, deletionAgent{o.Org, o.Space, o.Agent}, false)
	if err != nil {
		return s, err
	}
	if gate.blocks(i.Trace) {
		return s, sql.ErrNoRows
	}
	where := " WHERE " + storedDeletionTraceWhere + " AND span_id=? AND BINARY span_id=BINARY ?"
	s.args = append(key, i.Span, i.Span)
	var ts, charged uint64
	if err = tx.QueryRowContext(ctx, "SELECT timestamp,normalized_bytes FROM "+tableName(o.Prefix, w1SpanTable)+where+" AND normalized_bytes>0", s.args...).Scan(&ts, &charged); err != nil {
		return s, err
	}
	prior, err := store.readOwnership(ctx, tx, traceSourceKey{o.Org, o.Space, i.Trace}, false)
	if err != nil {
		return s, err
	}
	// Match W1 reconciliation. An absent epoch cannot prove exclusive
	// deletion rights. This offline check only compares one stamped row.
	if prior.SourceID != "" && (!prior.Native || len(prior.Owners) != 1 || prior.Owners[0] != o.Agent) {
		return s, sql.ErrNoRows
	}
	s.owner = prior
	s.sql = " FROM " + spansTable(o.Prefix) + where + " AND timestamp=?"
	s.timestamp = ts
	s.args = append(s.args, ts)
	// Pay for the common ownership and deletion checks before either timed
	// query. Keep the same snapshot and physical primary key throughout.
	check := " AND BINARY user_id=BINARY ? AND BINARY agent_product=BINARY ?" +
		" AND NOT EXISTS (SELECT 1 FROM " + store.table(markerDeletionTable) + " WHERE " + deletionTraceWhere + ")"
	var stamp string
	var stored uint64
	q := "SELECT OCTET_LENGTH(" + i.Field + ")," + w1BoundedResource + "," + w1StoredBytesSQL + s.sql + check
	err = tx.QueryRowContext(ctx, q, append(s.args, o.User, o.Product, o.Org, o.Space, i.Trace)...).Scan(&s.bytes, &stamp, &stored)
	scope := W1ReconcileOptions{Org: o.Org, Space: o.Space, PinnedOrg: o.PinnedOrg}
	if err == nil && (charged != stored || !scope.sameOwner(stamp, w1Owner{o.Agent, o.User, o.Product})) {
		return s, sql.ErrNoRows
	}
	s.stamp = stamp
	return s, err
}

func (s shadowSource) read(ctx context.Context, tx *sql.Tx, field string, offset, limit int64) ([]byte, error) {
	if offset < 0 || offset >= s.bytes || limit <= 0 || limit > shadowReadBatch || limit > s.bytes-offset {
		return nil, fmt.Errorf("invalid body range")
	}
	var raw []byte
	query := "SELECT SUBSTRING(CAST(" + field + " AS BINARY),?,?)" + s.sql
	if err := tx.QueryRowContext(ctx, query, append([]any{offset + 1, limit}, s.args...)...).Scan(&raw); err != nil {
		return nil, err
	}
	if int64(len(raw)) != limit {
		return nil, fmt.Errorf("short body range")
	}
	return raw, nil
}

func (s shadowSource) split(ctx context.Context, tx *sql.Tx, table, field string) error {
	return s.splitObject(ctx, tx, table, field, nil, false, nil)
}

func (s shadowSource) splitObject(ctx context.Context, tx *sql.Tx, table, field string, id []byte, dated bool, lineage *bodyLineage) error {
	columns, tuple := "ordinal,data,digest", "(?,?,?),"
	if id != nil {
		columns, tuple = "object_id,"+columns, "(?,?,?,?),"
	}
	var day string
	if dated {
		day = spanDay(s.timestamp)
		columns, tuple = "span_day,"+columns, "(?,?,?,?,?),"
	}
	if lineage != nil {
		columns += "," + bodyLineageColumns
		tuple = strings.TrimSuffix(tuple, "),") + "," + bodyLineageValues + "),"
	}
	for offset := int64(0); offset < s.bytes; offset += shadowReadBatch {
		raw, err := s.read(ctx, tx, field, offset, min(shadowReadBatch, s.bytes-offset))
		if err != nil {
			return err
		}
		var args []any
		var values strings.Builder
		for start := 0; start < len(raw); start += shadowChunkBytes {
			data := raw[start:min(start+shadowChunkBytes, len(raw))]
			sum := sha256.Sum256(data)
			values.WriteString(tuple)
			if dated {
				args = append(args, day)
			}
			if id != nil {
				args = append(args, id)
			}
			args = append(args, (offset+int64(start))/shadowChunkBytes, data, sum[:])
			if lineage != nil {
				args = append(args, lineage.args()...)
			}
		}
		stmt := "INSERT INTO " + table + " (" + columns + ") VALUES " + strings.TrimSuffix(values.String(), ",")
		if _, err = tx.ExecContext(ctx, stmt, args...); err != nil {
			return err
		}
	}
	return nil
}

func shadowFetch(ctx context.Context, tx *sql.Tx, table string) func(int64, int64) ([]shadowChunk, error) {
	return shadowQueryChunks(ctx, tx, "SELECT ordinal,data,digest FROM "+table+" WHERE ordinal BETWEEN ? AND ? ORDER BY ordinal LIMIT 6", nil, nil)
}

func shadowQueryChunks(ctx context.Context, tx *sql.Tx, query string, fixed []any, scratch *[6]shadowChunk) func(int64, int64) ([]shadowChunk, error) {
	// A fetcher belongs to one component and one serial reader. Reuse
	// chunk storage after readShadowRange has copied the previous slice.
	// Never hold a driver-owned byte slice across calls to rows.Next.
	if scratch == nil {
		scratch = new([6]shadowChunk)
	}
	return func(first, last int64) ([]shadowChunk, error) {
		rows, err := tx.QueryContext(ctx, query, append(fixed, first, last)...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			if n == len(scratch) {
				return nil, fmt.Errorf("too many chunks")
			}
			c := &scratch[n]
			var data, digest sql.RawBytes
			if err = rows.Scan(&c.ordinal, &data, &digest); err != nil {
				return nil, err
			}
			if len(digest) != sha256.Size || len(data) > shadowChunkBytes {
				return nil, fmt.Errorf("invalid chunk shape")
			}
			c.data = append(c.data[:0], data...)
			copy(c.digest[:], digest)
			n++
		}
		return scratch[:n], rows.Err()
	}
}

func (o BodyCheck) checkBody(ctx context.Context, db *sql.DB, table string, i BodyCheckItem) (result BodyCheckResult, err error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return result, err
	}
	defer func() {
		if e := tx.Rollback(); e != nil && !errors.Is(e, sql.ErrTxDone) {
			err = errors.Join(err, e)
		}
	}()
	src, err := o.source(ctx, tx, i)
	if errors.Is(err, sql.ErrNoRows) {
		return BodyCheckResult{State: "unavailable"}, nil
	}
	if err != nil {
		return result, err
	}
	if src.bytes > shadowComponentMax {
		return BodyCheckResult{State: "component_limit"}, nil
	}
	var expected []byte
	if err = tx.QueryRowContext(ctx, "SELECT UNHEX(SHA2("+i.Field+",256))"+src.sql, src.args...).Scan(&expected); err != nil {
		return result, err
	}
	// A ledger re-created after a legacy write can reuse revision 1.
	// Frozen cross-run comparisons also pin the selected column digest.
	if i.SHA256 != "" && hex.EncodeToString(expected) != i.SHA256 {
		return BodyCheckResult{State: "content_changed"}, nil
	}
	started := time.Now()
	if err = src.split(ctx, tx, table, i.Field); err != nil {
		return result, err
	}
	result.BuildMicros = time.Since(started).Microseconds()
	result.Bytes = src.bytes
	result.Chunks = int((src.bytes + shadowChunkBytes - 1) / shadowChunkBytes)
	fetch := shadowFetch(ctx, tx, table)
	sum := sha256.New()
	var firstBytes int64
	for offset := int64(0); offset < src.bytes; {
		data, next, e := readShadowRange(src.bytes, offset, 0, fetch)
		if e != nil {
			return result, e
		}
		if offset == 0 {
			firstBytes = next
		}
		sum.Write(data)
		result.Pages++
		offset = next
	}
	if !bytes.Equal(expected, sum.Sum(nil)) {
		return result, fmt.Errorf("shadow reassembly differs from stored bytes")
	}
	if o.Samples > 0 && firstBytes > 0 {
		if err = src.measure(ctx, tx, table, i.Field, firstBytes, o.Samples, &result); err != nil {
			return result, err
		}
	}
	result.State = "verified"
	return result, nil
}

// Alternate execution order and compare the same UTF-8-aligned byte range.
// These are storage reads after verification, not cold-cache or HTTP timings.
func (s shadowSource) measure(ctx context.Context, tx *sql.Tx, table, field string, length int64, n int, result *BodyCheckResult) error {
	fetch := shadowFetch(ctx, tx, table)
	for k := 0; k < n+2; k++ {
		var raw, page []byte
		var err error
		for step := 0; step < 2; step++ {
			t := time.Now()
			if (k+step)%2 == 0 {
				raw, err = s.read(ctx, tx, field, 0, length)
				if k >= 2 {
					result.RawMicros = append(result.RawMicros, time.Since(t).Microseconds())
				}
			} else {
				page, _, err = readShadowRange(s.bytes, 0, 0, fetch)
				if k >= 2 {
					result.ChunkMicros = append(result.ChunkMicros, time.Since(t).Microseconds())
				}
			}
			if err != nil {
				return err
			}
		}
		if !bytes.Equal(raw, page) {
			return fmt.Errorf("shadow first range differs from original")
		}
	}
	return nil
}
