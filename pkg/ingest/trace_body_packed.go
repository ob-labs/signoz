package ingest

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
)

// packedBody is an immutable reference for a frozen offline comparison.
// The digest pins a specific version even if a W1 ledger is rebuilt. This
// reference is internal and never substitutes for live reader authorization.
type packedBody struct {
	item               BodyCheckItem
	key                [32]byte
	object             [32]byte
	total, start, size int64
	direct             bool
}

var errBodyLimit = errors.New("body comparison field exceeds limit")
var errBodyMismatch = errors.New("body reference mismatch")

func bodyKey(o BodyCheck, i BodyCheckItem) [32]byte {
	// Scope the object to one owner and one Span. Identical content in
	// different records must retain independent deletion lifecycles.
	key, _ := json.Marshal([]any{o.Prefix, o.Org, o.Space, o.Agent, o.Product, o.User, i})
	return sha256.Sum256(key)
}

// publishBodyPair runs inside one transaction per Span. Neither the original
// row nor its W1 facts are modified. Only a proven byte window may share data.
func publishBodyPair(ctx context.Context, tx *sql.Tx, o BodyCheck, item BodyCheckItem, chunks, views string, minBytes int64) ([2]packedBody, error) {
	return publishBodyPairTo(ctx, tx, o, item, chunks, views, minBytes, false, nil)
}

func publishBodyPairTo(ctx context.Context, tx *sql.Tx, o BodyCheck, item BodyCheckItem, chunks, views string, minBytes int64, dated bool, job *BodyTrialPublication) ([2]packedBody, error) {
	var pair [2]packedBody
	if !item.valid() || item.Field != "attributes" || item.SHA256 != "" || !o.valid() {
		return pair, errBodyMismatch
	}
	src, err := o.source(ctx, tx, item)
	if err != nil {
		return pair, err
	}
	var payloadSize int64
	if err = tx.QueryRowContext(ctx, "SELECT OCTET_LENGTH(payload)"+src.sql, src.args...).Scan(&payloadSize); err != nil {
		return pair, err
	}
	if src.bytes > shadowComponentMax || payloadSize > shadowComponentMax {
		return pair, errBodyLimit
	}
	if src.bytes <= 0 || payloadSize <= 0 {
		return pair, errBodyMismatch
	}
	var prefix, next, a, p, c []byte
	q := "SELECT LEFT(CAST(payload AS BINARY),?), SUBSTRING(CAST(payload AS BINARY),?,?)," +
		" UNHEX(SHA2(attributes,256)),UNHEX(SHA2(payload,256)),UNHEX(SHA2(SUBSTRING(CAST(payload AS BINARY),?,?),256))" + src.sql
	pos := int64(len(attrPrefix) + 1)
	args := append([]any{len(attrPrefix), pos + src.bytes, len(attrNext), pos, src.bytes}, src.args...)
	if err = tx.QueryRowContext(ctx, q, args...).Scan(&prefix, &next, &a, &p, &c); err != nil {
		return pair, err
	}
	if len(a) != 32 || len(p) != 32 || len(c) != 32 {
		return pair, errBodyMismatch
	}
	var lineage *bodyLineage
	if job != nil {
		if job.timestamp != src.timestamp || job.attributes != [32]byte(a) || job.payload != [32]byte(p) {
			return pair, ErrBodyUnavailable
		}
		agents, e := job.lineage.span.checkOrigin(ctx, tx, src.owner, src.stamp)
		if e != nil {
			return pair, e
		}
		if !slices.Equal(agents, job.agents) {
			return pair, ErrBodyUnavailable
		}
		lineage = &job.lineage
	}
	offset, shared := attrWindow(prefix, next, src.bytes, payloadSize, [32]byte(a), [32]byte(c))
	makeRef := func(field string, size int64, digest []byte) packedBody {
		i := item
		i.Field, i.SHA256 = field, hex.EncodeToString(digest)
		key := bodyKey(o, i)
		return packedBody{item: i, key: key, object: key, total: size, size: size}
	}
	pair[0] = makeRef("attributes", src.bytes, a)
	pair[1] = makeRef("payload", payloadSize, p)
	// Keep small pairs on the existing path. Never persist a reference to
	// a component omitted by the threshold.
	if max(src.bytes, payloadSize) < minBytes {
		pair[0].direct, pair[1].direct = true, true
		return pair, nil
	}
	if shared {
		pair[0].object, pair[0].start, pair[0].total = pair[1].object, offset, payloadSize
	}
	for _, v := range pair {
		if v.object == v.key {
			src.bytes = v.total
			if err = src.splitObject(ctx, tx, chunks, v.item.Field, v.object[:], dated, lineage); err != nil {
				return pair, err
			}
		}
		columns, values := "view_id,object_id,object_bytes,byte_start,field_bytes", "?,?,?,?,?"
		args := []any{v.key[:], v.object[:], v.total, v.start, v.size}
		if lineage != nil {
			columns += "," + bodyLineageColumns
			values += "," + bodyLineageValues
			args = append(args, lineage.args()...)
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO "+views+" ("+columns+") VALUES ("+values+")", args...); err != nil {
			return pair, err
		}
	}
	return pair, nil
}

type bodyWindow struct {
	ref     packedBody
	fetch   func(int64, int64) ([]shadowChunk, error)
	offset  int64
	pending []byte
}

// Recheck the W1 ledger, normalized size, ownership, deletion gate and
// marker in the same snapshot as the read. The fixture must remain frozen.
// Content pins identify the archived snapshot, not later out-of-band writes.
func (v packedBody) check(ctx context.Context, tx *sql.Tx, o BodyCheck) (shadowSource, error) {
	if !o.valid() || !v.item.valid() || v.key != bodyKey(o, v.item) {
		return shadowSource{}, errBodyMismatch
	}
	src, err := o.source(ctx, tx, v.item)
	if err != nil {
		return src, err
	}
	if src.bytes != v.size {
		return src, errBodyMismatch
	}
	return src, nil
}

func (v packedBody) open(ctx context.Context, tx *sql.Tx, o BodyCheck, chunks, views string) (*bodyWindow, error) {
	if _, err := v.check(ctx, tx, o); err != nil {
		return nil, err
	}
	return v.openChecked(ctx, tx, o, chunks, views, nil)
}

func (v packedBody) openChecked(ctx context.Context, tx *sql.Tx, o BodyCheck, chunks, views string, scratch *[6]shadowChunk) (*bodyWindow, error) {
	if v.key != bodyKey(o, v.item) || v.total > shadowComponentMax || v.size <= 0 || v.start < 0 || v.size > v.total-v.start {
		return nil, errBodyMismatch
	}
	if v.direct {
		return nil, errBodyMismatch
	}
	// Resolve the window and read its blocks in one round trip, while
	// matching the entire pinned descriptor before returning any bytes.
	q := "SELECT b.ordinal,b.data,b.digest FROM " + views + " v JOIN " + chunks + " b ON b.object_id=v.object_id " +
		"WHERE v.view_id=? AND v.object_id=? AND v.object_bytes=? AND v.byte_start=? AND v.field_bytes=? " +
		"AND b.ordinal BETWEEN ? AND ? ORDER BY b.ordinal LIMIT 6"
	fetch := shadowQueryChunks(ctx, tx, q, []any{v.key[:], v.object[:], v.total, v.start, v.size}, scratch)
	return &bodyWindow{ref: v, fetch: fetch}, nil
}

func (r *bodyWindow) page(offset int64, limit int) ([]byte, int64, error) {
	v := r.ref
	if offset < 0 || offset >= v.size || limit < 0 || limit > shadowRangeMax {
		return nil, 0, errBodyMismatch
	}
	if limit == 0 {
		limit = shadowRangeDefault
	}
	n := min(int64(limit), v.size-offset)
	data, next, err := readShadowRange(v.total, v.start+offset, int(n), r.fetch)
	if err != nil {
		return nil, 0, err
	}
	if next > v.start+v.size {
		return nil, 0, fmt.Errorf("range crosses body boundary")
	}
	return data, next - v.start, nil
}

// Read never exposes adjacent payload bytes when reading an attributes view.
func (r *bodyWindow) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(r.pending) == 0 {
		if r.offset == r.ref.size {
			return 0, io.EOF
		}
		data, next, err := r.page(r.offset, 0)
		if err != nil {
			return 0, err
		}
		r.pending, r.offset = data, next
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}
