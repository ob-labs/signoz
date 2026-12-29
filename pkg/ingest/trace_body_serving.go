package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
)

// BodySpan identifies one already authorized source row. The service sets
// the table prefix and validates the request scope before any pair lookup.
type BodySpan struct {
	Prefix, Org, Space, Agent, User, Product, Trace, Span string
}

var (
	// ErrBodyNotPrepared permits a bounded original read in the same snapshot.
	ErrBodyNotPrepared = errors.New("body pair not prepared")
	// ErrBodyUnavailable forbids fallback, including on a partially present pair.
	ErrBodyUnavailable = errors.New("body pair unavailable")
	bodyTrialWriters   atomic.Int64
)

// BodyWriteActive reports local write pressure only. It does not reserve a slot.
func BodyWriteActive() bool {
	return len(w1Admissions) > 0 || bodyTrialWriters.Load() > 0
}

const (
	bodyBlocks = "trace_body_blocks"
	bodyViews  = "trace_body_views"
)

// CreateBodyTrial is an explicit fixture operation for an isolated disposable
// database. Neither service initialization nor request processing creates tables.
func CreateBodyTrial(ctx context.Context, db *sql.DB, prefix string) error {
	if !tablePrefixPattern.MatchString(prefix) {
		return ErrBodyUnavailable
	}
	return createBodyTables(ctx, db, prefix, bodyLayout{}, "PRIMARY KEY(object_id,ordinal))")
}

func createBodyTables(ctx context.Context, db *sql.DB, prefix string, layout bodyLayout, tail string) error {
	_, err := db.ExecContext(ctx, "CREATE TABLE "+layout.blocks(prefix)+" (object_id BINARY(32) NOT NULL,ordinal INT UNSIGNED NOT NULL,data MEDIUMBLOB NOT NULL,digest BINARY(32) NOT NULL,"+bodyLineageDDL+","+tail)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, "CREATE TABLE "+layout.views(prefix)+" (view_id BINARY(32) PRIMARY KEY,object_id BINARY(32) NOT NULL,object_bytes BIGINT NOT NULL,byte_start BIGINT NOT NULL,field_bytes BIGINT NOT NULL,"+bodyLineageDDL+")")
	return err
}

func bodyTableAbsent(err error) bool {
	var e *mysql.MySQLError
	return errors.As(err, &e) && e.Number == 1146
}

// A missing authorization fact is a refusal. Preserve operational failures
// so a timeout cannot turn into a "not found" response or a raw retry.
func bodySourceError(err error) error {
	if errors.Is(err, sql.ErrNoRows) || bodyTableAbsent(err) {
		return ErrBodyUnavailable
	}
	return err
}

// A ledger miss is distinct from a conflicting owner. A missing ledger
// cannot clear an existing deletion gate or marker.
func (s BodySpan) scope(ctx context.Context, tx *sql.Tx) (BodyCheck, error) {
	o := BodyCheck{Prefix: s.Prefix, Org: s.Org, Space: s.Space, Agent: s.Agent, User: s.User, Product: s.Product,
		Items: []BodyCheckItem{{Trace: s.Trace, Span: s.Span, Field: "attributes", Revision: 1}}}
	item := &o.Items[0]
	if !o.valid() || !item.valid() {
		return o, ErrBodyUnavailable
	}
	var agent, user, product string
	err := tx.QueryRowContext(ctx, "SELECT write_revision,agent_uuid,user_id,agent_product FROM "+tableName(s.Prefix, w1TraceTable)+" WHERE "+storedDeletionTraceWhere,
		s.Org, s.Space, s.Trace, s.Org, s.Space, s.Trace).Scan(&item.Revision, &agent, &user, &product)
	if errors.Is(err, sql.ErrNoRows) || bodyTableAbsent(err) {
		store := newTraceDeletionStore(nil, s.Prefix, "")
		gate, e := store.traceFence(ctx, tx, deletionAgent{s.Org, s.Space, s.Agent}, false)
		if e != nil {
			return o, bodySourceError(e)
		}
		if gate.blocks(s.Trace) {
			return o, ErrBodyUnavailable
		}
		prior, e := store.readOwnership(ctx, tx, traceSourceKey{s.Org, s.Space, s.Trace}, false)
		if e != nil {
			return o, bodySourceError(e)
		}
		if prior.SourceID != "" && (!prior.Native || len(prior.Owners) != 1 || prior.Owners[0] != s.Agent) {
			return o, ErrBodyUnavailable
		}
		var stamp string
		query := "SELECT " + w1BoundedResource + " FROM " + spansTable(s.Prefix) + " WHERE " + storedDeletionTraceWhere +
			" AND span_id=? AND BINARY span_id=BINARY ? AND BINARY user_id=BINARY ? AND BINARY agent_product=BINARY ?" +
			" AND NOT EXISTS (SELECT 1 FROM " + store.table(markerDeletionTable) + " WHERE " + deletionTraceWhere + ")"
		e = tx.QueryRowContext(ctx, query, s.Org, s.Space, s.Trace, s.Org, s.Space, s.Trace, s.Span, s.Span, s.User, s.Product, s.Org, s.Space, s.Trace).Scan(&stamp)
		if e != nil {
			return o, bodySourceError(e)
		}
		scope := W1ReconcileOptions{Org: s.Org, Space: s.Space}
		if !scope.sameOwner(stamp, w1Owner{s.Agent, s.User, s.Product}) {
			return o, ErrBodyUnavailable
		}
		if _, e = s.checkOrigin(ctx, tx, prior, stamp); e != nil {
			return o, e
		}
		return o, s.checkUntrackedBody(ctx, tx)
	}
	if err != nil {
		return o, err
	}
	if item.Revision == 0 || agent != s.Agent || user != s.User || product != s.Product {
		return o, ErrBodyUnavailable
	}
	return o, nil
}

// Without a W1 revision no digest key can prove absence. Check both
// reverse indexes in each layout before permitting an original read.
func (s BodySpan) checkUntrackedBody(ctx context.Context, tx *sql.Tx) error {
	for _, layout := range []bodyLayout{{}, {dated: true}} {
		absent := 0
		for _, table := range []string{layout.views(s.Prefix), layout.blocks(s.Prefix)} {
			var one int
			q := "SELECT 1 FROM " + table + " WHERE " + deletionTraceWhere + " AND span_id=? LIMIT 1"
			err := tx.QueryRowContext(ctx, q, s.Org, s.Space, s.Trace, s.Span).Scan(&one)
			switch {
			case err == nil:
				return ErrBodyUnavailable
			case bodyTableAbsent(err):
				absent++
			case !errors.Is(err, sql.ErrNoRows):
				return err
			}
		}
		if absent == 1 {
			return ErrBodyUnavailable
		}
	}
	return ErrBodyNotPrepared
}

// PublishBodyTrial commits both views and their blocks together, one Span at
// a time. Only the offline trial runner calls this on a frozen source.
func PublishBodyTrial(ctx context.Context, db *sql.DB, s BodySpan) error {
	return publishBodyTrial(ctx, db, s, bodyLayout{})
}

func publishBodyTrial(ctx context.Context, db *sql.DB, s BodySpan, layout bodyLayout) error {
	// Include time waiting for the preparation connection in write pressure.
	bodyTrialWriters.Add(1)
	defer bodyTrialWriters.Add(-1)
	job, err := PrepareBodyTrial(ctx, db, s, layout.dated)
	if err != nil {
		return err
	}
	return job.Publish(ctx, db)
}

// ReadBodyPair verifies an entire pair within the caller's repeatable-read
// transaction. A current source digest is required even at the same W1
// revision, so an out-of-band edit of identical length cannot select old data.
func ReadBodyPair(ctx context.Context, tx *sql.Tx, s BodySpan) (attributes, payload string, err error) {
	return ReadBodyPairMeasured(ctx, tx, s, nil)
}

// BodyReadTimings records elapsed time for one call. Blocks includes transfer,
// reconstruction and verification for all objects. Extract is only used when
// the attributes are a verified slice of the payload.
type BodyReadTimings struct {
	Scope, Source, Hash, Views, Blocks, Extract time.Duration
}

// ReadBodyPairMeasured resets times before reading and records each attempted
// stage even on failure. Passing nil skips all clock reads.
func ReadBodyPairMeasured(ctx context.Context, tx *sql.Tx, s BodySpan, times *BodyReadTimings) (attributes, payload string, err error) {
	return readBodyPair(ctx, tx, s, times, bodyLayout{})
}

func readBodyPair(ctx context.Context, tx *sql.Tx, s BodySpan, times *BodyReadTimings, layout bodyLayout) (attributes, payload string, err error) {
	var begin time.Time
	if times != nil {
		*times = BodyReadTimings{}
		begin = time.Now()
	}
	o, err := s.scope(ctx, tx)
	if times != nil {
		times.Scope = time.Since(begin)
	}
	if err != nil {
		return "", "", err
	}
	item := o.Items[0]
	if times != nil {
		begin = time.Now()
	}
	source, err := o.source(ctx, tx, item)
	if times != nil {
		times.Source = time.Since(begin)
	}
	if err != nil {
		return "", "", bodySourceError(err)
	}
	if _, err = s.checkOrigin(ctx, tx, source.owner, source.stamp); err != nil {
		return "", "", err
	}
	if source.bytes < 1 || source.bytes > shadowComponentMax {
		return "", "", ErrBodyUnavailable
	}
	var n int64
	var a, p []byte
	if times != nil {
		begin = time.Now()
	}
	err = tx.QueryRowContext(ctx, "SELECT OCTET_LENGTH(payload),UNHEX(SHA2(attributes,256)),UNHEX(SHA2(payload,256))"+source.sql+" AND OCTET_LENGTH(payload) BETWEEN 1 AND ?", append(source.args, shadowComponentMax)...).Scan(&n, &a, &p)
	if times != nil {
		times.Hash = time.Since(begin)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", ErrBodyUnavailable
	}
	if err != nil {
		return "", "", err
	}
	if len(a) != sha256.Size || len(p) != sha256.Size || n < 1 || n > shadowComponentMax {
		return "", "", ErrBodyUnavailable
	}
	item.SHA256 = hex.EncodeToString(a)
	attrKey := bodyKey(o, item)
	item.Field, item.SHA256 = "payload", hex.EncodeToString(p)
	payloadKey := bodyKey(o, item)
	if times != nil {
		begin = time.Now()
	}
	binding := bodyLineage{s, source.owner.SourceID, source.owner.Epoch, item.Revision}
	shared, err := readBodyViews(ctx, tx, layout, binding, attrKey, payloadKey, source.bytes, n)
	if err == nil && !binding.current(newTraceDeletionStore(nil, s.Prefix, ""), source.owner) {
		err = ErrBodyUnavailable
	}
	if times != nil {
		times.Views = time.Since(begin)
	}
	if err != nil {
		return "", "", err
	}
	if times != nil {
		begin = time.Now()
	}
	var day string
	if layout.dated {
		day = spanDay(source.timestamp)
	}
	payload, err = readBoundBodyObject(ctx, tx, s.Prefix, day, payloadKey, n, p, &binding)
	if times != nil {
		times.Blocks = time.Since(begin)
	}
	if err != nil {
		return "", "", err
	}
	if times != nil {
		begin = time.Now()
	}
	if shared {
		start := int64(len(attrPrefix))
		attributes = payload[start : start+source.bytes]
		digest := sha256.Sum256([]byte(attributes))
		if times != nil {
			times.Extract = time.Since(begin)
		}
		if !bytes.Equal(digest[:], a) {
			return "", "", ErrBodyUnavailable
		}
	} else {
		attributes, err = readBoundBodyObject(ctx, tx, s.Prefix, day, attrKey, source.bytes, a, &binding)
		if times != nil {
			times.Blocks += time.Since(begin)
		}
		if err != nil {
			return "", "", err
		}
	}
	return attributes, payload, nil
}

// Only the payload may own a shared attributes window. Check the complete
// reference before using an object key or taking a substring.
func readBodyViews(ctx context.Context, tx *sql.Tx, layout bodyLayout, binding bodyLineage, a, p [32]byte, attrBytes, payloadBytes int64) (bool, error) {
	prefix := binding.span.Prefix
	rows, err := tx.QueryContext(ctx, "SELECT view_id,object_id,object_bytes,byte_start,field_bytes,("+bodyLineageMatch+") FROM "+layout.views(prefix)+" WHERE view_id IN (?,?) LIMIT 3", append(binding.args(), a[:], p[:])...)
	if bodyTableAbsent(err) {
		return false, layout.checkMiss(ctx, tx, prefix, a, p, true)
	}
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var attr, payload, shared bool
	for rows.Next() {
		var id, object []byte
		var total, start, size int64
		var valid bool
		if err := rows.Scan(&id, &object, &total, &start, &size, &valid); err != nil {
			return false, err
		}
		if !valid {
			return false, ErrBodyUnavailable
		}
		switch {
		case bytes.Equal(id, p[:]) && !payload:
			if !bytes.Equal(object, p[:]) || total != payloadBytes || start != 0 || size != payloadBytes {
				return false, ErrBodyUnavailable
			}
			payload = true
		case bytes.Equal(id, a[:]) && !attr:
			if size != attrBytes {
				return false, ErrBodyUnavailable
			}
			shared = bytes.Equal(object, p[:]) && total == payloadBytes && start == int64(len(attrPrefix)) && size <= total-start
			if !shared && (!bytes.Equal(object, a[:]) || total != attrBytes || start != 0) {
				return false, ErrBodyUnavailable
			}
			attr = true
		default:
			return false, ErrBodyUnavailable
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if !attr && !payload {
		return false, layout.checkMiss(ctx, tx, prefix, a, p, false)
	}
	if !attr || !payload {
		return false, ErrBodyUnavailable
	}
	return shared, nil
}

// A missing half of a layout, or blocks without their views, is not a
// cache miss. Only a wholly absent layout or pair allows bounded fallback.
func (l bodyLayout) checkMiss(ctx context.Context, tx *sql.Tx, prefix string, a, p [32]byte, viewsAbsent bool) error {
	var one int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+l.blocks(prefix)+" WHERE object_id IN (?,?) LIMIT 1", a[:], p[:]).Scan(&one)
	if (viewsAbsent && bodyTableAbsent(err)) || (!viewsAbsent && errors.Is(err, sql.ErrNoRows)) {
		return ErrBodyNotPrepared
	}
	if err == nil {
		return ErrBodyUnavailable
	}
	return bodySourceError(err)
}

// Stream one bounded object in ordinal order. A valid per-block checksum
// cannot replace the digest of the current original column.
func readBodyObject(ctx context.Context, tx *sql.Tx, prefix, day string, key [32]byte, size int64, digest []byte) (string, error) {
	return readBoundBodyObject(ctx, tx, prefix, day, key, size, digest, nil)
}

func readBoundBodyObject(ctx context.Context, tx *sql.Tx, prefix, day string, key [32]byte, size int64, digest []byte, binding *bodyLineage) (string, error) {
	layout := bodyLayout{dated: day != ""}
	query := "SELECT ordinal,LEFT(data,?),digest FROM " + layout.blocks(prefix) + " WHERE object_id=?"
	args := []any{shadowChunkBytes + 1, key[:]}
	if layout.dated {
		query += " AND span_day=?"
		args = append(args, day)
	}
	if binding != nil {
		query += " AND " + bodyLineageMatch
		args = append(args, binding.args()...)
	}
	args = append(args, (size+shadowChunkBytes-1)/shadowChunkBytes+1)
	rows, err := tx.QueryContext(ctx, query+" ORDER BY ordinal LIMIT ?", args...)
	if bodyTableAbsent(err) {
		return "", ErrBodyUnavailable
	}
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var buf strings.Builder
	buf.Grow(int(size))
	h := sha256.New()
	var next int64
	for rows.Next() {
		var ordinal int64
		var data, checksum sql.RawBytes
		if err := rows.Scan(&ordinal, &data, &checksum); err != nil {
			return "", err
		}
		remaining := size - int64(buf.Len())
		if ordinal != next || remaining <= 0 || int64(len(data)) != min(int64(shadowChunkBytes), remaining) {
			return "", ErrBodyUnavailable
		}
		sum := sha256.Sum256(data)
		if !bytes.Equal(sum[:], checksum) {
			return "", ErrBodyUnavailable
		}
		h.Write(data)
		buf.Write(data)
		next++
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if int64(buf.Len()) != size || !bytes.Equal(h.Sum(nil), digest) {
		return "", ErrBodyUnavailable
	}
	return buf.String(), nil
}
