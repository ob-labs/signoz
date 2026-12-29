package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
)

const (
	receiptPackEnv  = "SIGNOZ_AIVISION_TRACE_RECEIPT_PACK_ENABLED"
	receiptPageSize = 128
	receiptSuffix   = 31
	receiptHeader   = sha256.Size + 2
)

var errReceiptFormat = errors.New("incompatible or incomplete OTLP receipt storage")
var receiptBits = [...]int{8, 10, 12, 16, 20, 24}

func receiptPackEnabled(retry bool) (bool, error) {
	switch strings.TrimSpace(os.Getenv(receiptPackEnv)) {
	case "", "false":
		return false, nil
	case "true":
		if retry {
			return true, nil
		}
		return false, fmt.Errorf("%s requires %s", receiptPackEnv, retryEnv)
	default:
		return false, fmt.Errorf("%s must be true or false", receiptPackEnv)
	}
}

// V2 intentionally has no version_hash. An earlier retry-enabled writer
// cannot read a V2 prefix as an empty V1 history.
func receiptFormat(ctx context.Context, db *sql.DB, prefix string) (int, error) {
	if !tablePrefixPattern.MatchString(prefix) {
		return 0, errReceiptFormat
	}
	name := prefix + "_" + retryTable
	rows, err := db.QueryContext(ctx, "SELECT COLUMN_NAME,DATA_TYPE,COALESCE(CHARACTER_MAXIMUM_LENGTH,0),IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? ORDER BY ORDINAL_POSITION", name)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var col, kind, nullable string
		var width int
		if err := rows.Scan(&col, &kind, &width, &nullable); err != nil {
			return 0, err
		}
		if nullable != "NO" {
			return 0, errReceiptFormat
		}
		columns = append(columns, fmt.Sprintf("%s:%s:%d", col, strings.ToLower(kind), width))
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	var format int
	var key string
	switch strings.Join(columns, ",") {
	case "":
		return 0, nil
	case "signal_type:tinyint:0,version_hash:binary:32":
		format, key = 1, "version_hash"
	case "signal_type:tinyint:0,receipt_key:varbinary:32,packed:varbinary:4002":
		format, key = 2, "receipt_key"
	default:
		return 0, errReceiptFormat
	}
	var n, valid int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(SUM(CASE WHEN INDEX_NAME='PRIMARY' AND SUB_PART IS NULL AND ((SEQ_IN_INDEX=1 AND COLUMN_NAME='signal_type') OR (SEQ_IN_INDEX=2 AND COLUMN_NAME=?)) THEN 1 ELSE 0 END),0) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND NON_UNIQUE=0", key, name).Scan(&n, &valid)
	if err != nil {
		return 0, err
	}
	if n != 2 || valid != 2 {
		return 0, errReceiptFormat
	}
	return format, nil
}

func configureReceipts(ctx context.Context, db *sql.DB, prefix string, retry, pack bool) error {
	if pack {
		if !retry {
			return errReceiptFormat
		}
		return ensurePackedReceiptSchema(ctx, db, prefix)
	}
	format, err := receiptFormat(ctx, db, prefix)
	if err != nil {
		return err
	}
	if format == 2 {
		return fmt.Errorf("%w: V2 requires %s and %s", errReceiptFormat, retryEnv, receiptPackEnv)
	}
	if retry && format == 0 {
		if err := ensureRetrySchema(ctx, db, prefix); err != nil {
			return err
		}
		format, err = receiptFormat(ctx, db, prefix)
		if err != nil {
			return err
		}
		if format != 1 {
			return errReceiptFormat
		}
	}
	return nil
}

func ensurePackedReceiptSchema(ctx context.Context, db *sql.DB, prefix string) error {
	format, err := receiptFormat(ctx, db, prefix)
	if err != nil {
		return err
	}
	table := tableName(prefix, retryTable)
	if format == 1 {
		return fmt.Errorf("%w: V2 needs a new isolated prefix", errReceiptFormat)
	}
	if format == 2 {
		// Fixed-size startup probe. Do not silently repair lost synchronization rows.
		for signal := 1; signal <= 2; signal++ {
			args := []any{signal}
			for i := range 256 {
				args = append(args, []byte{byte(i)})
			}
			var count int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE signal_type=? AND receipt_key IN ("+receiptPlaceholders(256)+")", args...).Scan(&count); err != nil {
				return err
			}
			if count != 256 {
				return errReceiptFormat
			}
		}
		return nil
	}
	if err := rejectExistingRaw(ctx, db, prefix); err != nil {
		return err
	}
	if _, err = db.ExecContext(ctx, "CREATE TABLE "+table+" (signal_type TINYINT NOT NULL,receipt_key VARBINARY(32) NOT NULL,packed VARBINARY(4002) NOT NULL, PRIMARY KEY(signal_type,receipt_key))"); err != nil {
		return err
	}
	// A non-retry writer can create raw tables between the first probe
	// and our DDL. Leave the uninitialized table fenced on conflict.
	if err := rejectExistingRaw(ctx, db, prefix); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for signal := 1; signal <= 2; signal++ {
		for start := 0; start < 256; start += 128 {
			args := make([]any, 0, 384)
			for i := start; i < start+128; i++ {
				k := string([]byte{byte(i)})
				args = append(args, signal, []byte(k), (&receiptPage{}).encode(signal, k))
			}
			if _, err = tx.ExecContext(ctx, "INSERT INTO "+table+" (signal_type,receipt_key,packed) VALUES "+strings.TrimSuffix(strings.Repeat("(?,?,?),", 128), ","), args...); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func rejectExistingRaw(ctx context.Context, db *sql.DB, prefix string) error {
	var existing int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (?,?)", prefix+"_traces", prefix+"_logs").Scan(&existing); err != nil {
		return err
	}
	if existing != 0 {
		return fmt.Errorf("%w: existing raw prefix", errReceiptFormat)
	}
	return nil
}

func receiptPlaceholders(n int) string { return strings.TrimSuffix(strings.Repeat("?,", n), ",") }

// A permanent 8-bit root also serves as a row lock. Additional pages have
// a four-byte key (first byte, bit count, masked second and third bytes).
// Every page stores all remaining 248 bits verbatim. A parent bitmap makes
// a missing referenced child a hard failure, never a false negative.
type receiptPage struct {
	children uint16
	suffixes []string
}

func receiptPath(hash string) [len(receiptBits)]string {
	var keys [len(receiptBits)]string
	keys[0] = hash[:1]
	bits := uint16(hash[1])<<8 | uint16(hash[2])
	for i, n := range receiptBits[1:] {
		value := bits & (0xffff << (24 - n))
		keys[i+1] = string([]byte{hash[0], byte(n), byte(value >> 8), byte(value)})
	}
	return keys
}

func childBit(key string, level int) uint16 {
	shift := 24 - receiptBits[level]
	mask := (1 << (receiptBits[level] - receiptBits[level-1])) - 1
	return 1 << ((int(key[2])<<8 | int(key[3])) >> shift & mask)
}

func (p *receiptPage) encode(signal int, key string) []byte {
	b := make([]byte, receiptHeader, receiptHeader+len(p.suffixes)*receiptSuffix)
	binary.BigEndian.PutUint16(b[sha256.Size:], p.children)
	for _, s := range p.suffixes {
		b = append(b, s...)
	}
	h := sha256.New()
	h.Write([]byte{byte(signal), byte(len(key))})
	h.Write([]byte(key))
	h.Write(b[sha256.Size:])
	h.Sum(b[:0])
	return b
}

func decodeReceiptPage(signal int, key string, b []byte) (*receiptPage, error) {
	if (len(key) != 1 && len(key) != 4) || len(b) < receiptHeader || (len(b)-receiptHeader)%receiptSuffix != 0 || len(b) > receiptHeader+receiptPageSize*receiptSuffix {
		return nil, errReceiptFormat
	}
	level := 0
	if len(key) == 4 {
		level = slices.Index(receiptBits[:], int(key[1]))
		if level <= 0 || receiptPath(key[:1] + key[2:])[level] != key || len(b) == receiptHeader {
			return nil, errReceiptFormat
		}
	}
	p := &receiptPage{children: binary.BigEndian.Uint16(b[sha256.Size:])}
	for i := receiptHeader; i < len(b); i += receiptSuffix {
		s := string(b[i : i+receiptSuffix])
		if len(p.suffixes) > 0 && p.suffixes[len(p.suffixes)-1] >= s {
			return nil, errReceiptFormat
		}
		if level > 0 && receiptPath(key[:1] + s[:2])[level] != key {
			return nil, errReceiptFormat
		}
		p.suffixes = append(p.suffixes, s)
	}
	if p.children != 0 && (level == len(receiptBits)-1 || len(p.suffixes) != receiptPageSize || int(p.children) >= (1<<(1<<(receiptBits[level+1]-receiptBits[level])))) {
		return nil, errReceiptFormat
	}
	if string(p.encode(signal, key)[:sha256.Size]) != string(b[:sha256.Size]) {
		return nil, errReceiptFormat
	}
	return p, nil
}

type receiptPages map[string]*receiptPage

// Fetch the hot key and every possible page in ONE statement. The W1 trial
// has locked the destination Trace, serializing all writes of that version.
// Its READ COMMITTED statement observes a committed receipt either before
// or after an atomic pack, even when the packer currently owns the bucket.
// A second SELECT or a transaction-old snapshot could miss a moved key.
// Packers and other deliveries retain the permanent root lock.
func (d *deliveryVersions) loadPages(ctx context.Context, tx *sql.Tx, hashes []string, includeHot bool) (receiptPages, map[string]bool, error) {
	keys := make([]string, 0, len(hashes)*(len(receiptBits)+1))
	for _, hash := range hashes {
		path := receiptPath(hash)
		keys = append(keys, path[:]...)
		if includeHot {
			keys = append(keys, hash)
		}
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	args := []any{d.signal}
	for _, k := range keys {
		args = append(args, []byte(k))
	}
	q := "SELECT receipt_key,packed FROM " + d.table + " WHERE signal_type=? AND receipt_key IN (" + receiptPlaceholders(len(keys)) + ") ORDER BY receipt_key"
	if !includeHot || d.snapshotTx != tx || d.signal != 1 {
		q += " FOR UPDATE"
	}
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	pages, hot := receiptPages{}, map[string]bool{}
	for rows.Next() {
		var k string
		var body []byte
		if err := rows.Scan(&k, &body); err != nil {
			return nil, nil, err
		}
		if len(k) == sha256.Size {
			if len(body) != 0 {
				return nil, nil, errReceiptFormat
			}
			hot[k] = true
			continue
		}
		p, err := decodeReceiptPage(d.signal, k, body)
		if err != nil {
			return nil, nil, err
		}
		pages[k] = p
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return pages, hot, nil
}

func (pages receiptPages) contains(hash string) (bool, error) {
	found := false
	var parent *receiptPage
	for i, key := range receiptPath(hash) {
		p := pages[key]
		required := i == 0 || parent != nil && parent.children&childBit(key, i) != 0
		if (p != nil) != required {
			return false, errReceiptFormat
		}
		if p != nil {
			if _, ok := slices.BinarySearch(p.suffixes, hash[1:]); ok {
				if found {
					return false, errReceiptFormat
				}
				found = true
			}
		}
		parent = p
	}
	return found, nil
}

func (d *deliveryVersions) checkPacked(ctx context.Context, tx *sql.Tx, keys []string, seen map[string]bool) error {
	hashes := make([]string, len(keys))
	for i, k := range keys {
		h, err := hex.DecodeString(k)
		if err != nil || len(h) != sha256.Size {
			return errReceiptFormat
		}
		hashes[i] = string(h)
	}
	pages, hot, err := d.loadPages(ctx, tx, hashes, true)
	if err != nil {
		return err
	}
	for i, hash := range hashes {
		cold, err := pages.contains(hash)
		if err != nil {
			return err
		}
		if cold && hot[hash] {
			return errReceiptFormat
		}
		if cold || hot[hash] {
			delete(seen, keys[i])
		}
	}
	return nil
}

// A full path is not an eviction policy. Keep that exact hash in the hot
// index. An overflow cannot force us to evict a sibling or rewrite the path.
func (pages receiptPages) add(hash string, dirty map[string]bool) (bool, error) {
	found, err := pages.contains(hash)
	if err != nil || found {
		return false, errReceiptFormat
	}
	path := receiptPath(hash)
	for i, key := range path {
		p := pages[key]
		if p == nil {
			p = &receiptPage{}
			pages[key] = p
			parent := path[i-1]
			pages[parent].children |= childBit(key, i)
			dirty[parent] = true
		}
		if len(p.suffixes) == receiptPageSize {
			continue
		}
		j, _ := slices.BinarySearch(p.suffixes, hash[1:])
		p.suffixes = slices.Insert(p.suffixes, j, hash[1:])
		dirty[key] = true
		return true, nil
	}
	return false, nil
}

// PackTraceReceipts moves up to 128 hot hashes into exact pages in one
// transaction. Signal 1 is Spans, 2 is logs. A caller schedules the next
// bucket and controls the context deadline. This is never a request hook.
func PackTraceReceipts(ctx context.Context, db *sql.DB, prefix string, signal int, bucket byte) (int, error) {
	if !tablePrefixPattern.MatchString(prefix) || signal < 1 || signal > 2 {
		return 0, errReceiptFormat
	}
	table := tableName(prefix, retryTable)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var root []byte
	if err := tx.QueryRowContext(ctx, "SELECT packed FROM "+table+" WHERE signal_type=? AND receipt_key=? FOR UPDATE", signal, []byte{bucket}).Scan(&root); err != nil {
		return 0, err
	}
	if _, err := decodeReceiptPage(signal, string([]byte{bucket}), root); err != nil {
		return 0, err
	}
	// Skip any fully saturated 24-bit paths so the next call still progresses.
	lo, hi := []byte{bucket}, []byte{bucket}
	for range 31 {
		lo = append(lo, 0)
		hi = append(hi, 255)
	}
	q := "SELECT h.receipt_key,h.packed FROM " + table + " h WHERE h.signal_type=? AND h.receipt_key BETWEEN ? AND ? AND OCTET_LENGTH(h.receipt_key)=32" +
		" AND NOT EXISTS (SELECT 1 FROM " + table + " p WHERE p.signal_type=h.signal_type AND p.receipt_key=CONCAT(LEFT(h.receipt_key,1),X'18',SUBSTRING(h.receipt_key,2,2)) AND OCTET_LENGTH(p.packed)=4002)" +
		" ORDER BY h.receipt_key LIMIT 128 FOR UPDATE"
	rows, err := tx.QueryContext(ctx, q, signal, lo, hi)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var hashes []string
	for rows.Next() {
		var k, body string
		if err := rows.Scan(&k, &body); err != nil {
			return 0, err
		}
		if len(k) != 32 || k[0] != bucket || body != "" {
			return 0, errReceiptFormat
		}
		hashes = append(hashes, k)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(hashes) == 0 {
		return 0, nil
	}
	d := deliveryVersions{table: table, signal: signal, packed: true}
	pages, _, err := d.loadPages(ctx, tx, hashes, false)
	if err != nil {
		return 0, err
	}
	dirty := map[string]bool{}
	moved := []any{signal}
	for _, h := range hashes {
		ok, err := pages.add(h, dirty)
		if err != nil {
			return 0, err
		}
		if ok {
			moved = append(moved, []byte(h))
		}
	}
	if len(moved) == 1 {
		return 0, nil
	}
	keys := make([]string, 0, len(dirty))
	for k := range dirty {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var args []any
	for _, k := range keys {
		args = append(args, signal, []byte(k), pages[k].encode(signal, k))
	}
	q = "INSERT INTO " + table + " (signal_type,receipt_key,packed) VALUES " + strings.TrimSuffix(strings.Repeat("(?,?,?),", len(keys)), ",") + " ON DUPLICATE KEY UPDATE packed=VALUES(packed)"
	if _, err := tx.ExecContext(ctx, q, args...); err != nil {
		return 0, err
	}
	// Even non-strict SQL can report success after truncation. Compare the
	// exact bytes in this transaction before deleting any point receipts.
	probe := []any{signal}
	for _, k := range keys {
		probe = append(probe, []byte(k))
	}
	stored, err := tx.QueryContext(ctx, "SELECT receipt_key,packed FROM "+table+" WHERE signal_type=? AND receipt_key IN ("+receiptPlaceholders(len(keys))+") ORDER BY receipt_key FOR UPDATE", probe...)
	if err != nil {
		return 0, err
	}
	defer stored.Close()
	i := 0
	for stored.Next() {
		var k string
		var value []byte
		if err := stored.Scan(&k, &value); err != nil {
			return 0, err
		}
		if i >= len(keys) || k != keys[i] || !bytes.Equal(value, args[i*3+2].([]byte)) {
			return 0, errReceiptFormat
		}
		i++
	}
	if err := stored.Err(); err != nil {
		return 0, err
	}
	if i != len(keys) {
		return 0, errReceiptFormat
	}
	n := len(moved) - 1
	result, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE signal_type=? AND receipt_key IN ("+receiptPlaceholders(n)+")", moved...)
	if err != nil {
		return 0, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if count != int64(n) {
		return 0, errReceiptFormat
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

// ReadTraceReceipts is an offline equivalence check. One consistent SELECT
// reads the complete signal, including cold pages, or fails at the caller's
// limit. The returned sorted hashes are sensitive operational metadata.
func ReadTraceReceipts(ctx context.Context, db *sql.DB, prefix string, signal, limit int) ([]string, error) {
	if signal < 1 || signal > 2 || limit < 1 || limit > 4_000_000 {
		return nil, errReceiptFormat
	}
	format, err := receiptFormat(ctx, db, prefix)
	if err != nil {
		return nil, err
	}
	if format == 0 {
		return nil, errReceiptFormat
	}
	cols := "version_hash,''"
	if format == 2 {
		cols = "receipt_key,packed"
	}
	rows, err := db.QueryContext(ctx, "SELECT "+cols+" FROM "+tableName(prefix, retryTable)+" WHERE signal_type=? LIMIT ?", signal, limit+257)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	masks, children := map[string]uint16{}, map[string]uint16{}
	var hashes []string
	roots := 0
	for rows.Next() {
		var key string
		var body []byte
		if err := rows.Scan(&key, &body); err != nil {
			return nil, err
		}
		if len(key) == 32 {
			if len(body) > 0 {
				return nil, errReceiptFormat
			}
			hashes = append(hashes, hex.EncodeToString([]byte(key)))
		} else {
			if format != 2 {
				return nil, errReceiptFormat
			}
			p, err := decodeReceiptPage(signal, key, body)
			if err != nil {
				return nil, err
			}
			masks[key] = p.children
			if len(key) == 1 {
				roots++
			} else {
				i := slices.Index(receiptBits[:], int(key[1]))
				parent := receiptPath(key[:1] + key[2:])[i-1]
				children[parent] |= childBit(key, i)
			}
			for _, suffix := range p.suffixes {
				hashes = append(hashes, hex.EncodeToString([]byte(key[:1]+suffix)))
			}
		}
		if len(hashes) > limit {
			return nil, errors.New("receipt verification limit exceeded")
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if format == 2 && roots != 256 {
		return nil, errReceiptFormat
	}
	for k, mask := range masks {
		if children[k] != mask {
			return nil, errReceiptFormat
		}
		delete(children, k)
	}
	if len(children) > 0 {
		return nil, errReceiptFormat
	}
	slices.Sort(hashes)
	if len(slices.Compact(hashes)) != len(hashes) {
		return nil, errReceiptFormat
	}
	return hashes, nil
}
