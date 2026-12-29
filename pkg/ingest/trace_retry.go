package ingest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/go-sql-driver/mysql"
)

const retryEnv = "SIGNOZ_AIVISION_TRACE_RETRY_ENABLED"
const retryTable = "otlp_applied_versions"

// Match the physical upsert keys. Neither the timestamp nor the Agent is
// part of the primary key. A log UID may be shared across Trace IDs.
type deliveryKey struct{ org, space, trace, id string }

func (w traceDeletionWrite) deliveryKey(native bool) deliveryKey {
	if native {
		return deliveryKey{w.trace.OrgID, w.trace.SpaceID, w.trace.TraceID, w.span}
	}
	return deliveryKey{w.trace.OrgID, w.trace.SpaceID, "", fmt.Sprint(w.row[2])}
}

func traceRetryEnabled() (bool, error) {
	switch strings.TrimSpace(os.Getenv(retryEnv)) {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("%s must be true or false", retryEnv)
	}
}

// One opaque key per accepted version, independent of the request, ordering
// and encoding. No time-based expiry: a delayed retry must never resurrect a
// replaced value. The signal and the full normalized row (including trusted
// scope and logical primary key) define a version. No payload is copied here.
func ensureRetrySchema(ctx context.Context, db *sql.DB, prefix string) error {
	_, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+tableName(prefix, retryTable)+" (signal_type TINYINT NOT NULL, version_hash BINARY(32) NOT NULL, PRIMARY KEY(signal_type,version_hash))")
	return err
}

// The mapper owns each row throughout prepareWrites. Use its address to
// carry the pre-media fingerprint through filtering, never as the durable ID.
type deliveryVersions struct {
	snapshotTx *sql.Tx
	table      string
	signal     int
	packed     bool
	hashes     map[*any]string
}

func (ep *endpoint) deliveryVersions(native bool) *deliveryVersions {
	if !ep.traceRetry {
		return nil
	}
	d := &deliveryVersions{table: tableName(ep.cfg.TablePrefix, retryTable), signal: 1, packed: ep.receiptPack, hashes: make(map[*any]string)}
	if !native {
		d.signal = 2
	}
	return d
}

// Run after the ordered deletion locks, before any ownership, evidence,
// media, revision or projection writes. A blocked row never gets a receipt.
func (d *deliveryVersions) pending(ctx context.Context, tx *sql.Tx, writes []traceDeletionWrite) ([]traceDeletionWrite, error) {
	if d == nil {
		return writes, nil
	}
	keys := make([]string, 0, len(writes))
	seen := make(map[string]bool, len(writes))
	unique := writes[:0]
	for _, w := range writes {
		k := &w.row[0]
		hash := d.hashes[k] // W1 already produced the identical normalized fingerprint.
		if hash == "" {
			var err error
			hash, _, err = normalizedRowFacts(w.row)
			if err != nil {
				return nil, err
			}
			d.hashes[k] = hash
		}
		if seen[hash] {
			continue
		}
		keys = append(keys, hash)
		seen[hash] = true
		unique = append(unique, w)
	}
	slices.Sort(keys)
	for batch := range slices.Chunk(keys, traceCoordinationBatchSize) {
		if d.packed {
			if err := d.checkPacked(ctx, tx, batch, seen); err != nil {
				return nil, err
			}
			continue
		}
		args := []any{d.signal}
		for _, k := range batch {
			args = append(args, k)
		}
		rows, err := tx.QueryContext(ctx, "SELECT LOWER(HEX(version_hash)) FROM "+d.table+" WHERE signal_type=? AND version_hash IN ("+strings.TrimSuffix(strings.Repeat("UNHEX(?),", len(batch)), ",")+") ORDER BY version_hash FOR UPDATE", args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var key string
			if err = rows.Scan(&key); err != nil {
				rows.Close()
				return nil, err
			}
			delete(seen, key)
		}
		if err = rows.Err(); err != nil {
			return nil, err
		}
		if err = rows.Close(); err != nil {
			return nil, err
		}
	}
	live := unique[:0]
	for _, w := range unique {
		if seen[d.hashes[&w.row[0]]] {
			live = append(live, w)
		} else {
			delete(d.hashes, &w.row[0])
		}
	}

	return live, nil
}

var errRetryConflict = errors.New("concurrent OTLP delivery, retry")

func (d *deliveryVersions) record(ctx context.Context, tx *sql.Tx, rows [][]any) error {
	if d == nil {
		return nil
	}
	keys := make([]string, 0, len(rows))
	for _, row := range rows {
		hash := d.hashes[&row[0]]
		if hash == "" {
			return errors.New("missing OTLP version")
		}
		keys = append(keys, hash)
	}
	slices.Sort(keys)
	for batch := range slices.Chunk(keys, traceCoordinationBatchSize) {
		args := make([]any, 0, 2*len(batch))
		for _, k := range batch {
			args = append(args, d.signal, k)
		}
		// A unique-key race aborts the entire transaction. Never INSERT IGNORE
		// followed by an unconditional upsert, even under READ COMMITTED.
		columns, values := "(signal_type,version_hash)", "(?,UNHEX(?)),"
		if d.packed {
			columns, values = "(signal_type,receipt_key,packed)", "(?,UNHEX(?),''),"
		}
		_, err := tx.ExecContext(ctx, "INSERT INTO "+d.table+" "+columns+" VALUES "+strings.TrimSuffix(strings.Repeat(values, len(batch)), ","), args...)
		if err != nil {
			var dbErr *mysql.MySQLError
			if errors.As(err, &dbErr) && dbErr.Number == 1062 {
				return errRetryConflict
			}
			return err
		}
	}
	return nil
}
