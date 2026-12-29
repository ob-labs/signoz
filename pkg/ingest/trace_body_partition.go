package ingest

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// Keep the view index independent of physical placement. A missing block in
// the verified day's partition must never look like an unpublished pair.
type bodyLayout struct{ dated bool }

func (l bodyLayout) blocks(prefix string) string {
	if l.dated {
		return tableName(prefix, bodyBlocks+"_day")
	}
	return tableName(prefix, bodyBlocks)
}
func (l bodyLayout) views(prefix string) string {
	if l.dated {
		return tableName(prefix, bodyViews+"_day")
	}
	return tableName(prefix, bodyViews)
}

// Span timestamps are unsigned nanoseconds. Divide before converting to
// signed seconds so that timestamps after 2262 do not wrap.
func spanDay(ns uint64) string {
	return time.Unix(int64(ns/1_000_000_000), 0).UTC().Format(time.DateOnly)
}

// CreateDatedBodyTrial prepares an isolated fixture only. Boundaries are
// calendar dates in UTC. No service startup or online write runs this DDL.
func CreateDatedBodyTrial(ctx context.Context, db *sql.DB, prefix string, coldBefore, hotFrom time.Time, policy bool) error {
	cold, hot := coldBefore.UTC(), hotFrom.UTC()
	if !tablePrefixPattern.MatchString(prefix) || cold.Year() < 1000 || hot.Year() > 9999 || cold.Year() > 9999 || hot.Year() < 1000 {
		return ErrBodyUnavailable
	}
	first, last := cold.Format(time.DateOnly), hot.Format(time.DateOnly)
	if first >= last {
		return ErrBodyUnavailable
	}
	var past, middle, recent string
	if policy {
		past = " STORAGE_CACHE_POLICY = 'cold'"
		middle = " STORAGE_CACHE_POLICY = 'auto'"
		recent = " STORAGE_CACHE_POLICY = 'hot'"
	}
	tail := fmt.Sprintf("span_day DATE NOT NULL,PRIMARY KEY(object_id,ordinal,span_day)) PARTITION BY RANGE COLUMNS(span_day) ("+
		"PARTITION p_past VALUES LESS THAN ('%s')%s,"+
		"PARTITION p_middle VALUES LESS THAN ('%s')%s,"+
		"PARTITION p_recent VALUES LESS THAN (MAXVALUE)%s)", first, past, last, middle, recent)
	return createBodyTables(ctx, db, prefix, bodyLayout{dated: true}, tail)
}

// PublishDatedBodyTrial uses only the timestamp checked in the W1 snapshot.
func PublishDatedBodyTrial(ctx context.Context, db *sql.DB, s BodySpan) error {
	return publishBodyTrial(ctx, db, s, bodyLayout{dated: true})
}

// ReadDatedBodyPairMeasured keeps the same authorization, integrity and
// fallback contract as ReadBodyPairMeasured.
func ReadDatedBodyPairMeasured(ctx context.Context, tx *sql.Tx, s BodySpan, times *BodyReadTimings) (string, string, error) {
	return readBodyPair(ctx, tx, s, times, bodyLayout{dated: true})
}
