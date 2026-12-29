package aivision

import (
	"context"
	"database/sql"
	"fmt"
)

// Cap the id receipt at the public maximum page size, independent of the
// matching window. The database counts all matches, not just returned ids.
const literalHitLimit = 200

func literalTraceHits(ctx context.Context, tx *sql.Tx, table, where string, args []any) (int, []any, error) {
	rows, err := tx.QueryContext(ctx, "SELECT p.trace_id,COUNT(*) OVER () FROM "+table+" p WHERE "+where+" LIMIT ?", append(args, literalHitLimit)...)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	var total int
	var hits []any
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return 0, nil, err
		}
		if id == "" || n < 1 || (total != 0 && n != total) {
			return 0, nil, fmt.Errorf("invalid literal hit set")
		}
		total = n
		if total <= literalHitLimit {
			hits = append(hits, id)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, err
	}
	if total <= literalHitLimit && total != len(hits) {
		return 0, nil, fmt.Errorf("incomplete literal hit set")
	}
	return total, hits, nil
}
