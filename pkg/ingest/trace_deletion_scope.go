package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
)

// The Agent row serializes control commands, including old clients that
// cannot identify a Trace. Only the active command's *requested* keys fence
// scoped traffic. Sources alone omit IDs absent at begin, allowing a racing
// writer to invalidate the selection before commit.
type traceFence struct {
	all bool
	ids []string
}

func (f traceFence) blocks(trace string) bool {
	if f.all || len(f.ids) == 0 {
		return f.all
	}
	if !acceptsTraceDeletionID(trace) {
		return true
	}
	_, found := slices.BinarySearch(f.ids, trace)
	return found
}

func canonicalStoredTraceIDs(ids []string) bool {
	canonical, err := canonicalDeletionIDs(ids)
	return err == nil && slices.Equal(canonical, ids)
}

// All writers publish atomically. Unlike an OTLP envelope they cannot
// safely admit only some of their inputs. An empty selection means unknown.
func (f traceFence) conflicts(ids []string) bool {
	return f.all || len(f.ids) > 0 && (len(ids) == 0 || slices.ContainsFunc(ids, f.blocks))
}

const maxTraceScopeBytes = 35001

func (s traceDeletionStore) fenceForCommand(ctx context.Context, tx *sql.Tx, a deletionAgent, command string, locked bool) (traceFence, error) {
	if command == "" {
		return traceFence{}, nil
	}
	// Newly written commands use compact canonical JSON (at most 35,001 bytes).
	// Invalid, orphaned or non-active references retain the old closed gate.
	closed := traceFence{all: true}
	query := "SELECT phase,LEFT(CAST(trace_ids AS BINARY),35002) FROM " + s.table(commandDeletionTable) + " WHERE " + deletionAgentWhere + " AND request_id=?"
	if locked {
		query += " FOR UPDATE"
	}
	var phase string
	var raw []byte
	err := tx.QueryRowContext(ctx, query, append(a.args(), command)...).Scan(&phase, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return closed, nil
	}
	if err != nil {
		return closed, err
	}
	var ids []string
	if (phase != "prepared" && phase != "committed") || len(raw) > maxTraceScopeBytes || json.Unmarshal(raw, &ids) != nil || !canonicalStoredTraceIDs(ids) {
		return closed, nil
	}
	return traceFence{ids: ids}, nil
}

func (s traceDeletionStore) traceFence(ctx context.Context, tx *sql.Tx, a deletionAgent, locked bool) (traceFence, error) {
	var command string
	var err error
	if locked {
		command, err = s.lockGate(ctx, tx, a)
	} else {
		command, err = s.readGate(ctx, tx, a)
	}
	if err != nil {
		return traceFence{}, err
	}
	return s.fenceForCommand(ctx, tx, a, command, locked)
}
