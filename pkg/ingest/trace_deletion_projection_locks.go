package ingest

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
)

// TraceProjectionTarget identifies the source rows of a projection publication.
type TraceProjectionTarget struct {
	SpaceID string
	AgentID string
	TraceID string
}

// TraceProjectionLocks is valid only in its publication transaction. Missing, blocked and marked targets have no permission.
type TraceProjectionLocks struct {
	tx          *sql.Tx
	prefix, org string
	floors      map[TraceProjectionTarget]int64
}

func (l *TraceProjectionLocks) Allows(tx *sql.Tx, prefix, org string, target TraceProjectionTarget, revision int64) bool {
	if l == nil || l.tx != tx || l.prefix != prefix || l.org != org {
		return false
	}
	floor, ok := l.floors[target]
	return ok && revision >= floor
}

// LockTraceProjectionBatch reserves the same Agent and Trace rows in the same
// order as ingest. Do not reuse these permissions after commit or across chunks.
// Source revision, scope and maintenance generation still require their own CAS.
func LockTraceProjectionBatch(ctx context.Context, tx *sql.Tx, prefix, org string, targets []TraceProjectionTarget) (*TraceProjectionLocks, error) {
	return lockTraceProjectionBatch(ctx, tx, prefix, org, targets, false)
}

// LockTargets reserves per-Trace deletion keys for publication. The
// transaction must be READ COMMITTED when using deferred validation.
func (f *ProjectionWriteFence) LockTargets(ctx context.Context, org string, targets []TraceProjectionTarget) (*TraceProjectionLocks, error) {
	return lockTraceProjectionBatch(ctx, f.tx, f.prefix, org, targets, f.optimistic)
}

func lockTraceProjectionBatch(ctx context.Context, tx *sql.Tx, prefix, org string, targets []TraceProjectionTarget, optimistic bool) (*TraceProjectionLocks, error) {
	if len(targets) > traceCoordinationBatchSize {
		return nil, errTraceDeletionInvalid
	}
	s := traceDeletionStore{prefix: prefix}
	agents := make([]deletionAgent, 0, len(targets))
	for _, target := range targets {
		scope := deletionAgent{org, target.SpaceID, target.AgentID}
		if !scope.valid() {
			return nil, errTraceDeletionInvalid
		}
		agents = append(agents, scope)
	}
	slices.SortFunc(agents, compareDeletionAgents)
	fences := make(map[deletionAgent]traceFence, len(agents))
	agents = slices.Compact(agents)
	for _, agent := range agents {
		gate, err := s.traceFence(ctx, tx, agent, !optimistic)
		if err != nil {
			return nil, err
		}
		fences[agent] = gate
	}

	keys := make([]traceSourceKey, 0, len(targets))
	open := make([]TraceProjectionTarget, 0, len(targets))
	for _, target := range targets {
		if !fences[deletionAgent{org, target.SpaceID, target.AgentID}].blocks(target.TraceID) {
			keys = append(keys, traceSourceKey{org, target.SpaceID, target.TraceID})
			open = append(open, target)
		}
	}
	slices.SortFunc(keys, compareSourceKeys)
	floors := make(map[traceSourceKey]int64, len(keys))
	if _, err := s.lockTraceKeysWithFloors(ctx, tx, slices.Compact(keys), floors); err != nil {
		return nil, err
	}
	// Revalidate without taking an Agent lock after the Trace locks.
	// A concurrent begin reserves all requested IDs, including missing
	// ones, so READ COMMITTED now observes its gate or orders us first.
	if optimistic && len(open) > 0 {
		for _, agent := range agents {
			gate, err := s.traceFence(ctx, tx, agent, false)
			if err != nil {
				return nil, err
			}
			fences[agent] = gate
		}
		open = slices.DeleteFunc(open, func(target TraceProjectionTarget) bool {
			return fences[deletionAgent{org, target.SpaceID, target.AgentID}].blocks(target.TraceID)
		})
	}
	marked, err := s.projectionMarkers(ctx, tx, org, open)
	if err != nil {
		return nil, err
	}
	locks := &TraceProjectionLocks{tx: tx, prefix: prefix, org: org, floors: make(map[TraceProjectionTarget]int64, len(open))}
	for i, target := range open {
		// Only an exact locked owner row supplies a revision floor. Never
		// mistake a missing row or a collation alias for a zero floor.
		if floor, ok := floors[traceSourceKey{org, target.SpaceID, target.TraceID}]; ok && !marked[i] {
			locks.floors[target] = floor
		}
	}
	return locks, nil
}

// A chunk contains at most 25 targets. Match all four key parts in the
// marker table itself, including on older collations. A stored alias can
// match several requested targets and a marker for a different Agent must
// not block publication. A locking read sees the current committed state.
func (s traceDeletionStore) projectionMarkers(ctx context.Context, tx *sql.Tx, org string, targets []TraceProjectionTarget) ([]bool, error) {
	if len(targets) == 0 {
		return nil, nil
	}
	args := make([]any, 0, 8*len(targets))
	matches := make([]string, len(targets))
	flags := make([]bool, len(targets))
	dest := make([]any, len(targets))
	for i, target := range targets {
		matches[i] = "(" + deletionTraceWhere + " AND agent_id=?) AS m" + strconv.Itoa(i)
		args = append(args, org, target.SpaceID, target.TraceID, target.AgentID)
		dest[i] = &flags[i]
	}
	tuples := strings.TrimSuffix(strings.Repeat("(?,?,?,?),", len(targets)), ",")
	query := "SELECT " + strings.Join(matches, ",") + " FROM " + s.table(markerDeletionTable) + " WHERE (org_id,space_id,trace_id,agent_id) IN (" + tuples + ") FOR UPDATE"
	rows, err := tx.QueryContext(ctx, query, append(args, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	marked := make([]bool, len(targets))
	for rows.Next() {
		if err = rows.Scan(dest...); err != nil {
			return nil, err
		}
		matched := false
		for i, hit := range flags {
			marked[i] = marked[i] || hit
			matched = matched || hit
		}
		if !matched {
			return nil, errTraceDeletionInvalid
		}
	}
	return marked, rows.Err()
}

// IsRetryableStorageLock classifies database deadlocks and lock timeouts, whose
// transactions can be retried after the caller rolls back.
func IsRetryableStorageLock(err error) bool {
	return retryableStorageError(err)
}
