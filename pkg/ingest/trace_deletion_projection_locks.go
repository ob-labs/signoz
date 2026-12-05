package ingest

import (
	"context"
	"database/sql"
	"slices"
)

// TraceProjectionTarget identifies the source rows of a projection publication.
type TraceProjectionTarget struct {
	SpaceID string
	AgentID string
	TraceID string
}

// LockTraceProjectionBatch reserves deletion coordination rows in the same
// order as ingest. The caller holds the projection maintenance lock and will
// run the per-Trace publication check in this transaction.
func LockTraceProjectionBatch(ctx context.Context, tx *sql.Tx, prefix, org string, targets []TraceProjectionTarget) error {
	s := traceDeletionStore{prefix: prefix}
	agents := make([]deletionAgent, 0, len(targets))
	for _, target := range targets {
		agents = append(agents, deletionAgent{org, target.SpaceID, target.AgentID})
	}
	slices.SortFunc(agents, compareDeletionAgents)
	open := make(map[deletionAgent]bool, len(agents))
	for _, agent := range slices.Compact(agents) {
		gate, err := s.lockGate(ctx, tx, agent)
		if err != nil {
			return err
		}
		open[agent] = gate == ""
	}

	keys := make([]traceSourceKey, 0, len(targets))
	for _, target := range targets {
		if open[deletionAgent{org, target.SpaceID, target.AgentID}] {
			keys = append(keys, traceSourceKey{org, target.SpaceID, target.TraceID})
		}
	}
	slices.SortFunc(keys, compareSourceKeys)
	_, err := s.lockTraceKeys(ctx, tx, slices.Compact(keys))
	return err
}

// IsRetryableStorageLock classifies database deadlocks and lock timeouts, whose
// transactions can be retried after the caller rolls back.
func IsRetryableStorageLock(err error) bool {
	return retryableStorageError(err)
}
