package ingest

import (
	"context"
	"database/sql"
	"errors"
	"os"
)

func traceConcurrencyTrial() bool {
	return os.Getenv("SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL") == "1"
}

// ProjectionWriteFence belongs to one READ COMMITTED transaction. In the
// OceanSeek trial, only an enabled schema can defer the maintenance lock to
// commit. The current generation is then checked with a locking read. The
// caller must defer rollback before creating the fence.
type ProjectionWriteFence struct {
	tx         *sql.Tx
	prefix     string
	enabled    bool
	generation int64
	optimistic bool
}

func (f *ProjectionWriteFence) State() (bool, int64) {
	return f.enabled, f.generation
}

func snapshotProjectionWriter(ctx context.Context, tx *sql.Tx, prefix string) (*ProjectionWriteFence, error) {
	if !traceConcurrencyTrial() {
		return nil, nil
	}
	enabled, generation, err := ReadProjectionMaintenance(ctx, tx, prefix)
	if err != nil || !enabled || generation <= 0 {
		return nil, err
	}
	return &ProjectionWriteFence{tx: tx, prefix: prefix, enabled: true, generation: generation, optimistic: true}, nil
}

func BeginProjectionWrite(ctx context.Context, tx *sql.Tx, prefix string) (*ProjectionWriteFence, error) {
	if f, err := snapshotProjectionWriter(ctx, tx, prefix); err != nil || f != nil {
		return f, err
	}
	enabled, generation, err := LockProjectionMaintenance(ctx, tx, prefix)
	if err != nil {
		return nil, err
	}
	return &ProjectionWriteFence{tx: tx, prefix: prefix, enabled: enabled, generation: generation}, nil
}

func (ep *endpoint) beginW1Write(ctx context.Context, tx *sql.Tx, chunk []w1ChunkRow) (*ProjectionWriteFence, error) {
	// Evidence and media have extra side effects discovered by deletion
	// commit. Keep their original maintenance-before-Agent ordering.
	if !ep.cfg.ProjectionMaintenanceDisabled && len(chunk) > 0 && !chunk[0].candidate.isolated {
		if f, err := snapshotProjectionWriter(ctx, tx, ep.cfg.TablePrefix); err != nil || f != nil {
			return f, err
		}
	}
	tracking, err := ep.lockTraceWriteMaintenance(ctx, tx)
	if err != nil {
		return nil, err
	}
	return &ProjectionWriteFence{tx: tx, prefix: ep.cfg.TablePrefix, enabled: tracking}, nil
}

var errProjectionFenceChanged = errors.New("projection maintenance changed before commit")

func (f *ProjectionWriteFence) validate(ctx context.Context) error {
	// Older writers, reset and purge still acquire the maintenance row
	// first. Bound a possible inversion and roll back on *any* conflict.
	// Never retry a failed locking read inside the same transaction.
	enabled, generation, err := projectionMaintenanceState(ctx, f.tx, f.prefix, " FOR UPDATE WAIT 1")
	if err != nil {
		return err
	}
	if !enabled || generation != f.generation {
		return errProjectionFenceChanged
	}
	return nil
}

func (f *ProjectionWriteFence) Commit(ctx context.Context) error {
	if f.optimistic {
		err := f.validate(ctx)
		if err != nil {
			return err
		}
	}
	return f.tx.Commit()
}
func (f *ProjectionWriteFence) Optimistic() bool { return f.optimistic }
