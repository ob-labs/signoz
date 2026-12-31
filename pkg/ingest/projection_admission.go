package ingest

import (
	"context"
	"log/slog"
	"time"

	"golang.org/x/sync/semaphore"
)

// One OceanBase store per process. This local FIFO only schedules competing
// requests. The durable maintenance row remains authoritative across processes,
// deletion, migration and emergency suspension.
var projectionWriters = semaphore.NewWeighted(1)

// AdmitProjectionWriter queues outside the connection pool and transaction.
// Defer release before deferring rollback, once per commit (never per batch).
func AdmitProjectionWriter(ctx context.Context, logger *slog.Logger, operation string) (func(), error) {
	started := time.Now()
	err := projectionWriters.Acquire(ctx, 1)
	if wait := time.Since(started); logger != nil && (wait >= 100*time.Millisecond || err != nil) {
		logger.InfoContext(ctx, "projection writer admission", slog.String("operation", operation), slog.Int64("wait_ms", wait.Milliseconds()), slog.Bool("canceled", err != nil))
	}
	if err != nil {
		return nil, err
	}
	return func() { projectionWriters.Release(1) }, nil
}
