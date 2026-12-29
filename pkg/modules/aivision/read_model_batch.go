package aivision

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/SigNoz/signoz/pkg/ingest"
)

const projectionBatchLimit = 100
const projectionPublishChunkLimit = 25
const projectionBatchPayloadLimit = 16 * 1024 * 1024

func (s *oceanBaseStore) traceSourceBatch(ctx context.Context, org, space string, ids []string) (any, error) {
	if space == "" || len(space) > 255 || len(ids) < 1 || len(ids) > projectionBatchLimit {
		return nil, fmt.Errorf("invalid source batch scope or count")
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if !readModelTraceID.MatchString(id) || seen[id] {
			return nil, fmt.Errorf("invalid or duplicate source batch Trace ID")
		}
		seen[id] = true
	}
	return s.snapshotTraceBatch(ctx, org, space, ids)
}

func (s *oceanBaseStore) publishTraceBatch(ctx context.Context, org string, items []traceProjection) (any, error) {
	if len(items) < 1 || len(items) > projectionBatchLimit {
		return nil, fmt.Errorf("invalid publication batch count")
	}
	seen := map[string]bool{}
	for _, p := range items {
		if err := validateTraceProjection(p); err != nil {
			return nil, err
		}
		key := p.SpaceID + "/" + p.TraceID
		if seen[key] {
			return nil, fmt.Errorf("duplicate publication batch Trace")
		}
		seen[key] = true
	}
	// Earlier chunks may remain committed if a later chunk fails. Each chunk
	// reacquires the fence and retains every per-Trace revision/scope CAS.
	data := make([]any, 0, len(items))
	// On a high-latency connection, bound the time under the global fence.
	// The configured size may only reduce the existing per-commit maximum.
	chunk := projectionPublishChunkLimit
	if size, err := strconv.Atoi(os.Getenv("SIGNOZ_AIVISION_PUBLISH_CHUNK_SIZE")); err == nil && size > 0 && size < chunk {
		chunk = size
	}
	for offset := 0; offset < len(items); offset += chunk {
		end := offset + chunk
		if end > len(items) {
			end = len(items)
		}
		committed, err := s.publishTraceChunk(ctx, org, items[offset:end])
		if err != nil {
			return nil, err
		}
		// No tentative success escapes a failed transaction/commit.
		data = append(data, committed...)
	}
	return map[string]any{"supported": true, "contract": "native-trace-publish-batch-v1", "data": data}, nil
}

func (s *oceanBaseStore) publishTraceChunk(ctx context.Context, org string, items []traceProjection) ([]any, error) {
	if len(items) < 1 || len(items) > projectionPublishChunkLimit {
		return nil, fmt.Errorf("invalid publication chunk count")
	}
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	fence, err := ingest.BeginProjectionWrite(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	enabled, generation := fence.State()
	writer := projectionWriter{tx: tx}
	if enabled && s.traceDeletionEnabled {
		targets := make([]ingest.TraceProjectionTarget, 0, len(items))
		for _, p := range items {
			if p.MaintenanceGeneration == generation {
				targets = append(targets, ingest.TraceProjectionTarget{
					SpaceID: p.SpaceID, AgentID: p.AgentUUID, TraceID: p.TraceID,
				})
			}
		}
		writer.deletionLocks, err = fence.LockTargets(ctx, org, targets)
		if err != nil {
			return nil, err
		}
	}
	// Capability belongs to this transaction, not to a process-wide cache. A
	// batch backfill inspects optional metadata once for at most 25 Traces.
	statisticsCapability := []bool{}
	if enabled {
		for _, item := range items {
			if bytes.Contains(item.Row, []byte(`"_statistics"`)) {
				ready, e := s.projectorStatisticsReady(ctx, tx)
				if e != nil {
					return nil, e
				}
				statisticsCapability = []bool{ready}
				break
			}
		}
	}
	if s.scheduledSQL && len(items) > 1 {
		writer.stmts = make(map[string]*sql.Stmt)
	}
	data := make([]any, 0, len(items))
	for _, p := range items {
		receipt := readModelUnsupported("projection_maintenance_unavailable")
		if enabled {
			receipt, err = s.publishTraceProjectionInTx(ctx, &writer, org, p, generation, statisticsCapability...)
			if err != nil {
				return nil, err
			}
		}
		receipt["trace_id"] = p.TraceID
		data = append(data, receipt)
	}
	if enabled {
		if err := writer.clearPublished(ctx, s.readModelTable("trace_sources"), org); err != nil {
			return nil, err
		}
		if err := fence.Commit(ctx); err != nil {
			return nil, err
		}
	}
	return data, nil
}

func (h *handler) projectionBatchSnapshot(r *http.Request, ctx context.Context, org string) (any, error) {

	q := r.URL.Query()
	for key, values := range q {
		if (key != "space_id" && key != "trace_ids") || len(values) != 1 {
			return nil, fmt.Errorf("invalid batch snapshot parameter: %s", key)
		}
	}
	var ids []string
	if err := json.Unmarshal([]byte(q.Get("trace_ids")), &ids); err != nil {
		return nil, fmt.Errorf("trace_ids must be a JSON string array")
	}
	return h.backend.traceSourceBatch(ctx, org, q.Get("space_id"), ids)
}

// Inspect metadata in the active snapshot or publication transaction.
// Never carry a capability across requests or maintenance generations.
func (s *oceanBaseStore) projectorStatisticsReady(ctx context.Context, tx *sql.Tx) (bool, error) {
	if s.scheduledSQL {
		return ingest.TraceProjectorStatisticsReady(ctx, tx, s.cfg.TablePrefix)
	}
	return ingest.TraceStatisticsSchemaReady(ctx, tx, s.cfg.TablePrefix)
}

// projectionWriter lives for one fenced transaction. Only multi-item trial
// chunks reuse statements. Tx.Commit and Tx.Rollback close every prepared
// statement, including when publication fails partway through a chunk.
type projectionWriter struct {
	deletionLocks *ingest.TraceProjectionLocks
	tx            *sql.Tx
	stmts         map[string]*sql.Stmt
	published     []any
}

func (w *projectionWriter) prepare(ctx context.Context, query string) (*sql.Stmt, error) {
	if stmt := w.stmts[query]; stmt != nil {
		return stmt, nil
	}
	stmt, err := w.tx.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	w.stmts[query] = stmt
	return stmt, nil
}

func (w *projectionWriter) exec(ctx context.Context, query string, args ...any) error {
	if w.stmts == nil {
		_, err := w.tx.ExecContext(ctx, query, args...)
		return err
	}
	stmt, err := w.prepare(ctx, query)
	if err != nil {
		return err
	}
	_, err = stmt.ExecContext(ctx, args...)
	return err
}

func (w *projectionWriter) source(ctx context.Context, query, org, space, id string, dest ...any) error {
	if w.stmts == nil {
		return w.tx.QueryRowContext(ctx, query, org, space, id).Scan(dest...)
	}
	stmt, err := w.prepare(ctx, query)
	if err != nil {
		return err
	}
	return stmt.QueryRowContext(ctx, org, space, id).Scan(dest...)
}

// All successful source rows are still locked FOR UPDATE. Keep each
// revision guard in the final update and never include a declined item.
func (w *projectionWriter) clearPublished(ctx context.Context, table, org string) error {
	if len(w.published) == 0 {
		return nil
	}
	clause := "(space_id=? AND trace_id=? AND source_revision=?)"
	where := strings.TrimSuffix(strings.Repeat(clause+" OR ", len(w.published)/3), " OR ")
	_, err := w.tx.ExecContext(ctx, "UPDATE "+table+" SET dirty=FALSE WHERE org_id=? AND ("+where+")", append([]any{org}, w.published...)...)
	return err
}
