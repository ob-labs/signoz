package aivision

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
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
	// The managed projector already bisects batches exceeding its payload
	// budget. Apply the remote row-count bound before fetching any payload;
	// each accepted subset uses its own repeatable-read snapshot.
	if limit, err := strconv.Atoi(os.Getenv("SIGNOZ_AIVISION_SNAPSHOT_CHUNK_SIZE")); err == nil && limit > 0 && len(ids) > limit {
		return readModelUnsupported("source_batch_payload_limit"), nil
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
	release, err := ingest.AdmitProjectionWriter(ctx, s.logger, "publish")
	if err != nil {
		return nil, err
	}
	defer release()
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	enabled, generation, err := ingest.LockProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if enabled && s.traceDeletionEnabled {
		targets := make([]ingest.TraceProjectionTarget, 0, len(items))
		for _, p := range items {
			if p.MaintenanceGeneration == generation {
				targets = append(targets, ingest.TraceProjectionTarget{
					SpaceID: p.SpaceID, AgentID: p.AgentUUID, TraceID: p.TraceID,
				})
			}
		}
		if err := ingest.LockTraceProjectionBatch(ctx, tx, s.cfg.TablePrefix, org, targets); err != nil {
			return nil, err
		}
	}
	// Capability belongs to this transaction, not to a process-wide cache. A
	// batch backfill inspects optional metadata once for at most 25 Traces.
	statisticsCapability := []bool{}
	if enabled {
		for _, item := range items {
			if bytes.Contains(item.Row, []byte(`"_statistics"`)) {
				ready, e := ingest.PublicationStatisticsReady(ctx, tx, s.cfg.TablePrefix)
				if e != nil {
					return nil, e
				}
				statisticsCapability = []bool{ready}
				break
			}
		}
	}
	var data []any
	if !enabled {
		data = make([]any, 0, len(items))
		for _, p := range items {
			receipt := readModelUnsupported("projection_maintenance_unavailable")
			receipt["trace_id"] = p.TraceID
			data = append(data, receipt)
		}
	} else if len(items) == 1 || s.traceDeletionEnabled {
		data = make([]any, 0, len(items))
		for _, p := range items {
			receipt, err := s.publishTraceProjectionInTx(ctx, tx, org, p, generation, statisticsCapability...)
			if err != nil {
				return nil, err
			}
			receipt["trace_id"] = p.TraceID
			data = append(data, receipt)
		}
	} else {
		data, err = s.publishTraceProjectionBatchInTx(ctx, tx, org, items, generation, statisticsCapability...)
		if err != nil {
			return nil, err
		}
	}
	if enabled {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
	}
	return data, nil
}

func (s *oceanBaseStore) publishTraceProjectionBatchInTx(ctx context.Context, tx *sql.Tx, org string, items []traceProjection, generation int64, statisticsCapability ...bool) ([]any, error) {
	type sourceKey struct{ spaceID, traceID string }
	type sourceRow struct {
		revision     int64
		userID       string
		agentProduct string
		scopeValid   bool
		dirty        bool
	}

	receipts := make([]map[string]any, len(items))
	eligibleIdx := make([]int, 0, len(items))
	seenKeys := make(map[sourceKey]struct{}, len(items))
	lockKeys := make([]sourceKey, 0, len(items))

	for i, p := range items {
		if p.MaintenanceGeneration != generation {
			receipts[i] = readModelUnsupported("maintenance_generation_changed")
			continue
		}
		eligibleIdx = append(eligibleIdx, i)
		k := sourceKey{spaceID: p.SpaceID, traceID: p.TraceID}
		if _, ok := seenKeys[k]; !ok {
			seenKeys[k] = struct{}{}
			lockKeys = append(lockKeys, k)
		}
	}

	// 1. Match the raw writer's (space_id, trace_id) key order. ORDER BY controls
	// result order, but the execution plan determines lock acquisition order.
	// The maintenance fence row lock serializes publishers across processes,
	// and the projection writer semaphore admits one writer per process.
	sources := make(map[sourceKey]sourceRow, len(lockKeys))
	if len(lockKeys) > 0 {
		sort.Slice(lockKeys, func(i, j int) bool {
			if lockKeys[i].spaceID != lockKeys[j].spaceID {
				return lockKeys[i].spaceID < lockKeys[j].spaceID
			}
			return lockKeys[i].traceID < lockKeys[j].traceID
		})
		placeholders := make([]string, 0, len(lockKeys))
		args := make([]any, 0, 1+2*len(lockKeys))
		args = append(args, org)
		for _, k := range lockKeys {
			placeholders = append(placeholders, "(?,?)")
			args = append(args, k.spaceID, k.traceID)
		}
		q := "SELECT space_id,trace_id,source_revision,user_id,agent_product,scope_valid,dirty FROM " + s.readModelTable("trace_sources") +
			" WHERE org_id=? AND (space_id,trace_id) IN (" + strings.Join(placeholders, ",") + ") ORDER BY space_id,trace_id FOR UPDATE"
		rows, err := tx.QueryContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var sid, tid string
			var sr sourceRow
			if err := rows.Scan(&sid, &tid, &sr.revision, &sr.userID, &sr.agentProduct, &sr.scopeValid, &sr.dirty); err != nil {
				rows.Close()
				return nil, err
			}
			sources[sourceKey{spaceID: sid, traceID: tid}] = sr
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}

	// 2. Validate CAS/scope and prepare multi-row INSERT + batch UPDATE.
	columns := []string{"source_revision", "semantics_version", "projection_context", "start_ns", "end_ns", "agent_uuid", "agent_product", "user_id", "period", "duration", "status", "node_count", "environment", "scene", "scene_values_json", "username", "session_id", "name", "model", "search_text", "input_text", "output_text", "tags_json", "row_json", "preview_json"}
	rowPlaceholder := "(" + strings.TrimSuffix(strings.Repeat("?,", 3+len(columns)), ",") + ")"

	insertPlaceholders := make([]string, 0, len(eligibleIdx))
	insertArgs := make([]any, 0, len(eligibleIdx)*(3+len(columns)))
	updatePlaceholders := make([]string, 0, len(eligibleIdx))
	updateArgs := make([]any, 0, 1+3*len(eligibleIdx))
	updateArgs = append(updateArgs, org)
	toPublish := make([]int, 0, len(eligibleIdx))

	for _, i := range eligibleIdx {
		p := items[i]
		sr, ok := sources[sourceKey{spaceID: p.SpaceID, traceID: p.TraceID}]
		if !ok {
			receipts[i] = readModelUnsupported("source_not_enrolled")
			continue
		}
		if !sr.scopeValid || p.UserID != sr.userID || p.AgentProduct != sr.agentProduct {
			receipts[i] = readModelUnsupported("source_scope_unprojectable")
			continue
		}
		if sr.revision != p.SourceRevision {
			receipts[i] = readModelUnsupported("source_revision_changed")
			continue
		}
		// A peer can publish between discovery and this locked read. Ordinary
		// repair requests may still replace a clean projection at the same revision.
		if p.pendingOnly && !sr.dirty {
			receipts[i] = readModelUnsupported("source_already_projected")
			continue
		}
		scenes, _ := json.Marshal(p.SceneValues)
		if p.SceneValues == nil {
			scenes = []byte("[]")
		}
		tags, _ := json.Marshal(p.Tags)
		if p.Tags == nil {
			tags = []byte("[]")
		}
		startNS, endNS, err := projectionTimes(p)
		if err != nil {
			return nil, err
		}
		insertPlaceholders = append(insertPlaceholders, rowPlaceholder)
		insertArgs = append(insertArgs, org, p.SpaceID, p.TraceID, p.SourceRevision, p.SemanticsVersion, p.ProjectionContext, startNS, endNS, p.AgentUUID, p.AgentProduct, p.UserID, p.Period, p.Duration, p.Status, p.NodeCount, p.Environment, p.Scene, string(scenes), p.Username, p.SessionID, p.Name, p.Model, p.SearchText, p.InputText, p.OutputText, string(tags), string(p.Row), string(p.Preview))
		updatePlaceholders = append(updatePlaceholders, "(?,?,?)")
		updateArgs = append(updateArgs, p.SpaceID, p.TraceID, p.SourceRevision)
		toPublish = append(toPublish, i)
		receipts[i] = map[string]any{"supported": true, "published": true, "source_revision": sr.revision, "maintenance_generation": generation}
	}

	if len(toPublish) > 0 {
		updates := make([]string, 0, len(columns))
		for _, column := range columns {
			updates = append(updates, column+"=VALUES("+column+")")
		}
		insertQuery := "INSERT INTO " + s.readModelTable("trace_projections") + " (org_id,space_id,trace_id," + strings.Join(columns, ",") + ") VALUES " + strings.Join(insertPlaceholders, ",") + " ON DUPLICATE KEY UPDATE " + strings.Join(updates, ",")
		if _, err := tx.ExecContext(ctx, insertQuery, insertArgs...); err != nil {
			return nil, err
		}
		for _, i := range toPublish {
			if err := s.publishStatistics(ctx, tx, org, items[i], statisticsCapability...); err != nil {
				return nil, err
			}
		}
		updateQuery := "UPDATE " + s.readModelTable("trace_sources") + " SET dirty=FALSE WHERE org_id=? AND (space_id,trace_id,source_revision) IN (" + strings.Join(updatePlaceholders, ",") + ")"
		if _, err := tx.ExecContext(ctx, updateQuery, updateArgs...); err != nil {
			return nil, err
		}
	}

	data := make([]any, len(items))
	for i, r := range receipts {
		r["trace_id"] = items[i].TraceID
		data[i] = r
	}
	return data, nil
}

func (h *handler) projectionBatchAction(r *http.Request, ctx context.Context, org, action string, pendingOnly bool) (any, error) {
	if action == "batch-snapshot" {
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
	var body struct {
		Projections []traceProjection `json:"projections"`
	}
	if err := decodeReadModelJSON(r, &body); err != nil {
		return nil, err
	}
	if pendingOnly {
		for i := range body.Projections {
			body.Projections[i].pendingOnly = true
		}
	}
	return h.backend.publishTraceBatch(ctx, org, body.Projections)
}
