package aivision

// Prepared list queries retain only bounded canonical metadata. Python owns the
// canonical observation/filter semantics; storage owns admission, source CAS,
// durable work leases and pagination over a fully verified query result.
import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/ingest"
)

const traceListPreparedContract = "native-trace-list-prepared-v1"
const traceListPreparedRowLimit = 64 << 10
const traceListPreparedCacheLimit = 256 << 20
const traceListPreparedCandidateLimit = 50000
const traceListPreparedIdleSeconds = 15 * 60
const traceListPreparedLeaseSeconds = 120

type traceListPrepareRequest struct {
	SpaceID           string         `json:"space_id"`
	User              string         `json:"user"`
	AgentProduct      string         `json:"agent_product"`
	AgentUUID         string         `json:"agent_uuid"`
	From              int64          `json:"from"`
	To                int64          `json:"to"`
	ProjectionContext string         `json:"projection_context"`
	QuerySpec         map[string]any `json:"query_spec"`
}
type traceListPreparedRow struct {
	TraceID        string              `json:"trace_id"`
	SourceRevision int64               `json:"source_revision"`
	Eligible       bool                `json:"eligible"`
	Matches        bool                `json:"matches"`
	Row            json.RawMessage     `json:"row,omitempty"`
	Facets         map[string][]string `json:"facets,omitempty"`
	SortKey        string              `json:"sort_key,omitempty"`
}
type traceListPublishRequest struct {
	SpaceID               string                 `json:"space_id"`
	QueryID               string                 `json:"query_id"`
	LeaseToken            string                 `json:"lease_token"`
	MaintenanceGeneration int64                  `json:"maintenance_generation"`
	Rows                  []traceListPreparedRow `json:"rows"`
	Failure               *struct {
		Code           int    `json:"code"`
		Reason         string `json:"reason"`
		TraceID        string `json:"trace_id,omitempty"`
		SourceRevision int64  `json:"source_revision,omitempty"`
	} `json:"failure,omitempty"`
}
type traceListJob struct {
	Request             traceListPrepareRequest
	State, Reason       string
	FailureCode         int
	Generation          int64
	Total, Prepared     int
	Bytes               int64
	Lease               string
	LeaseUntil, Expires int64
}

func validateTraceListPrepare(p traceListPrepareRequest) error {
	if p.SpaceID == "" || len(p.SpaceID) > 255 || len(p.AgentUUID) > 255 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list scope")
	}
	if len(p.User) > 255 || len(p.AgentProduct) > 255 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared physical scope")
	}
	if !projectionContextPattern.MatchString(p.ProjectionContext) || p.From < 0 || p.To <= p.From || p.To > math.MaxInt64/1000000 || p.To-p.From > 31*24*60*60*1000 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list context or time range")
	}
	if p.QuerySpec == nil {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list query_spec")
	}
	for _, key := range []string{"page", "limit", "space_id", "user", "agent_uuid", "agent_product", "from", "to", "projection_context"} {
		if _, present := p.QuerySpec[key]; present {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid query_spec duplicate scope or pagination: %s", key)
		}
	}
	raw, err := json.Marshal(p.QuerySpec)
	if err != nil || len(raw) > 64<<10 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list predicate size")
	}
	return nil
}
func traceListQueryID(p traceListPrepareRequest) (string, error) {
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(append([]byte(traceListPreparedContract+"\n"), raw...))
	return hex.EncodeToString(sum[:]), nil
}
func traceListScope(p traceListPrepareRequest) map[string]any {
	return map[string]any{"space_id": p.SpaceID, "user": p.User, "agent_product": p.AgentProduct, "agent_uuid": p.AgentUUID, "from": p.From, "to": p.To, "projection_context": p.ProjectionContext}
}
func traceListEnvelope(id string, j traceListJob) map[string]any {
	r := map[string]any{"supported": true, "contract": traceListPreparedContract, "query_id": id, "state": j.State, "reason": j.Reason, "retryAfterMs": 2000, "scope": traceListScope(j.Request), "query_spec": j.Request.QuerySpec, "progress": map[string]any{"prepared": j.Prepared, "total": j.Total}}
	if j.FailureCode != 0 {
		r["failureCode"] = j.FailureCode
	}
	return r
}
func traceListFailure(id string, j traceListJob, code int, reason string) map[string]any {
	j.State = "failed"
	j.Reason = reason
	j.FailureCode = code
	return traceListEnvelope(id, j)
}

var traceListMetadataKeys = func() map[string]bool {
	keys := strings.Fields("trace_id name userId session_id environment environmentSource start_time_unix_nano end_time_unix_nano duration_ms status_code span_count usage coverage costCoverage reportedUsage rootObservationId rootSelectionReason missingParentIds input_tokens output_tokens total_tokens attributes.gen_ai.span.kind attributes.gen_ai.request.model attributes.gen_ai.usage.input_tokens attributes.gen_ai.usage.output_tokens attributes.gen_ai.usage.total_tokens attributes.langfuse.trace.tags resource.attributes.ant.agent.env resource.attributes.ant.agent.scene resource.attributes.aivision.agent.id resource.attributes.aivision.space.id resource.attributes.ant.agent.product attributes.ant.username attributes.gen_ai.tool.call.name attributes.gen_ai.operation.name attributes.gen_ai.provider.name _traceTags _sceneValues _contentComplete ioPreview sourceRevision")
	result := map[string]bool{}
	for _, key := range keys {
		result[key] = true
	}
	return result
}()

func validateTraceListPreparedRow(p traceListPreparedRow) error {
	if !readModelTraceID.MatchString(p.TraceID) || p.SourceRevision < 1 || p.Matches && !p.Eligible {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list row identity or match")
	}
	encoded, err := json.Marshal(p)
	if err != nil || len(encoded) > traceListPreparedRowLimit {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list row size")
	}
	key, err := hex.DecodeString(p.SortKey)
	if err != nil || len(key) > 2048 || p.Matches && len(key) == 0 {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list sort key")
	}
	if p.Eligible {
		row, err := tracePageJSON(string(p.Row))
		if err != nil || row["trace_id"] != p.TraceID {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared canonical identity")
		}
		for key, value := range row {
			if strings.HasPrefix(key, "attributes.gen_ai.") && (key == "attributes.gen_ai.input.messages" || key == "attributes.gen_ai.output.messages" || key == "attributes.gen_ai.tool.call.arguments" || key == "attributes.gen_ai.tool.call.result") {
				if value != nil {
					return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list full IO")
				}
				continue
			}
			if !traceListMetadataKeys[key] {
				return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list metadata field: %s", key)
			}
		}
		preview, ok := row["ioPreview"].(map[string]any)
		if !ok || preview["version"] != "native-trace-preview-v1" || preview["complete"] != true {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list preview")
		}
		for _, key := range []string{"input", "output"} {
			v, exists := preview[key]
			if !exists {
				return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared preview text")
			}
			if v != nil {
				text, ok := v.(string)
				if !ok || utf8.RuneCountInString(text) > 1024 {
					return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared preview text")
				}
			}
		}
		for _, key := range []string{"inputTruncated", "outputTruncated"} {
			if _, ok := preview[key].(bool); !ok {
				return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared preview truncation")
			}
		}
		if root, ok := preview["rootObservationId"].(string); !ok || len(root) > 255 {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared preview root")
		}
	} else if len(p.Row) > 0 && string(p.Row) != "{}" && string(p.Row) != "null" {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid ineligible prepared row")
	}
	for key, values := range p.Facets {
		if key != "env" && key != "scene" && key != "username" && key != "tags" || len(values) > 1000 {
			return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared facet")
		}
		seen := map[string]bool{}
		for _, v := range values {
			if v == "" || len(v) > 1024 || seen[v] {
				return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared facet value")
			}
			seen[v] = true
		}
	}
	return nil
}

// Candidate discovery reads revision/scope indexes only. Envelope overlap can
// include a trace with a gap in this window; the worker marks it ineligible.
// Thus the final canonical window count is SUM(eligible), never candidate count.
func traceListCandidateWhere(org string, p traceListPrepareRequest) (string, []any) {
	where := "s.org_id=? AND s.space_id=? AND s.min_timestamp<? AND s.max_timestamp>=?"
	args := []any{org, p.SpaceID, p.To * 1000000, p.From * 1000000}
	physical := []string{}
	if p.User != "" {
		physical = append(physical, "BINARY s.user_id=BINARY ?")
		args = append(args, p.User)
	}
	if p.AgentProduct != "" {
		physical = append(physical, "BINARY s.agent_product=BINARY ?")
		args = append(args, p.AgentProduct)
	}
	if len(physical) > 0 {
		where += " AND (s.scope_valid=FALSE OR (" + strings.Join(physical, " AND ") + "))"
	}
	return where, args
}
func (s *oceanBaseStore) loadTraceListJob(ctx context.Context, tx *sql.Tx, org, space, id string, lock bool) (traceListJob, error) {
	var j traceListJob
	var raw string
	query := "SELECT request_json,state,reason,failure_code,maintenance_generation,candidate_count,prepared_count,cache_bytes,lease_token,lease_until,expires_at FROM " + s.readModelTable("trace_list_jobs") + " WHERE org_id=? AND space_id=? AND query_id=?"
	if lock {
		query += " FOR UPDATE"
	}
	err := tx.QueryRowContext(ctx, query, org, space, id).Scan(&raw, &j.State, &j.Reason, &j.FailureCode, &j.Generation, &j.Total, &j.Prepared, &j.Bytes, &j.Lease, &j.LeaseUntil, &j.Expires)
	if err == nil {
		d := json.NewDecoder(strings.NewReader(raw))
		d.UseNumber()
		err = d.Decode(&j.Request)
	}
	return j, err
}
func (s *oceanBaseStore) traceListSourcesCurrent(ctx context.Context, tx *sql.Tx, org, id string, j traceListJob) (bool, error) {
	where, args := traceListCandidateWhere(org, j.Request)
	var total, changed int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, args...).Scan(&total); err != nil {
		return false, err
	}
	if total != j.Total {
		return false, nil
	}
	query := "SELECT COUNT(*) FROM " + s.readModelTable("trace_list_rows") + " r LEFT JOIN " + s.readModelTable("trace_sources") + " s ON s.org_id=r.org_id AND s.space_id=r.space_id AND s.trace_id=r.trace_id WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND (s.trace_id IS NULL OR s.source_revision<>r.source_revision OR NOT (" + where + "))"
	values := append([]any{org, j.Request.SpaceID, id}, args...)
	if err := tx.QueryRowContext(ctx, query, values...).Scan(&changed); err != nil {
		return false, err
	}
	return changed == 0, nil
}
func (s *oceanBaseStore) traceListPrepare(ctx context.Context, org string, p traceListPrepareRequest) (any, error) {
	if err := validateTraceListPrepare(p); err != nil {
		return nil, err
	}
	if s.cfg.MaxQueryRange > 0 {
		if err := validateRange(p.From, p.To, s.cfg.MaxQueryRange); err != nil {
			return nil, err
		}
	}
	id, _ := traceListQueryID(p)
	j := traceListJob{Request: p, State: "preparing"}
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	enabled, generation, err := ingest.LockProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return traceListFailure(id, j, 3035, "projection_maintenance_unavailable"), nil
	}
	j.Generation = generation
	var covered bool
	err = tx.QueryRowContext(ctx, "SELECT complete FROM "+s.readModelTable("trace_projection_coverage")+" WHERE org_id=? AND space_id=?", org, p.SpaceID).Scan(&covered)
	if err == sql.ErrNoRows || err == nil && !covered {
		j.Reason = "historical_coverage_incomplete"
		return traceListEnvelope(id, j), nil
	}
	if err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	old, err := s.loadTraceListJob(ctx, tx, org, p.SpaceID, id, true)
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	exists := err == nil
	if exists {
		current := false
		if old.Generation == generation {
			current, err = s.traceListSourcesCurrent(ctx, tx, org, id, old)
			if err != nil {
				return nil, err
			}
		}
		if current && old.Expires > now {
			return traceListEnvelope(id, old), nil
		}
		if current && old.Expires > now-3600 && old.State != "ready" {
			return traceListFailure(id, old, 3036, "preparation_expired"), nil
		}
		j, err = s.refreshTraceListManifest(ctx, tx, org, id, old, generation, now)
		if err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		return traceListEnvelope(id, j), nil
	}
	// Retain expired terminal results for one hour so retries cannot create a
	// permanently spinning pending state. Cleanup is bounded by eight jobs/space.
	if _, err = tx.ExecContext(ctx, "DELETE r FROM "+s.readModelTable("trace_list_rows")+" r JOIN "+s.readModelTable("trace_list_jobs")+" j ON j.org_id=r.org_id AND j.space_id=r.space_id AND j.query_id=r.query_id WHERE j.org_id=? AND j.space_id=? AND j.expires_at<?", org, p.SpaceID, now-3600); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable("trace_list_jobs")+" WHERE org_id=? AND space_id=? AND expires_at<?", org, p.SpaceID, now-3600); err != nil {
		return nil, err
	}
	var jobs int
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.readModelTable("trace_list_jobs")+" WHERE org_id=? AND space_id=?", org, p.SpaceID).Scan(&jobs); err != nil {
		return nil, err
	}
	if jobs >= 8 {
		var evict string
		err = tx.QueryRowContext(ctx, "SELECT query_id FROM "+s.readModelTable("trace_list_jobs")+" WHERE org_id=? AND space_id=? AND (state<>'preparing' OR expires_at<=?) ORDER BY expires_at,created_at,query_id LIMIT 1 FOR UPDATE", org, p.SpaceID, now).Scan(&evict)
		if err == sql.ErrNoRows {
			j.Reason = "preparation_busy"
			j.FailureCode = 3037
			return traceListEnvelope(id, j), nil
		}
		if err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable("trace_list_rows")+" WHERE org_id=? AND space_id=? AND query_id=?", org, p.SpaceID, evict); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable("trace_list_jobs")+" WHERE org_id=? AND space_id=? AND query_id=?", org, p.SpaceID, evict); err != nil {
			return nil, err
		}
	}
	where, args := traceListCandidateWhere(org, p)
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, args...).Scan(&j.Total); err != nil {
		return nil, err
	}
	if j.Total > traceListPreparedCandidateLimit {
		j.State = "failed"
		j.Reason = "preparation_candidate_limit"
		j.FailureCode = 3036
	}
	if j.Total == 0 && j.State != "failed" {
		j.State = "ready"
	}
	raw, _ := json.Marshal(p)
	_, err = tx.ExecContext(ctx, "INSERT INTO "+s.readModelTable("trace_list_jobs")+" (org_id,space_id,query_id,projection_context,request_json,state,reason,failure_code,maintenance_generation,candidate_count,created_at,expires_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", org, p.SpaceID, id, p.ProjectionContext, string(raw), j.State, j.Reason, j.FailureCode, generation, j.Total, now, now+traceListPreparedIdleSeconds)
	if err != nil {
		return nil, err
	}
	if j.Total > 0 && j.State != "failed" {
		values := append([]any{id}, args...)
		_, err = tx.ExecContext(ctx, "INSERT INTO "+s.readModelTable("trace_list_rows")+" (org_id,space_id,query_id,trace_id,source_revision) SELECT s.org_id,s.space_id,?,s.trace_id,s.source_revision FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, values...)
		if err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return traceListEnvelope(id, j), nil
}
func (s *oceanBaseStore) traceListWork(ctx context.Context, org, space, projection, worker string, limit int) (any, error) {
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	enabled, generation, err := ingest.LockProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return readModelUnsupported("projection_maintenance_unavailable"), nil
	}
	now := time.Now().Unix()
	var id string
	err = tx.QueryRowContext(ctx, "SELECT query_id FROM "+s.readModelTable("trace_list_jobs")+" WHERE org_id=? AND space_id=? AND projection_context=? AND state='preparing' AND maintenance_generation=? AND expires_at>? AND (lease_until<? OR worker_id=?) ORDER BY created_at,query_id LIMIT 1 FOR UPDATE", org, space, projection, generation, now, now, worker).Scan(&id)
	if err == sql.ErrNoRows {
		return map[string]any{"supported": true, "contract": traceListPreparedContract, "job": nil}, nil
	}
	if err != nil {
		return nil, err
	}
	j, err := s.loadTraceListJob(ctx, tx, org, space, id, false)
	if err != nil {
		return nil, err
	}
	var random [32]byte
	if _, err = rand.Read(random[:]); err != nil {
		return nil, err
	}
	token := hex.EncodeToString(random[:])
	if _, err = tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_jobs")+" SET lease_token=?,lease_until=?,worker_id=? WHERE org_id=? AND space_id=? AND query_id=?", token, now+traceListPreparedLeaseSeconds, worker, org, space, id); err != nil {
		return nil, err
	}
	rows, err := scanReadModelRows(ctx, tx, "SELECT trace_id,source_revision FROM "+s.readModelTable("trace_list_rows")+" WHERE org_id=? AND space_id=? AND query_id=? AND prepared=FALSE ORDER BY trace_id LIMIT ?", org, space, id, limit)
	if err != nil {
		return nil, err
	}
	if err := s.traceListReuseProjections(ctx, tx, org, j.Request, rows, projectionBatchPayloadLimit-(128<<10)); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	job := traceListScope(j.Request)
	job["scope"] = traceListScope(j.Request)
	job["query_spec"] = j.Request.QuerySpec
	job["query_id"] = id
	job["lease_token"] = token
	job["maintenance_generation"] = generation
	job["candidates"] = rows
	return map[string]any{"supported": true, "contract": traceListPreparedContract, "job": job}, nil
}

// The maintenance fence and job lock cover the entire publication. Check all
// revisions before updating any row, including a possibly stale retry.
func (s *oceanBaseStore) traceListPublicationState(ctx context.Context, tx *sql.Tx, org string, p traceListPublishRequest) (map[string]bool, error) {
	args := []any{org, p.SpaceID, p.QueryID}
	revisions := make(map[string]int64, len(p.Rows))
	for _, row := range p.Rows {
		args = append(args, row.TraceID)
		revisions[row.TraceID] = row.SourceRevision
	}
	query := "SELECT r.trace_id,r.source_revision,r.prepared,s.source_revision FROM " + s.readModelTable("trace_list_rows") + " r JOIN " + s.readModelTable("trace_sources") + " s ON s.org_id=r.org_id AND s.space_id=r.space_id AND s.trace_id=r.trace_id WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND r.trace_id IN (" + placeholders(len(p.Rows)) + ")"
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	state := make(map[string]bool, len(p.Rows))
	for rows.Next() {
		var traceID string
		var revision, current int64
		var prepared bool
		if err := rows.Scan(&traceID, &revision, &prepared, &current); err != nil {
			return nil, err
		}
		if wanted, ok := revisions[traceID]; ok && wanted == revision && revision == current {
			state[traceID] = prepared
		}
	}
	return state, rows.Err()
}

func (s *oceanBaseStore) traceListPublish(ctx context.Context, org string, p traceListPublishRequest) (any, error) {
	if p.SpaceID == "" || len(p.SpaceID) > 255 || !projectionContextPattern.MatchString(p.QueryID) || p.LeaseToken == "" || len(p.LeaseToken) > 64 || p.MaintenanceGeneration < 1 || len(p.Rows) > 25 || len(p.Rows) == 0 && p.Failure == nil {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared publication")
	}
	if p.Failure != nil && (p.Failure.Code != 3035 && p.Failure.Code != 3036 || p.Failure.Reason == "" || len(p.Failure.Reason) > 255) {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared failure")
	}
	if p.Failure != nil && (!readModelTraceID.MatchString(p.Failure.TraceID) || p.Failure.SourceRevision < 1) {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared failure source")
	}
	seen := map[string]bool{}
	for _, row := range p.Rows {
		if err := validateTraceListPreparedRow(row); err != nil {
			return nil, err
		}
		if seen[row.TraceID] {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid duplicate prepared trace")
		}
		seen[row.TraceID] = true
	}
	tx, err := s.beginReadModel(ctx, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	enabled, generation, err := ingest.LockProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	if !enabled || generation != p.MaintenanceGeneration {
		return readModelUnsupported("maintenance_generation_changed"), nil
	}
	j, err := s.loadTraceListJob(ctx, tx, org, p.SpaceID, p.QueryID, true)
	if err == sql.ErrNoRows {
		return readModelUnsupported("preparation_not_found"), nil
	}
	if err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	previousPrepared := j.Prepared
	if j.Generation != generation {
		return readModelUnsupported("maintenance_generation_changed"), nil
	}
	if j.State != "preparing" || j.Expires <= now || j.Lease != p.LeaseToken || j.LeaseUntil <= now {
		return readModelUnsupported("preparation_lease_expired"), nil
	}
	if p.Failure != nil && p.Failure.TraceID != "" {
		var revision, current int64
		err = tx.QueryRowContext(ctx, "SELECT r.source_revision,s.source_revision FROM "+s.readModelTable("trace_list_rows")+" r JOIN "+s.readModelTable("trace_sources")+" s ON s.org_id=r.org_id AND s.space_id=r.space_id AND s.trace_id=r.trace_id WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND r.trace_id=?", org, p.SpaceID, p.QueryID, p.Failure.TraceID).Scan(&revision, &current)
		if err == sql.ErrNoRows || err == nil && (revision != p.Failure.SourceRevision || current != revision) {
			return readModelUnsupported("source_revision_changed"), nil
		}
		if err != nil {
			return nil, err
		}
	}
	if p.Failure != nil {
		j.State = "failed"
		j.Reason = p.Failure.Reason
		j.FailureCode = p.Failure.Code
	} else {
		state, stateErr := s.traceListPublicationState(ctx, tx, org, p)
		if stateErr != nil {
			return nil, stateErr
		}
		if len(state) != len(p.Rows) {
			return readModelUnsupported("source_revision_changed"), nil
		}
		for _, row := range p.Rows {
			if state[row.TraceID] {
				continue
			}
			// Nonmatches still count toward progress and window eligibility.
			// After validation and CAS, retain only that envelope. Page and
			// facet queries never consume the discarded display data.
			var key, canonical, facets any
			if row.Matches {
				key, _ = hex.DecodeString(row.SortKey)
				canonical = string(row.Row)
				encoded, _ := json.Marshal(row.Facets)
				facets = string(encoded)
			} else {
				row.Row, row.Facets, row.SortKey = nil, nil, ""
			}
			raw, _ := json.Marshal(row)
			if j.Bytes+int64(len(raw)) > traceListPreparedCacheLimit {
				j.State = "failed"
				j.Reason = "preparation_cache_limit"
				j.FailureCode = 3036
				break
			}
			_, err = tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_rows")+" SET prepared=TRUE,eligible=?,matches_query=?,sort_key=?,row_json=?,facets_json=?,encoded_bytes=? WHERE org_id=? AND space_id=? AND query_id=? AND trace_id=?", row.Eligible, row.Matches, key, canonical, facets, len(raw), org, p.SpaceID, p.QueryID, row.TraceID)
			if err != nil {
				return nil, err
			}
			j.Prepared++
			j.Bytes += int64(len(raw))
		}
		if j.Prepared == j.Total && j.State != "failed" {
			current, err := s.traceListSourcesCurrent(ctx, tx, org, p.QueryID, j)
			if err != nil {
				return nil, err
			}
			if !current {
				return readModelUnsupported("source_revision_changed"), nil
			}
			j.State = "ready"
		}
	}
	expires := j.Expires
	if j.Prepared > previousPrepared || p.Failure != nil {
		expires = now + traceListPreparedIdleSeconds
	}
	_, err = tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_jobs")+" SET state=?,reason=?,failure_code=?,prepared_count=?,cache_bytes=?,expires_at=?,lease_until=? WHERE org_id=? AND space_id=? AND query_id=?", j.State, j.Reason, j.FailureCode, j.Prepared, j.Bytes, expires, now+traceListPreparedLeaseSeconds, org, p.SpaceID, p.QueryID)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	result := traceListEnvelope(p.QueryID, j)
	result["published"] = true
	return result, nil
}
func (s *oceanBaseStore) traceListPage(ctx context.Context, org, space, id string, page, limit int) (any, error) {
	if space == "" || len(space) > 255 || !projectionContextPattern.MatchString(id) || page < 1 || page > 1000000 || limit < 1 || limit > 200 {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list page")
	}
	tx, err := s.beginReadModel(ctx, true)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	enabled, generation, err := ingest.ReadProjectionMaintenance(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return nil, err
	}
	j, err := s.loadTraceListJob(ctx, tx, org, space, id, false)
	if err == sql.ErrNoRows {
		return readModelUnsupported("preparation_not_found"), nil
	}
	if err != nil {
		return nil, err
	}
	if !enabled || generation != j.Generation {
		j.State = "preparing"
		j.Reason = "maintenance_generation_changed"
		return traceListEnvelope(id, j), nil
	}
	if j.Expires <= time.Now().Unix() {
		return traceListFailure(id, j, 3036, "preparation_expired"), nil
	}
	if j.State != "ready" {
		return traceListEnvelope(id, j), nil
	}
	current, err := s.traceListSourcesCurrent(ctx, tx, org, id, j)
	if err != nil {
		return nil, err
	}
	if !current {
		j.State = "preparing"
		j.Reason = "source_revision_changed"
		return traceListEnvelope(id, j), nil
	}
	table := s.readModelTable("trace_list_rows")
	scope := "org_id=? AND space_id=? AND query_id=?"
	args := []any{org, space, id}
	var total, windowTotal, prepared int
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE(SUM(matches_query),0),COALESCE(SUM(eligible),0),COALESCE(SUM(prepared),0) FROM "+table+" WHERE "+scope, args...).Scan(&total, &windowTotal, &prepared); err != nil {
		return nil, err
	}
	if prepared != j.Total {
		return traceListFailure(id, j, 3035, "preparation_incomplete"), nil
	}
	pageArgs := append(append([]any{}, args...), limit, (page-1)*limit)
	rows, err := scanReadModelRows(ctx, tx, "SELECT row_json,source_revision FROM "+table+" WHERE "+scope+" AND matches_query=TRUE ORDER BY sort_key ASC,BINARY trace_id ASC LIMIT ? OFFSET ?", pageArgs...)
	if err != nil {
		return nil, err
	}
	data := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		value, err := tracePageJSON(row["row_json"])
		if err != nil {
			return nil, err
		}
		value["sourceRevision"] = row["source_revision"]
		data = append(data, value)
	}
	facets := nativeFacets{"env": {}, "scene": {}, "username": {}, "tags": {}}
	for _, key := range []string{"env", "scene", "username", "tags"} {
		query := "SELECT j.value,COUNT(*) AS count FROM " + table + " r,JSON_TABLE(r.facets_json, '$." + key + "[*]' COLUMNS (value VARCHAR(1024) PATH '$')) j WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND r.matches_query=TRUE GROUP BY BINARY j.value,j.value ORDER BY BINARY j.value LIMIT 500"
		values, err := scanReadModelRows(ctx, tx, query, args...)
		if err != nil {
			return nil, err
		}
		if len(values) >= 500 {
			return traceListFailure(id, j, 3036, "facet_cardinality_exceeded"), nil
		}
		for _, v := range values {
			count, err := asInt64(v["count"])
			if err != nil {
				return nil, err
			}
			facets[key] = append(facets[key], nativeFacetValue{Value: v["value"], Count: int(count)})
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	result := traceListEnvelope(id, j)
	result["data"] = data
	result["facets"] = facets
	meta := traceListScope(j.Request)
	meta["contract"] = traceListPreparedContract
	meta["queryContract"] = traceListPreparedContract
	meta["queryMode"] = "prepared_read_model"
	meta["complete"] = true
	meta["singleSnapshot"] = true
	meta["query_id"] = id
	meta["query_spec"] = j.Request.QuerySpec
	meta["scope"] = traceListScope(j.Request)
	meta["page"] = page
	meta["limit"] = limit
	meta["totalItems"] = total
	meta["windowTotalItems"] = windowTotal
	meta["totalPages"] = (total + limit - 1) / limit
	meta["environmentSemantics"] = "root-span-resource-v1"
	meta["userIdentitySemantics"] = "trace-sdk-user-id-v1"
	result["meta"] = meta
	raw, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	if len(raw) > projectionBatchPayloadLimit {
		return traceListFailure(id, j, 3036, "preparation_page_payload_limit"), nil
	}
	return result, nil
}
func (h *handler) traceListPreparedAction(r *http.Request, ctx context.Context, org, action string) (any, error) {
	if action == "list-prepare" || action == "list-publish" {
		if r.Method != http.MethodPost {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list method")
		}
		if action == "list-prepare" {
			var p traceListPrepareRequest
			if err := decodeReadModelJSON(r, &p); err != nil {
				return nil, err
			}
			return h.backend.traceListPrepare(ctx, org, p)
		}
		var p traceListPublishRequest
		if err := decodeReadModelJSON(r, &p); err != nil {
			return nil, err
		}
		return h.backend.traceListPublish(ctx, org, p)
	}
	if r.Method != http.MethodGet {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list method")
	}
	q := r.URL.Query()
	allowed := map[string]bool{"space_id": true}
	if action == "list-page" {
		for _, v := range []string{"query_id", "page", "limit"} {
			allowed[v] = true
		}
	} else {
		for _, v := range []string{"projection_context", "worker_id", "limit"} {
			allowed[v] = true
		}
	}
	for k, v := range q {
		if !allowed[k] || len(v) != 1 {
			return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared list parameter: %s", k)
		}
	}
	if action == "list-page" {
		page, limit := 1, 20
		var err error
		if q.Get("page") != "" {
			page, err = strconv.Atoi(q.Get("page"))
			if err != nil {
				return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid page")
			}
		}
		if q.Get("limit") != "" {
			limit, err = strconv.Atoi(q.Get("limit"))
			if err != nil {
				return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid limit")
			}
		}
		return h.backend.traceListPage(ctx, org, q.Get("space_id"), q.Get("query_id"), page, limit)
	}
	limit := 1
	if q.Get("limit") != "" {
		limit, _ = strconv.Atoi(q.Get("limit"))
	}
	if q.Get("space_id") == "" || len(q.Get("space_id")) > 255 || !projectionContextPattern.MatchString(q.Get("projection_context")) || q.Get("worker_id") == "" || len(q.Get("worker_id")) > 255 || limit < 1 || limit > 25 {
		return nil, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid prepared worker request")
	}
	return h.backend.traceListWork(ctx, org, q.Get("space_id"), q.Get("projection_context"), q.Get("worker_id"), limit)
}

// Match the worker's observation gate before selecting any display data.
// A single-span Trace has only one observation to test for model predicates.
func traceListProjectionFilters(spec map[string]any) (full, singleSpan, raw bool) {
	filters, _ := spec["filters"].([]any)
	for _, item := range filters {
		filter, _ := item.(map[string]any)
		field, _ := filter["field"].(string)
		switch field {
		case "attributes.gen_ai.input.messages", "attributes.gen_ai.output.messages", "ioPreview":
			full = true
		case "attributes.gen_ai.request.model":
			singleSpan = true
		case "attributes.gen_ai.usage.input_tokens", "attributes.gen_ai.usage.output_tokens",
			"attributes.gen_ai.usage.total_tokens", "attributes.langfuse.trace.tags":
			// Canonical Trace fields even though their names start with attributes.
		default:
			if strings.HasPrefix(field, "attributes.") || strings.HasPrefix(field, "resource.attributes.") {
				return false, false, true
			}
		}
	}
	return full, singleSpan, false
}

// The publisher and query normalizer both use Python's str.lower(). Binary
// LOCATE keeps percent, underscore and Unicode literal. Only the two root IO
// clauses are proven here. Python still evaluates every other predicate.
func traceListKeywordPredicate(spec map[string]any) (string, []any) {
	searchType, present := spec["searchType"]
	if !present {
		searchType = spec["search_type"]
	}
	var conditions []string
	var args []any
	if value, ok := spec["keyword"].(string); ok && value != "" && (searchType == "input" || searchType == "output") {
		column := "input_text"
		if searchType == "output" {
			column = "output_text"
		}
		conditions = append(conditions, "LOCATE(BINARY ?,BINARY p."+column+")>0")
		args = append(args, value)
	}
	if value, ok := spec["input_keyword"].(string); ok && value != "" {
		conditions = append(conditions, "LOCATE(BINARY ?,BINARY p.input_text)>0")
		args = append(args, value)
	}
	return strings.Join(conditions, " AND "), args
}

// Metadata contains synthetic nulls for absent keys. Only the original key
// set can distinguish an absent legacy flag from an invalid explicit null.
func traceListKeywordComplete(row map[string]any, keys string) bool {
	var original []string
	if json.Unmarshal([]byte(keys), &original) != nil ||
		!slices.Contains(original, "attributes.gen_ai.input.messages") ||
		!slices.Contains(original, "attributes.gen_ai.output.messages") {
		return false
	}
	if slices.Contains(original, "_contentComplete") {
		return row["_contentComplete"] == true
	}
	return row["_contentComplete"] == nil
}

// Read up to 25 clean projections in two statements under the maintenance
// fence. Both stages bind each Trace to its manifest revision and require the
// entire source to lie inside the window. All misses retain the raw fallback.
func (s *oceanBaseStore) traceListReuseProjections(ctx context.Context, tx *sql.Tx, org string, p traceListPrepareRequest, candidates []map[string]any, budget int64) error {
	full, singleSpan, raw := traceListProjectionFilters(p.QuerySpec)
	if raw || len(candidates) == 0 || budget <= 0 {
		return nil
	}
	if ready, err := ingest.TraceProjectionSummaryColumnsReady(ctx, tx, s.cfg.TablePrefix); err != nil || !ready {
		return err
	}
	keyword, keywordArgs := traceListKeywordPredicate(p.QuerySpec)
	if !full && keyword != "" {
		ready, err := ingest.TraceProjectionRowKeysReady(ctx, tx, s.cfg.TablePrefix)
		if err != nil {
			return err
		}
		full = !ready
	}
	column := "p." + ingest.TraceProjectionMetadataColumn
	maxBytes := int64(traceListPreparedRowLimit)
	if full {
		column = "p." + ingest.TraceProjectionContentColumn
		maxBytes = 2 << 20
		keyword, keywordArgs = "", nil
	}
	sizeSQL := "OCTET_LENGTH(" + column + ")+OCTET_LENGTH(p.preview_json)+100"
	columns := column + ",p.preview_json"
	from := " FROM " + s.readModelTable("trace_projections") + " p JOIN " + s.readModelTable("trace_sources") + " s ON s.org_id=p.org_id AND s.space_id=p.space_id AND s.trace_id=p.trace_id"
	where := " WHERE p.org_id=? AND p.space_id=? AND p.projection_context=? AND p.semantics_version=1 AND s.source_revision=p.source_revision AND s.dirty=FALSE AND s.scope_valid=TRUE"
	scope := []any{org, p.SpaceID, p.ProjectionContext}
	if p.User != "" {
		where += " AND BINARY s.user_id=BINARY ?"
		scope = append(scope, p.User)
	}
	if p.AgentProduct != "" {
		where += " AND BINARY s.agent_product=BINARY ?"
		scope = append(scope, p.AgentProduct)
	}
	where += " AND s.min_timestamp>=? AND s.max_timestamp<?"
	scope = append(scope, p.From*1000000, p.To*1000000)
	if singleSpan {
		where += " AND p.node_count=1"
	}
	if keyword != "" {
		sizeSQL += "+OCTET_LENGTH(p." + ingest.TraceProjectionRowKeysColumn + ")"
		columns += ",p." + ingest.TraceProjectionRowKeysColumn + ",(" + keyword + ")"
		where += " AND OCTET_LENGTH(p.input_text)+OCTET_LENGTH(p.output_text)<=2097152"
	}
	query := func(selectSQL string, batch []map[string]any, args []any) (string, []any) {
		args = append(args, scope...)
		for _, item := range batch {
			args = append(args, item["trace_id"], item["source_revision"])
		}
		pairs := strings.TrimSuffix(strings.Repeat("(?,?),", len(batch)), ",")
		return "SELECT p.trace_id," + selectSQL + from + where + " AND (p.trace_id,p.source_revision) IN (" + pairs + ")", args
	}
	check, args := query(sizeSQL+" AS size", candidates, nil)
	sizes := map[string]int64{}
	if err := scanReadModelRowsEach(ctx, tx, check, args, func(values map[string]any) error {
		size, err := asInt64(values["size"])
		if err != nil {
			return err
		}
		id, _ := values["trace_id"].(string)
		sizes[id] = size
		return nil
	}); err != nil {
		return err
	}
	// Reserve persisted bytes in manifest order, independent of SQL row order.
	remaining := budget
	selected := make([]map[string]any, 0, len(candidates))
	byID := make(map[string]map[string]any, len(candidates))
	for _, item := range candidates {
		id, _ := item["trace_id"].(string)
		size := sizes[id]
		if size > 0 && size <= maxBytes && size <= remaining {
			selected = append(selected, item)
			byID[id] = item
			remaining -= size
		}
	}
	if len(selected) == 0 {
		return nil
	}
	fetch, args := query(columns, selected, keywordArgs)
	rows, err := tx.QueryContext(ctx, fetch, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, document, preview, keys string
		var matched bool
		dest := []any{&id, &document, &preview}
		if keyword != "" {
			dest = append(dest, &keys, &matched)
		}
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		item := byID[id]
		row, err := tracePageJSON(document)
		if err != nil || item == nil || row["trace_id"] != id {
			continue
		}
		if full {
			_, input := row["attributes.gen_ai.input.messages"]
			_, output := row["attributes.gen_ai.output.messages"]
			if complete, present := row["_contentComplete"]; !input || !output || present && complete != true {
				continue
			}
		} else if keyword != "" {
			if !traceListKeywordComplete(row, keys) {
				continue
			}
			row["_contentComplete"] = true
		}
		io, err := tracePageJSON(preview)
		if err != nil || io == nil {
			continue
		}
		row["ioPreview"] = io
		row["sourceRevision"] = item["source_revision"]
		encoded, err := json.Marshal(row)
		if err != nil {
			return err
		}
		// HTML/control escaping can expand stored text on the wire.
		size := int64(len(encoded)) + 100
		if size > maxBytes || size > budget {
			continue
		}
		budget -= size
		item["projection"] = row
		item["projection_content_complete"] = full
		if keyword != "" {
			item["projection_keyword_match"] = matched
		}
	}
	return rows.Err()
}

// Revisions change independently: retain completed summaries for unaffected
// candidates instead of restarting the entire frozen window on every ingest.
// The caller holds the maintenance fence and job lock, so the metadata manifest
// cannot race a tracked raw mutation while it is reconciled.
func (s *oceanBaseStore) refreshTraceListManifest(ctx context.Context, tx *sql.Tx, org, id string, j traceListJob, generation, now int64) (traceListJob, error) {
	where, args := traceListCandidateWhere(org, j.Request)
	var count int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, args...).Scan(&count); err != nil {
		return j, err
	}
	// Revisions are only comparable within a maintenance generation. Clear
	// the old proof even if this refresh cannot admit a replacement manifest.
	generationChanged := j.Generation != generation
	if generationChanged {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable("trace_list_rows")+" WHERE org_id=? AND space_id=? AND query_id=?", org, j.Request.SpaceID, id); err != nil {
			return j, err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_jobs")+" SET lease_token='',lease_until=0,worker_id='' WHERE org_id=? AND space_id=? AND query_id=?", org, j.Request.SpaceID, id); err != nil {
			return j, err
		}
		j.Lease, j.LeaseUntil = "", 0
		j.Prepared, j.Bytes = 0, 0
	}
	j.Generation = generation
	j.State = "preparing"
	j.Reason = ""
	j.FailureCode = 0
	if count > traceListPreparedCandidateLimit {
		j.State = "failed"
		j.Reason = "preparation_candidate_limit"
		j.FailureCode = 3036
		j.Total = count
	} else {
		if !generationChanged {
			query := "DELETE r FROM " + s.readModelTable("trace_list_rows") + " r LEFT JOIN " + s.readModelTable("trace_sources") + " s ON s.org_id=r.org_id AND s.space_id=r.space_id AND s.trace_id=r.trace_id WHERE r.org_id=? AND r.space_id=? AND r.query_id=? AND (s.trace_id IS NULL OR s.source_revision<>r.source_revision OR NOT (" + where + "))"
			values := append([]any{org, j.Request.SpaceID, id}, args...)
			if _, err := tx.ExecContext(ctx, query, values...); err != nil {
				return j, err
			}
		}
		values := append([]any{id}, args...)
		if _, err := tx.ExecContext(ctx, "INSERT IGNORE INTO "+s.readModelTable("trace_list_rows")+" (org_id,space_id,query_id,trace_id,source_revision) SELECT s.org_id,s.space_id,?,s.trace_id,s.source_revision FROM "+s.readModelTable("trace_sources")+" s WHERE "+where, values...); err != nil {
			return j, err
		}
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(SUM(prepared),0),COALESCE(SUM(encoded_bytes),0) FROM "+s.readModelTable("trace_list_rows")+" WHERE org_id=? AND space_id=? AND query_id=?", org, j.Request.SpaceID, id).Scan(&j.Total, &j.Prepared, &j.Bytes); err != nil {
			return j, err
		}
		if j.Total != count {
			return j, errors.NewInternalf(errors.CodeInternal, "prepared candidate manifest mismatch")
		}
		if j.Prepared == j.Total {
			j.State = "ready"
		}
	}
	j.Expires = now + traceListPreparedIdleSeconds
	_, err := tx.ExecContext(ctx, "UPDATE "+s.readModelTable("trace_list_jobs")+" SET state=?,reason=?,failure_code=?,maintenance_generation=?,candidate_count=?,prepared_count=?,cache_bytes=?,expires_at=? WHERE org_id=? AND space_id=? AND query_id=?", j.State, j.Reason, j.FailureCode, j.Generation, j.Total, j.Prepared, j.Bytes, j.Expires, org, j.Request.SpaceID, id)
	return j, err
}
