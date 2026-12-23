package ingest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
)

var (
	errTraceDeletionBusy        = errors.New(errors.TypeAlreadyExists, errors.CodeAlreadyExists, "source_busy")
	errTraceNotDeletable        = errors.New(errors.TypeForbidden, errors.CodeForbidden, "trace_not_deletable")
	errTraceDeletionInvalid     = errors.New(errors.TypeInvalidInput, errors.CodeInvalidInput, "invalid_request")
	errTraceDeletionAbsent      = errors.New(errors.TypeNotFound, errors.CodeNotFound, "request_not_found")
	errTraceDeletionUnavailable = errors.New(errors.TypeInternal, errors.CodeInternal, "unavailable")
	errDeletedTraceReplay       = errors.New(errors.TypeNotFound, errors.CodeNotFound, "trace_deleted")
	traceDeletionID             = regexp.MustCompile("^[0-9a-f]{32}$")
)

type traceOwnership struct {
	SourceID   string   `json:"source_id,omitempty"`
	Epoch      string   `json:"epoch,omitempty"`
	Owners     []string `json:"owners,omitempty"`
	Native     bool     `json:"native,omitempty"`
	Incomplete bool     `json:"incomplete,omitempty"`
}

func (o *traceOwnership) observe(agent string, native bool) {
	o.Native = o.Native || native
	if agent == "" {
		o.Incomplete = true
	} else if !slices.Contains(o.Owners, agent) {
		// Bound the ownership metadata for a shared Trace. A truncated owner set
		// can neither prove exclusive ownership nor rule out an Agent.
		if len(o.Owners) == 32 {
			o.Incomplete = true
			return
		}
		o.Owners = append(o.Owners, agent)
	}
}

func (o traceOwnership) exclusivelyOwnedBy(agent string) bool {
	return !o.Incomplete && o.Native && len(o.Owners) == 1 && o.Owners[0] == agent
}

func (o traceOwnership) entirelyForeignTo(agent string) bool {
	return !o.Incomplete && len(o.Owners) > 0 && !slices.Contains(o.Owners, agent)
}

type deletionAgent struct {
	Org   string `json:"org_id"`
	Space string `json:"space_id"`
	Agent string `json:"agent_id"`
}

type traceDeletionSource struct {
	deletionAgent
	Trace  string `json:"trace_id"`
	Source string `json:"source_id"`
}

type traceDeletionInput struct {
	deletionAgent
	RequestID string   `json:"request_id"`
	ActorKey  string   `json:"actor_key_id"`
	WriterID  string   `json:"writer_id"`
	TraceIDs  []string `json:"trace_ids"`
}

type traceDeletionResult struct {
	Phase   string                `json:"phase"`
	Sources []traceDeletionSource `json:"sources"`
}

type traceDeletionCommand struct {
	traceDeletionResult
	TraceIDs []string
}

type traceDeletionStore struct {
	db            *sql.DB
	prefix        string
	epoch         string
	configuredOrg string
	history       migrationHistory
}

// Only an offline migration can add locators. Live withdrawal may remove
// them, so a negative probe stays valid until the next provider restart.
// Never reuse it across restarts, even for the same installation ID.
type migrationHistory uint8

const (
	checkAllHistory migrationHistory = iota // Also the safe default without a successful probe.
	mixedHistoryOnly
	noMigrationHistory
)

func (s *traceDeletionStore) probeMigrationHistory(ctx context.Context) error {
	s.history = checkAllHistory
	table := s.table("diagnosis_mixed")
	var present, retired bool
	err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+table+"), EXISTS(SELECT 1 FROM "+table+" WHERE span_id='')").Scan(&present, &retired)
	if err != nil {
		return err
	}
	if !retired {
		s.history = mixedHistoryOnly
		if !present {
			s.history = noMigrationHistory
		}
	}
	return nil
}

func newTraceDeletionStore(db *sql.DB, prefix, configuredOrg string) traceDeletionStore {
	// Set a new epoch only after every writer to the target storage binding runs
	// the coordinated code. An unset epoch never establishes new proof.
	epoch := strings.TrimSpace(os.Getenv("AIVISION_TRACE_DELETION_EPOCH"))
	if len(epoch) > 255 {
		epoch = ""
	}
	return traceDeletionStore{db: db, prefix: prefix, epoch: epoch, configuredOrg: configuredOrg}
}

const (
	agentDeletionTable         = "trace_delete_agents"
	writerDeletionTable        = "trace_delete_writers"
	commandDeletionTable       = "trace_delete_commands"
	ownershipDeletionTable     = "trace_delete_ownership"
	markerDeletionTable        = "trace_delete_markers"
	evidenceDeletionTable      = "trace_delete_evidence"
	evidenceMediaDeletionTable = "trace_delete_evidence_media"
)

func ensureTraceDeletionSchema(ctx context.Context, db *sql.DB, prefix string) error {
	if !tablePrefixPattern.MatchString(prefix) {
		return errTraceDeletionInvalid
	}
	tables := []struct{ name, columns string }{
		{agentDeletionTable, `org_id VARBINARY(255) NOT NULL, space_id VARBINARY(255) NOT NULL, agent_id VARBINARY(255) NOT NULL,
 gate_request VARBINARY(128) NOT NULL DEFAULT '', PRIMARY KEY(org_id,space_id,agent_id)`},
		{writerDeletionTable, `org_id VARBINARY(255) NOT NULL, space_id VARBINARY(255) NOT NULL, agent_id VARBINARY(255) NOT NULL,
 writer_id VARBINARY(128) NOT NULL, released BOOLEAN NOT NULL DEFAULT FALSE, PRIMARY KEY(org_id,space_id,agent_id,writer_id), KEY idx_active(org_id,space_id,agent_id,released)`},
		{commandDeletionTable, `org_id VARBINARY(255) NOT NULL, space_id VARBINARY(255) NOT NULL, agent_id VARBINARY(255) NOT NULL,
 request_id VARBINARY(128) NOT NULL, actor_key_id VARBINARY(255) NOT NULL, phase VARCHAR(16) NOT NULL,
 trace_ids LONGTEXT NOT NULL, sources LONGTEXT NOT NULL, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
 PRIMARY KEY(org_id,space_id,agent_id,request_id)`},
		{ownershipDeletionTable, `org_id VARBINARY(255) NOT NULL, space_id VARBINARY(255) NOT NULL, trace_id VARBINARY(32) NOT NULL,
 provenance LONGTEXT NOT NULL, revision_floor BIGINT NOT NULL DEFAULT 0, PRIMARY KEY(org_id,space_id,trace_id)`},
		{markerDeletionTable, `org_id VARBINARY(255) NOT NULL, space_id VARBINARY(255) NOT NULL, trace_id VARBINARY(32) NOT NULL,
 agent_id VARBINARY(255) NOT NULL, PRIMARY KEY(org_id,space_id,trace_id,agent_id)`},
		{evidenceDeletionTable, `org_id VARBINARY(255) NOT NULL, space_id VARBINARY(255) NOT NULL, trace_id VARBINARY(32) NOT NULL,
 source_id VARBINARY(32) NOT NULL, artifact_trace_id VARBINARY(32) NOT NULL, artifact_span_id VARBINARY(16) NOT NULL,
 PRIMARY KEY(org_id,space_id,trace_id,source_id,artifact_trace_id,artifact_span_id),
 KEY idx_artifact(org_id,space_id,artifact_trace_id,artifact_span_id)`},
		{evidenceMediaDeletionTable, `org_id VARBINARY(255) NOT NULL, space_id VARBINARY(255) NOT NULL, trace_id VARBINARY(32) NOT NULL,
 span_id VARBINARY(16) NOT NULL, agent_id VARBINARY(255) NOT NULL, PRIMARY KEY(org_id,space_id,trace_id,span_id,agent_id)`},
	}
	for _, table := range tables {
		_, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+tableName(prefix, table.name)+" ("+table.columns+")")
		if err != nil {
			return errors.WrapInternalf(err, errors.CodeInternal, "create %s", table.name)
		}
	}
	return nil
}

func (s traceDeletionStore) table(name string) string { return tableName(s.prefix, name) }

func (a deletionAgent) args() []any { return []any{a.Org, a.Space, a.Agent} }
func (a deletionAgent) valid() bool {
	return a.Org != "" && a.Space != "" && a.Agent != "" && len(a.Org) <= 255 && len(a.Space) <= 255 && len(a.Agent) <= 255
}

const deletionAgentWhere = "org_id=? AND space_id=? AND agent_id=?"
const deletionTraceWhere = "org_id=? AND space_id=? AND trace_id=?"
const storedDeletionTraceWhere = deletionTraceWhere + " AND BINARY org_id=BINARY ? AND BINARY space_id=BINARY ? AND BINARY trace_id=BINARY ?"
const deletionRejectedBusy = "rejected_busy"
const deletionRejectedScope = "rejected_scope"

func acceptsTraceDeletionID(id string) bool {
	return traceDeletionID.MatchString(id) && id != strings.Repeat("0", 32)
}

func canonicalDeletionIDs(ids []string) ([]string, error) {
	if len(ids) == 0 || len(ids) > 1000 {
		return nil, errTraceDeletionInvalid
	}
	result := make([]string, len(ids))
	for i, id := range ids {
		result[i] = strings.ToLower(id)
		if !acceptsTraceDeletionID(result[i]) {
			return nil, errTraceDeletionInvalid
		}
	}
	slices.Sort(result)
	return slices.Compact(result), nil
}

func (s traceDeletionStore) readGate(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, a deletionAgent) (string, error) {
	var command string
	err := q.QueryRowContext(ctx, "SELECT gate_request FROM "+s.table(agentDeletionTable)+" WHERE "+deletionAgentWhere, a.args()...).Scan(&command)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return command, err
}

func (s traceDeletionStore) lockGate(ctx context.Context, tx *sql.Tx, a deletionAgent) (string, error) {
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+s.table(agentDeletionTable)+" (org_id,space_id,agent_id) VALUES (?,?,?) ON DUPLICATE KEY UPDATE agent_id=VALUES(agent_id)", a.args()...); err != nil {
		return "", err
	}
	var command string
	err := tx.QueryRowContext(ctx, "SELECT gate_request FROM "+s.table(agentDeletionTable)+" WHERE "+deletionAgentWhere+" FOR UPDATE", a.args()...).Scan(&command)
	return command, err
}

func (s traceDeletionStore) setGate(ctx context.Context, tx *sql.Tx, a deletionAgent, request string) error {
	_, err := tx.ExecContext(ctx, "UPDATE "+s.table(agentDeletionTable)+" SET gate_request=? WHERE "+deletionAgentWhere, append([]any{request}, a.args()...)...)
	return err
}

func (s traceDeletionStore) lockTrace(ctx context.Context, tx *sql.Tx, key traceSourceKey) (traceOwnership, error) {
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+s.table(ownershipDeletionTable)+" (org_id,space_id,trace_id,provenance) VALUES (?,?,?,'') ON DUPLICATE KEY UPDATE trace_id=VALUES(trace_id)", key.OrgID, key.SpaceID, key.TraceID); err != nil {
		return traceOwnership{}, err
	}
	return s.readOwnership(ctx, tx, key, true)
}

func (s traceDeletionStore) readOwnership(ctx context.Context, tx *sql.Tx, key traceSourceKey, lock bool) (traceOwnership, error) {
	query := "SELECT provenance FROM " + s.table(ownershipDeletionTable) + " WHERE " + deletionTraceWhere
	if lock {
		query += " FOR UPDATE"
	}
	var encoded string
	err := tx.QueryRowContext(ctx, query, key.OrgID, key.SpaceID, key.TraceID).Scan(&encoded)
	var owner traceOwnership
	if errors.Is(err, sql.ErrNoRows) {
		return owner, nil
	}
	if err != nil {
		return owner, err
	}
	if encoded != "" {
		err = json.Unmarshal([]byte(encoded), &owner)
	}
	return owner, err
}

func (s traceDeletionStore) hasRetainedData(ctx context.Context, tx *sql.Tx, key traceSourceKey) (bool, error) {
	tables, err := s.retainedTraceTables(ctx, tx)
	if err != nil {
		return false, err
	}
	for _, table := range tables {
		query := "SELECT 1 FROM " + s.table(table) + " WHERE " + deletionTraceWhere + " LIMIT 1 FOR UPDATE"
		var found int
		err := tx.QueryRowContext(ctx, query, key.OrgID, key.SpaceID, key.TraceID).Scan(&found)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}
	return false, nil
}

func (s traceDeletionStore) saveOwnership(ctx context.Context, tx *sql.Tx, key traceSourceKey, owner traceOwnership) error {
	raw, err := json.Marshal(owner)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "UPDATE "+s.table(ownershipDeletionTable)+" SET provenance=? WHERE "+deletionTraceWhere, string(raw), key.OrgID, key.SpaceID, key.TraceID)
	return err
}

func newDeletionSourceID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (s traceDeletionStore) marked(ctx context.Context, tx *sql.Tx, key traceSourceKey, agent string) (bool, error) {
	values := []any{key.OrgID, key.SpaceID, key.TraceID}
	where := deletionTraceWhere
	if agent != "" {
		where += " AND agent_id=?"
		values = append(values, agent)
	}
	var one int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+s.table(markerDeletionTable)+" WHERE "+where+" LIMIT 1 FOR UPDATE", values...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

const storedIdentityPrefix = `CASE WHEN JSON_VALID(resource_attributes) THEN COALESCE(JSON_UNQUOTE(JSON_EXTRACT(resource_attributes, '$."`
const storedIdentitySuffix = `"')), '') ELSE '' END`
const storedTraceAgent = storedIdentityPrefix + trustedDeletionAgent + storedIdentitySuffix
const storedTraceSpace = storedIdentityPrefix + trustedSpaceIDKey + storedIdentitySuffix
const storedTraceOrg = storedIdentityPrefix + trustedOrgIDKey + storedIdentitySuffix

func (s traceDeletionStore) verifyStoredOwners(ctx context.Context, tx *sql.Tx, keys []traceSourceKey, owners []string) error {
	allowed := strings.TrimSuffix(strings.Repeat("?,", len(owners)), ",")
	for start := 0; start < len(keys); start += traceCoordinationBatchSize {
		batch := keys[start:min(start+traceCoordinationBatchSize, len(keys))]
		predicate, values := traceKeysSQL(batch)
		values = append(values, values...)
		for _, owner := range owners {
			values = append(values, owner)
		}
		for _, table := range []string{"traces", "logs", "trace_media", "trace_media_original"} {
			ownerCheck := "BINARY (" + storedTraceAgent + ") NOT IN (" + allowed + ")"
			if table == "trace_media" || table == "trace_media_original" {
				ownerCheck = "BINARY agent_id NOT IN (" + allowed + ")"
			} else {
				// The old span/log upsert may move a CI-equal key. Check
				// trusted scope recorded with the row as well as its PK.
				ownerCheck += " OR BINARY (" + storedTraceSpace + ")<>BINARY space_id"
				if s.configuredOrg == "" {
					ownerCheck += " OR BINARY (" + storedTraceOrg + ")<>BINARY org_id"
				}
			}
			query := "SELECT 1 FROM " + s.table(table) + " WHERE " + predicate + " AND (NOT " + exactTraceKeysSQL(len(batch)) + " OR " + ownerCheck + ") LIMIT 1 FOR UPDATE"
			var row int
			err := tx.QueryRowContext(ctx, query, values...).Scan(&row)
			switch {
			case err == nil:
				return errTraceNotDeletable
			case !errors.Is(err, sql.ErrNoRows):
				return err
			}
		}
	}
	return nil
}

func (s traceDeletionStore) selectOwned(ctx context.Context, tx *sql.Tx, a deletionAgent, ids []string, artifactKeys []traceSourceKey) ([]traceDeletionSource, error) {
	result := make([]traceDeletionSource, 0, len(ids))
	keys := make([]traceSourceKey, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, traceSourceKey{a.Org, a.Space, id})
	}
	lockKeys := append(slices.Clone(keys), artifactKeys...)
	slices.SortFunc(lockKeys, compareSourceKeys)
	ownership, err := s.lockTraceKeys(ctx, tx, slices.Compact(lockKeys))
	if err != nil {
		return nil, err
	}
	// All Trace keys are held before examining any of their current artifact
	// rows. Ingest uses the same order for multi-Trace writes.
	optional, err := s.optionalPurgeTables(ctx, tx)
	if err != nil {
		return nil, err
	}
	var statistics []string
	for _, table := range []string{"trace_statistics", "call_statistics"} {
		if optional[table] {
			statistics = append(statistics, table)
		}
	}
	retained, err := s.findRetainedTraceKeys(ctx, tx, keys, false, statistics...)
	if err != nil {
		return nil, err
	}
	var owned, foreign []traceSourceKey
	for _, key := range keys {
		if !retained[key] {
			// Provenance may outlive an orphan attachment or a moved log.
			// Preserve that history without treating the absent ID as a deletion.
			continue
		}
		owner := ownership[key]
		switch {
		case owner.SourceID == "" || owner.Epoch != s.epoch:
			return nil, errTraceNotDeletable
		case owner.exclusivelyOwnedBy(a.Agent):
			owned = append(owned, key)
			result = append(result, traceDeletionSource{a, key.TraceID, owner.SourceID})
		case owner.entirelyForeignTo(a.Agent):
			foreign = append(foreign, key)
		default:
			return nil, errTraceNotDeletable
		}
	}
	// Directly removing a mixed trace must not leave its copied evidence
	// behind. A source deletion already covering that evidence is safe.
	locations, err := s.migratedLocations(ctx, tx, owned, false)
	if err != nil {
		return nil, err
	}
	if len(locations) != 0 {
		linked, err := s.linkedTraceArtifacts(ctx, tx, result)
		if err != nil {
			return nil, err
		}
		for _, artifact := range linked {
			delete(locations, artifact)
		}
		if len(locations) != 0 {
			return nil, errTraceNotDeletable
		}
	}
	if err = s.verifyStoredOwners(ctx, tx, owned, []string{a.Agent}); err != nil {
		return nil, err
	}
	for _, key := range foreign {
		if err = s.verifyStoredOwners(ctx, tx, []traceSourceKey{key}, ownership[key].Owners); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (s traceDeletionStore) loadCommand(ctx context.Context, tx *sql.Tx, input traceDeletionInput) (traceDeletionCommand, error) {
	var command traceDeletionCommand
	var ids, sources string
	err := tx.QueryRowContext(ctx, "SELECT phase,trace_ids,sources FROM "+s.table(commandDeletionTable)+" WHERE "+deletionAgentWhere+" AND request_id=?", append(input.args(), input.RequestID)...).Scan(&command.Phase, &ids, &sources)
	if errors.Is(err, sql.ErrNoRows) {
		return command, errTraceDeletionAbsent
	}
	if err != nil {
		return command, err
	}
	if err = json.Unmarshal([]byte(ids), &command.TraceIDs); err != nil {
		return command, err
	}
	err = json.Unmarshal([]byte(sources), &command.Sources)
	return command, err
}

func (s traceDeletionStore) insertCommand(ctx context.Context, tx *sql.Tx, input traceDeletionInput, phase string, sources []traceDeletionSource) error {
	ids, err := json.Marshal(input.TraceIDs)
	if err != nil {
		return err
	}
	selected, err := json.Marshal(sources)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+s.table(commandDeletionTable)+" (org_id,space_id,agent_id,request_id,actor_key_id,phase,trace_ids,sources) VALUES (?,?,?,?,?,?,?,?)", append(input.args(), input.RequestID, input.ActorKey, phase, string(ids), string(selected))...)
	return err
}

func (s traceDeletionStore) rejectBegin(ctx context.Context, tx *sql.Tx, input traceDeletionInput, phase string) (traceDeletionResult, error) {
	// Reject this durable command ID before replying. A delayed driver may
	// repeat begin after the blocker clears and the coordinator is terminal.
	input.TraceIDs = []string{}
	result := traceDeletionResult{Phase: phase, Sources: []traceDeletionSource{}}
	return result, s.insertCommand(ctx, tx, input, phase, result.Sources)
}

func (s traceDeletionStore) setCommandPhase(ctx context.Context, tx *sql.Tx, input traceDeletionInput, phase string) error {
	_, err := tx.ExecContext(ctx, "UPDATE "+s.table(commandDeletionTable)+" SET phase=? WHERE "+deletionAgentWhere+" AND request_id=?", append([]any{phase}, append(input.args(), input.RequestID)...)...)
	return err
}

func (s traceDeletionStore) resolve(ctx context.Context, tx *sql.Tx, input traceDeletionInput) (traceDeletionResult, error) {
	result := traceDeletionResult{Phase: "open", Sources: []traceDeletionSource{}}
	var retired map[traceEvidenceArtifact]bool
	if s.history == checkAllHistory {
		keys := make([]traceSourceKey, len(input.TraceIDs))
		for i, id := range input.TraceIDs {
			keys[i] = traceSourceKey{input.Org, input.Space, id}
		}
		// Lock in primary-key order across batches, without changing response order.
		slices.SortFunc(keys, compareSourceKeys)
		var err error
		retired, err = s.migratedLocations(ctx, tx, slices.Compact(keys), true)
		if err != nil {
			return result, err
		}
	}
	for _, id := range input.TraceIDs {
		key := traceSourceKey{input.Org, input.Space, id}
		if retired[traceEvidenceArtifact{trace: key}] {
			continue
		}
		ownership, err := s.readOwnership(ctx, tx, key, false)
		if err != nil {
			return result, err
		}
		if ownership.Epoch != s.epoch || s.epoch == "" || len(ownership.Owners) != 1 || !ownership.exclusivelyOwnedBy(ownership.Owners[0]) {
			continue
		}
		agent := ownership.Owners[0]
		if input.Agent != "" && input.Agent != agent {
			continue
		}
		source := traceDeletionSource{deletionAgent{input.Org, input.Space, agent}, id, ownership.SourceID}
		gate, err := s.readGate(ctx, tx, source.deletionAgent)
		if err != nil {
			return result, err
		}
		if gate != "" {
			return result, errTraceDeletionBusy
		}
		result.Sources = append(result.Sources, source)
	}
	return result, nil
}

func (s traceDeletionStore) optionalPurgeTables(ctx context.Context, tx *sql.Tx) (map[string]bool, error) {
	names := []string{"trace_sources", "trace_projections", "trace_statistics", "call_statistics"}
	args := make([]any, 0, len(names))
	for _, name := range names {
		args = append(args, s.prefix+"_"+name)
	}
	rows, err := tx.QueryContext(ctx, "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (?,?,?,?)", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	optional := make(map[string]bool, len(names))
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			return nil, err
		}
		optional[strings.TrimPrefix(name, s.prefix+"_")] = true
	}
	return optional, rows.Err()
}

func (s traceDeletionStore) purge(ctx context.Context, tx *sql.Tx, sources []traceDeletionSource, artifacts []traceEvidenceArtifact) error {
	optional, err := s.optionalPurgeTables(ctx, tx)
	if err != nil {
		return err
	}
	if err := s.purgeEvidence(ctx, tx, artifacts, sources, optional); err != nil {
		return err
	}
	for _, source := range sources {
		key := traceSourceKey{source.Org, source.Space, source.Trace}
		values := []any{key.OrgID, key.SpaceID, key.TraceID}
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+s.table(markerDeletionTable)+" (org_id,space_id,trace_id,agent_id) VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE agent_id=VALUES(agent_id)", append(values, source.Agent)...); err != nil {
			return err
		}
		// Use the current trace predicate at mutation, not log_id alone. If an
		// upsert moved a log to another Trace while we were planning, leave it there.
		for _, name := range []string{"traces", "logs", "trace_media", "trace_media_original", "trace_projections", "trace_statistics", "call_statistics"} {
			switch name {
			case "trace_projections", "trace_statistics", "call_statistics":
				if !optional[name] {
					continue
				}
			}
			where, args := storedDeletionTraceWhere, append(slices.Clone(values), values...)
			switch name {
			case "traces", "logs":
				where += " AND BINARY (" + storedTraceAgent + ")=BINARY ? AND BINARY (" + storedTraceSpace + ")=BINARY ?"
				args = append(args, source.Agent, source.Space)
				if s.configuredOrg == "" {
					where += " AND BINARY (" + storedTraceOrg + ")=BINARY ?"
					args = append(args, source.Org)
				}
			case "trace_media", "trace_media_original":
				where += " AND BINARY agent_id=?"
				args = append(args, source.Agent)
			}
			if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.table(name)+" WHERE "+where, args...); err != nil {
				return err
			}
		}
		if optional["trace_sources"] {
			// Keep the old row out of visible coverage and prevent old workers
			// from publishing through a recycled projection revision.
			if err := s.refreshDeletedTraceSource(ctx, tx, key, false); err != nil {
				return err
			}
		}
		if err := s.saveOwnership(ctx, tx, key, traceOwnership{}); err != nil {
			return err
		}
	}
	return nil
}

func (s traceDeletionStore) transition(ctx context.Context, tx *sql.Tx, op string, in traceDeletionInput) (traceDeletionResult, error) {
	result := traceDeletionResult{Phase: "open", Sources: []traceDeletionSource{}}
	if op == "resolve" {
		return s.resolve(ctx, tx, in)
	}
	if op == "gate" {
		gate, err := s.readGate(ctx, tx, in.deletionAgent)
		if err == nil && gate != "" {
			err = errTraceDeletionBusy
		}
		return result, err
	}
	gate, err := s.lockGate(ctx, tx, in.deletionAgent)
	if err != nil {
		return result, err
	}
	switch op {
	case "admit":
		if gate != "" {
			return result, errTraceDeletionBusy
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO "+s.table(writerDeletionTable)+" (org_id,space_id,agent_id,writer_id) VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE writer_id=VALUES(writer_id)", append(in.args(), in.WriterID)...)
		if err != nil {
			return result, err
		}
		var released bool
		err = tx.QueryRowContext(ctx, "SELECT released FROM "+s.table(writerDeletionTable)+" WHERE "+deletionAgentWhere+" AND writer_id=?", append(in.args(), in.WriterID)...).Scan(&released)
		if err == nil && released {
			err = errTraceDeletionBusy
		}
		return result, err
	case "release":
		_, err = tx.ExecContext(ctx, "INSERT INTO "+s.table(writerDeletionTable)+" (org_id,space_id,agent_id,writer_id,released) VALUES (?,?,?,?,TRUE) ON DUPLICATE KEY UPDATE released=TRUE", append(in.args(), in.WriterID)...)
		return result, err
	case "state":
		if in.RequestID == "" {
			in.RequestID = gate
		}
		if in.RequestID == "" {
			return result, nil
		}
		command, err := s.loadCommand(ctx, tx, in)
		return command.traceDeletionResult, err
	}
	command, err := s.loadCommand(ctx, tx, in)
	if err != nil && (!errors.Is(err, errTraceDeletionAbsent) || op != "begin") {
		return result, err
	}
	if op == "begin" {
		if err == nil {
			if command.Phase == deletionRejectedBusy || command.Phase == deletionRejectedScope {
				return command.traceDeletionResult, nil
			}
			if !slices.Equal(command.TraceIDs, in.TraceIDs) {
				return result, errTraceDeletionInvalid
			}
			return command.traceDeletionResult, nil
		}
		if s.epoch == "" {
			return result, errTraceDeletionUnavailable
		}
		if gate != "" {
			return s.rejectBegin(ctx, tx, in, deletionRejectedBusy)
		}
		var writer string
		err = tx.QueryRowContext(ctx, "SELECT writer_id FROM "+s.table(writerDeletionTable)+" WHERE "+deletionAgentWhere+" AND released=FALSE LIMIT 1", in.args()...).Scan(&writer)
		if err == nil {
			return s.rejectBegin(ctx, tx, in, deletionRejectedBusy)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return result, err
		}
		sources, err := s.selectOwned(ctx, tx, in.deletionAgent, in.TraceIDs, nil)
		if errors.Is(err, errTraceNotDeletable) {
			return s.rejectBegin(ctx, tx, in, deletionRejectedScope)
		}
		if err != nil {
			return result, err
		}
		if err = s.insertCommand(ctx, tx, in, "prepared", sources); err != nil {
			return result, err
		}
		err = s.setGate(ctx, tx, in.deletionAgent, in.RequestID)
		return traceDeletionResult{Phase: "prepared", Sources: sources}, err
	}
	result = command.traceDeletionResult
	switch op {
	case "commit":
		if command.Phase == "committed" || command.Phase == "complete" {
			return result, nil
		}
		if command.Phase != "prepared" || gate != in.RequestID {
			return result, errTraceDeletionInvalid
		}
		if s.epoch == "" {
			return result, errTraceDeletionUnavailable
		}
		// The projection-maintenance lock held by commit prevents new raw
		// span/lineage writes while we discover and order all Trace locks.
		artifacts, err := s.linkedTraceArtifacts(ctx, tx, command.Sources)
		if err != nil {
			return result, err
		}
		artifactKeys := make([]traceSourceKey, 0, len(artifacts))
		for _, artifact := range artifacts {
			mixed, err := s.mixedLocation(ctx, tx, artifact)
			if err != nil {
				return result, err
			}
			if mixed {
				artifactKeys = append(artifactKeys, artifact.trace)
			}
		}
		selected, err := s.selectOwned(ctx, tx, in.deletionAgent, command.TraceIDs, artifactKeys)
		if err != nil {
			return result, err
		}
		if !slices.Equal(selected, command.Sources) {
			return result, errTraceNotDeletable
		}
		if err = s.purge(ctx, tx, selected, artifacts); err != nil {
			return result, err
		}
		result.Phase = "committed"
	case "finish":
		if command.Phase == "complete" {
			return result, nil
		}
		if command.Phase != "committed" || gate != in.RequestID {
			return result, errTraceDeletionInvalid
		}
		result.Phase = "complete"
	case "cancel":
		if command.Phase == "canceled" {
			return result, nil
		}
		if command.Phase != "prepared" || gate != in.RequestID {
			return result, errTraceDeletionInvalid
		}
		result.Phase = "canceled"
	default:
		return result, errTraceDeletionInvalid
	}
	if err = s.setCommandPhase(ctx, tx, in, result.Phase); err != nil {
		return result, err
	}
	if result.Phase == "complete" || result.Phase == "canceled" {
		err = s.setGate(ctx, tx, in.deletionAgent, "")
	}
	return result, err
}

func (s traceDeletionStore) execute(ctx context.Context, op string, in traceDeletionInput) (traceDeletionResult, error) {
	var options *sql.TxOptions
	if op == "begin" || op == "commit" {
		// Retention classification must see writers that committed before
		// the Trace locks were acquired, even after an earlier gate read.
		options = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := s.db.BeginTx(ctx, options)
	if err != nil {
		return traceDeletionResult{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if op == "commit" {
		if _, _, err = LockProjectionMaintenance(ctx, tx, s.prefix); err != nil {
			return traceDeletionResult{}, err
		}
	}
	result, err := s.transition(ctx, tx, op, in)
	if err != nil {
		return result, err
	}
	if err = tx.Commit(); err != nil {
		return result, err
	}
	if op == "begin" {
		switch result.Phase {
		case deletionRejectedBusy:
			return result, errTraceDeletionBusy
		case deletionRejectedScope:
			return result, errTraceNotDeletable
		}
	}
	return result, nil
}
