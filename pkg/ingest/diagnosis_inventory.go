package ingest

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"math"
	"slices"
	"strconv"
	"strings"
)

// The migrator never infers ownership from service or span names. Legacy
// snapshots can lack proof. Keep those rows intact and report the ambiguity.
type historyKind int

const (
	businessSpan historyKind = iota
	unverifiedSpan
	recordSpan
	statisticsSpan
)

type historyEvent struct {
	key                                                   traceSourceKey
	span, parent, agent, record, target, task, job, owner string
	samples                                               []string
	kind                                                  historyKind
	reviewed                                              bool
	legacyKey                                             bool
	refs                                                  []traceDeletionSource
	digest                                                [sha256.Size]byte
	bytes                                                 int64
}

type historyGroup struct {
	key    traceSourceKey
	events []historyEvent
	mixed  bool
}

type inventory struct {
	groups                 []historyGroup
	deletedLinks           []legacyEvidenceLink
	counts                 map[string]int64
	blocked, requiredBytes int64
	plan                   string
}

const migrationColumns = spanColumnNames + ", updated_at"
const historyOrder = " ORDER BY org_id,space_id,trace_id,span_id"

func digestFields(h hash.Hash, fields ...[]byte) {
	for _, v := range fields {
		if v == nil {
			h.Write([]byte("-:"))
			continue
		}
		fmt.Fprintf(h, "%d:", len(v))
		h.Write(v)
	}
}

// Use the same native representation for both sides of a transfer, including
// NULL vs empty. RawBytes are valid only until the next call to Rows.Next.
type historyRow [32]sql.RawBytes

func (fields *historyRow) scanArgs() []any {
	args := make([]any, len(fields))
	for i := range fields {
		args[i] = &fields[i]
	}
	return args
}

func (fields *historyRow) fingerprint() (digest [sha256.Size]byte, size int64) {
	h := sha256.New()
	for _, v := range fields {
		digestFields(h, v)
		size += int64(len(v))
	}
	copy(digest[:], h.Sum(nil))
	return digest, size
}

func readHistoryEvent(rows *sql.Rows) (historyEvent, error) {
	var fields historyRow
	if err := rows.Scan(fields.scanArgs()...); err != nil {
		return historyEvent{}, err
	}
	return fields.event(), nil
}

func (fields *historyRow) event() historyEvent {
	e := historyEvent{key: traceSourceKey{string(fields[0]), string(fields[1]), string(fields[3])}, span: string(fields[4])}
	e.digest, e.bytes = fields.fingerprint()
	name := string(fields[8])
	if name != "diagnosis_record" && name != "task_stats" && string(fields[10]) != "agentlens" {
		return e
	}
	source := historyPublisher{service: string(fields[10]), scope: string(fields[18]), user: string(fields[28]), product: string(fields[29])}
	e.kind = e.classify(name, source, fields[21], fields[22])
	e.parent = string(fields[5])
	return e
}

func field(m map[string]any, k string) string {
	v, _ := m[k].(string)
	return v
}

type historyPublisher struct {
	service, scope, user, product string
}

func (e *historyEvent) classify(name string, source historyPublisher, resource, attributes []byte) historyKind {
	var r, a, body map[string]any
	if json.Unmarshal(resource, &r) != nil || json.Unmarshal(attributes, &a) != nil {
		return unverifiedSpan
	}
	e.agent = field(r, trustedDeletionAgent)
	stamped := r[traceDeletionEvidencePublisher] == true
	internal := field(r, diagnosisKeyID) == "agentlens"
	if !stamped && !internal {
		// A typed agent credential is positive evidence of an ordinary emitter.
		if field(r, diagnosisKeyID) != "" && r[traceDeletionEvidencePublisher] == nil {
			return businessSpan
		}
		if source.service == "agentlens" && (name == "diagnosis_record" || name == "task_stats") && (a["record.body"] != nil || a["task_uuid"] != nil || a["job_uuid"] != nil) {
			return unverifiedSpan
		}
		return businessSpan
	}
	if !internal || source.service != "agentlens" || field(r, "service.name") != "agentlens" ||
		field(r, trustedOrgIDKey) != e.key.OrgID || field(r, trustedSpaceIDKey) != e.key.SpaceID || e.agent == "" ||
		e.key.OrgID == "" || e.key.SpaceID == "" || !acceptsTraceDeletionID(e.key.TraceID) || !mediaSpanID.MatchString(e.span) ||
		json.Unmarshal([]byte(field(a, "record.body")), &body) != nil || body == nil {
		return unverifiedSpan
	}
	// The pre-deletion gateway stamped the service key but had no publisher
	// bit or source references. Never downgrade a malformed modern envelope.
	// A legacy candidate also needs independent verification in the app DBs.
	if !stamped {
		_, hasPublisher := r[traceDeletionEvidencePublisher]
		_, hasRefs := a[traceDeletionSourceRefs]
		_, misplacedPublisher := a[traceDeletionEvidencePublisher]
		_, misplacedRefs := r[traceDeletionSourceRefs]
		if hasPublisher || hasRefs || misplacedPublisher || misplacedRefs || source.scope != "agentlens.records" ||
			source.user == "" || source.user != field(r, trustedUserIDKey) ||
			source.product == "" || source.product != field(r, "aivision.agent.product") {
			return unverifiedSpan
		}
		e.legacyKey = true
	}
	e.owner = field(a, "owner_id")
	e.task, e.job = field(a, "task_uuid"), field(a, "job_uuid")
	attempt, ok := a["attempt"].(float64)
	// Feedback readback can serialize an integer attempt as a decimal
	// string in the body. The promoted attribute is always an OTLP integer.
	sameAttempt := body["attempt"] == attempt || body["attempt"] == strconv.FormatFloat(attempt, 'f', -1, 64)
	if e.task == "" || e.job == "" || !ok || attempt < 0 || math.Trunc(attempt) != attempt || !sameAttempt ||
		field(body, "task_uuid") != e.task || field(body, "job_uuid") != e.job {
		return unverifiedSpan
	}
	if space := field(a, "space_id"); space != "" && space != e.key.SpaceID {
		return unverifiedSpan
	}
	if space := field(body, "space_uuid"); space != "" && space != e.key.SpaceID {
		return unverifiedSpan
	}
	if raw, ok := a[traceDeletionSourceRefs]; ok {
		text, ok := raw.(string)
		if !ok {
			return unverifiedSpan
		}
		refs, err := decodeDeletionSourceRefs(text)
		if err != nil || refs == nil {
			return unverifiedSpan
		}
		for _, ref := range refs {
			if ref.Org != e.key.OrgID || ref.Space != e.key.SpaceID {
				return unverifiedSpan
			}
		}
		e.refs = refs
	}
	switch name {
	case "diagnosis_record":
		if e.legacyKey && (field(body, "space_uuid") != e.key.SpaceID || field(a, "diagnoser_uuid") == "") {
			return unverifiedSpan
		}
		e.record, e.target = field(a, "uuid"), field(a, "target_id")
		e.reviewed = field(a, "reviewed_at") != ""
		if e.record == "" || e.target == "" || field(a, "target_type") != "trace" ||
			field(body, "uuid") != e.record || field(body, "target_type") != "trace" || field(body, "target_id") != e.target ||
			len(e.refs) > 1 || len(e.refs) == 1 && e.refs[0].Trace != e.target {
			return unverifiedSpan
		}
		if src := body["source"]; src != nil {
			recordSource, ok := src.(map[string]any)
			if !ok || len(e.refs) != 1 {
				return unverifiedSpan
			}
			ref := e.refs[0]
			if field(recordSource, "org_id") != ref.Org || field(recordSource, "space_id") != ref.Space ||
				field(recordSource, "trace_id") != ref.Trace || field(recordSource, "agent_id") != ref.Agent ||
				field(recordSource, "source_id") != ref.Source {
				return unverifiedSpan
			}
		}
		for _, k := range []string{"owner_id", "review_status", "diagnoser_uuid"} {
			if field(a, k) != field(body, k) {
				return unverifiedSpan
			}
		}
		return recordSpan
	case "task_stats":
		if _, ok := body["stats"].(map[string]any); !ok {
			return unverifiedSpan
		}
		for _, k := range []string{"owner_id", "stats_scope", "status"} {
			if _, ok := a[k].(string); !ok || field(a, k) != field(body, k) {
				return unverifiedSpan
			}
		}
		switch field(a, "status") {
		case "succeeded", "failed", "canceled":
		default:
			return unverifiedSpan
		}
		scope := field(a, "stats_scope")
		if scope == "global" && field(a, "owner_id") == "" || scope == "owner" && field(a, "owner_id") != "" {
			e.samples = historicalSamples(body)
			return statisticsSpan
		}
	}
	return unverifiedSpan
}

// Only inspect defined navigation fields. No diagnosis text is interpreted
// as a link, copied to the manifest, or used as evidence of ownership.
func historicalSamples(body map[string]any) []string {
	var ids []string
	var visit func(any)
	visit = func(node any) {
		switch n := node.(type) {
		case map[string]any:
			if id := field(n, "trace_id"); id != "" && !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
			for _, child := range n {
				visit(child)
			}
		case []any:
			for _, child := range n {
				visit(child)
			}
		}
	}
	for _, key := range []string{"check_examples", "scoped_check_examples", "window_checks"} {
		visit(body[key])
	}
	slices.Sort(ids)
	return ids
}

func (m *storageMigration) eventReport(e historyEvent, action string) error {
	if m.manifest == nil {
		return nil
	}
	return m.manifest.Encode(map[string]any{
		"action": action, "org_id": e.key.OrgID, "space_id": e.key.SpaceID, "trace_id": e.key.TraceID,
		"span_id": e.span, "sha256": hex.EncodeToString(e.digest[:]), "task_id": e.task,
		"job_id": e.job, "owner_id": e.owner, "record_id": e.record, "feedback": e.reviewed,
		"target_id": e.target, "samples": e.samples, "sources": e.refs, "legacy_key": e.legacyKey,
	})
}

func (m *storageMigration) inventory(ctx context.Context, partial bool) (*inventory, error) {
	v := &inventory{counts: map[string]int64{}}
	h := sha256.New()
	var database string
	if err := m.db.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database); err != nil {
		return nil, err
	}
	digestFields(h, []byte(database), []byte(m.prefix), []byte(fmt.Sprint(m.managed)), []byte(fmt.Sprint(diagnosisSchemaVersion)))
	// A checkpoint after cleanup has only the output copy. Reconstruct the
	// frozen input set, counting mixed copies exactly once.
	query := "SELECT " + migrationColumns + " FROM " + m.table("traces")
	order := historyOrder
	var c businessCollations
	if partial {
		var err error
		c, err = m.businessCollations(ctx)
		if err != nil {
			return nil, err
		}
		query += " UNION ALL SELECT " + migrationColumns + " FROM " + m.table("diagnosis_outputs") + " o WHERE NOT EXISTS (SELECT 1 FROM " + m.table("traces") + " b WHERE " + sameSpanKey + ")"
		// UNION can inherit the result table's binary collation. Keep the
		// original ordering for the plan digest and group checkpoints.
		query = "SELECT * FROM (" + query + ") history"
		order = fmt.Sprintf(" ORDER BY org_id COLLATE %s,space_id COLLATE %s,trace_id COLLATE %s,span_id COLLATE %s",
			c["org_id"], c["space_id"], c["trace_id"], c["span_id"])
	}
	aliases, err := m.traceKeyAliases(ctx, c)
	if err != nil {
		return nil, err
	}
	rows, err := m.db.QueryContext(ctx, query+order)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var group historyGroup
	business := false
	finish := func() error {
		if business {
			v.counts["business_traces"]++
		}
		if len(group.events) == 0 {
			return nil
		}
		group.mixed = business
		if business {
			v.counts["mixed_traces"]++
		} else {
			v.counts["output_traces"]++
		}
		for _, e := range group.events {
			action := "move"
			if aliases[e.key] {
				action = "trace_key_conflict"
				v.counts["trace_key_conflicts"]++
				v.blocked++
			} else if business {
				action = "copy_mixed"
			} else if e.parent != "" {
				// A missing business parent may be late. Do not retire that trace ID.
				action = "unresolved_parent"
				v.counts["uncertain"]++
				v.blocked++
			}
			if err := m.eventReport(e, action); err != nil {
				return err
			}
		}
		v.groups = append(v.groups, group)
		return nil
	}
	for rows.Next() {
		e, err := readHistoryEvent(rows)
		if err != nil {
			return nil, err
		}
		if group.key != e.key {
			if err := finish(); err != nil {
				return nil, err
			}
			group = historyGroup{key: e.key}
			business = false
		}
		h.Write(e.digest[:])
		switch e.kind {
		case businessSpan:
			business = true
			continue
		case unverifiedSpan:
			if err := m.eventReport(e, "unverified"); err != nil {
				return nil, err
			}
			v.blocked++
			v.counts["uncertain"]++
			continue
		case statisticsSpan:
			v.counts["statistics"]++
		case recordSpan:
			v.counts["record_versions"]++
			if e.reviewed {
				v.counts["feedback"]++
			}
		}
		group.events = append(group.events, e)
		v.requiredBytes += 2*e.bytes + 4096
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if err := finish(); err != nil {
		return nil, err
	}
	if err = m.checkLegacyPublishers(ctx, v); err != nil {
		return nil, err
	}
	if err = m.checkReferences(ctx, v, h); err != nil {
		return nil, err
	}
	if err = m.checkDeletedLinks(ctx, v, h, partial); err != nil {
		return nil, err
	}
	v.plan = hex.EncodeToString(h.Sum(nil))
	return v, nil
}

// App tasks can expire before their telemetry. Require the job to own the
// exact Space and Agent and check the task's job whenever the task survives.
// A SpaceKey alias could mint the same key ID, even if later revoked.
const legacyPublisherQuery = `SELECT COUNT(*), COUNT(CASE WHEN
 j.space_uuid=BINARY ? AND j.agent_uuid=BINARY ? AND s.id IS NOT NULL
 AND k.id IS NULL AND (t.uuid IS NULL OR t.job_uuid=BINARY j.uuid)
 THEN 1 END)
 FROM agentlens.agentlens_job j
 LEFT JOIN aivision.aivision_space s ON s.uuid=BINARY j.space_uuid
 LEFT JOIN aivision.aivision_space_key k ON k.space_id=s.id AND k.key_alias='agentlens'
 LEFT JOIN agentlens.agentlens_task t ON t.uuid=?
 WHERE j.uuid=BINARY ?`

func (m *storageMigration) legacyPublisherBlocker(ctx context.Context, e historyEvent) (string, error) {
	if !m.managed {
		return "legacy_requires_managed", nil
	}
	var rows, matches int
	if err := m.db.QueryRowContext(ctx, legacyPublisherQuery, e.key.SpaceID, e.agent, e.task, e.job).Scan(&rows, &matches); err != nil {
		return "", err
	}
	if rows == 0 {
		return "legacy_missing_jobs", nil
	}
	if rows != 1 || matches != 1 {
		return "legacy_key_conflicts", nil
	}
	return "", nil
}

func (m *storageMigration) checkLegacyPublishers(ctx context.Context, v *inventory) error {
	type identity struct{ task, job, space, agent string }
	decisions := make(map[identity]string)
	for _, group := range v.groups {
		for _, e := range group.events {
			if !e.legacyKey {
				continue
			}
			v.counts["legacy_key_outputs"]++
			id := identity{e.task, e.job, e.key.SpaceID, e.agent}
			reason, found := decisions[id]
			if !found {
				var err error
				reason, err = m.legacyPublisherBlocker(ctx, e)
				if err != nil {
					return err
				}
				decisions[id] = reason
			}
			if reason == "" {
				continue
			}
			v.blocked++
			v.counts[reason]++
			if err := m.eventReport(e, reason); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *storageMigration) checkActivity(ctx context.Context, v *inventory) error {
	for _, gate := range []struct{ table, condition, reason string }{
		{agentDeletionTable, "gate_request<>''", "active_deletions"},
		{writerDeletionTable, "released=FALSE", "active_writers"},
	} {
		var active int64
		if err := m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+m.table(gate.table)+" WHERE "+gate.condition).Scan(&active); err != nil {
			return err
		}
		v.counts[gate.reason] = active
		v.blocked += active
	}
	if m.managed {
		var active int64
		if err := m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM agentlens.agentlens_task WHERE status NOT IN ('succeeded','failed','canceled')").Scan(&active); err != nil {
			return err
		}
		v.counts["running_tasks"] = active
		v.blocked += active
	}
	return nil
}

func (m *storageMigration) checkReferences(ctx context.Context, v *inventory, h hash.Hash) error {
	if err := m.checkActivity(ctx, v); err != nil {
		return err
	}
	// Only a forward plan knows which trace IDs will be retired. A live
	// output may share its trace ID with an unrelated business execution.
	moved := map[traceSourceKey]bool{}
	if h != nil {
		for _, g := range v.groups {
			if !g.mixed {
				moved[g.key] = true
			}
		}
	}
	for _, g := range v.groups {
		for _, e := range g.events {
			// Forward inventory already separates unverified spans. Every
			// row in the live result table must be a recognized output.
			if e.kind < recordSpan {
				if err := m.eventReport(e, "unverified"); err != nil {
					return err
				}
				v.counts["uncertain"]++
				v.blocked++
				continue
			}
			if len(e.refs) == 0 && e.target == "" && len(e.samples) == 0 {
				continue
			}
			// A trace ID can be reused by another Agent after deletion. Only
			// narrow the marker lookup when every link for this ID proves its
			// Agent and current generation. A nil entry needs all markers.
			targets := map[string][]any{}
			for _, ref := range e.refs {
				store := traceDeletionStore{prefix: m.prefix}
				var raw string
				err := m.db.QueryRowContext(ctx, "SELECT provenance FROM "+store.table(ownershipDeletionTable)+" WHERE "+deletionTraceWhere, ref.Org, ref.Space, ref.Trace).Scan(&raw)
				var owner traceOwnership
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
				var linked int
				if err := m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+store.table(evidenceDeletionTable)+" WHERE "+deletionTraceWhere+" AND source_id=? AND artifact_trace_id=? AND artifact_span_id=?", ref.Org, ref.Space, ref.Trace, ref.Source, e.key.TraceID, e.span).Scan(&linked); err != nil {
					return err
				}
				if json.Unmarshal([]byte(raw), &owner) != nil || ref.Source != owner.SourceID || !slices.Contains(owner.Owners, ref.Agent) || linked != 1 {
					if err := m.eventReport(e, "unverified_link"); err != nil {
						return err
					}
					v.counts["unverified_links"]++
					v.blocked++
					targets[ref.Trace] = nil
				} else if agents, seen := targets[ref.Trace]; !seen || agents != nil {
					targets[ref.Trace] = append(agents, ref.Agent)
				}
				v.counts["source_links"]++
			}
			for _, id := range append(e.samples, e.target) {
				if _, seen := targets[id]; id != "" && !seen {
					v.counts["unversioned_links"]++
					targets[id] = nil
				}
			}
			for id, agents := range targets {
				if moved[traceSourceKey{g.key.OrgID, g.key.SpaceID, id}] {
					v.counts["output_targets"]++
					if err := m.eventReport(e, "stale_output_reference"); err != nil {
						return err
					}
				}
				query := "SELECT COUNT(*) FROM " + m.table(markerDeletionTable) + " WHERE " + deletionTraceWhere
				args := []any{e.key.OrgID, e.key.SpaceID, id}
				if len(agents) > 0 {
					query += " AND agent_id IN (" + strings.TrimSuffix(strings.Repeat("?,", len(agents)), ",") + ")"
					args = append(args, agents...)
				}
				var n int
				if err := m.db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
					return err
				}
				if n > 0 {
					v.blocked++
					if err := m.eventReport(e, "withdrawn"); err != nil {
						return err
					}
					v.counts["withdrawn"]++
				}
			}
		}
	}
	if m.managed && h != nil {
		return m.checkSelections(ctx, v, h, moved)
	}
	return nil
}

// Only inspect saved ID lists. No SQL text, request bodies or credentials
// appear in the report. An ID may legitimately recur in another Space.
func (m *storageMigration) checkSelections(ctx context.Context, v *inventory, h hash.Hash, moved map[traceSourceKey]bool) error {
	bySpace := map[[2]string]bool{}
	for k := range moved {
		bySpace[[2]string{k.SpaceID, k.TraceID}] = true
	}
	for _, q := range []struct {
		name, query string
		paths       []string
	}{
		{"datasets", "SELECT uuid,space_uuid,spec FROM agentlens.agentlens_dataset WHERE type='signoz' ORDER BY uuid", []string{"trace_selection.trace_ids"}},
		{"frozen_tasks", "SELECT t.uuid,j.space_uuid,t.execution_snapshot FROM agentlens.agentlens_task t LEFT JOIN agentlens.agentlens_job j ON t.job_uuid=j.uuid WHERE t.execution_snapshot IS NOT NULL ORDER BY t.uuid", []string{"execution_policy.fixed_trace_ids", "dataset.spec.trace_selection.trace_ids", "comparison.before_trace_ids"}},
		{"quick_runs", "SELECT r.uuid,s.uuid,r.canonical_input FROM aivision.aivision_diagnosis_quick_run_request r LEFT JOIN aivision.aivision_space s ON s.id=r.space_id WHERE r.gmt_deleted IS NULL ORDER BY r.uuid", []string{"trace_ids"}},
	} {
		rows, err := m.db.QueryContext(ctx, q.query)
		if err != nil {
			return err
		}
		for rows.Next() {
			var selection string
			var space sql.NullString
			var raw []byte
			if err := rows.Scan(&selection, &space, &raw); err != nil {
				rows.Close()
				return err
			}
			var data map[string]any
			if json.Unmarshal(raw, &data) != nil {
				v.counts["unknown_selections"]++
				v.blocked++
				continue
			}
			for _, path := range q.paths {
				var node any = data
				for _, k := range strings.Split(path, ".") {
					obj, _ := node.(map[string]any)
					node = obj[k]
				}
				ids, _ := node.([]any)
				for _, id := range ids {
					text, _ := id.(string)
					if !space.Valid || text == "" {
						v.counts["unknown_selections"]++
						v.blocked++
						continue
					}
					if bySpace[[2]string{space.String, text}] {
						v.counts[q.name]++
						digestFields(h, []byte(q.name), []byte(selection), []byte(space.String), []byte(text))
						if m.manifest != nil {
							if err := m.manifest.Encode(map[string]string{"action": "stale_selection", "type": q.name, "id": selection, "space_id": space.String, "trace_id": text}); err != nil {
								rows.Close()
								return err
							}
						}
					}
				}
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return nil
}
