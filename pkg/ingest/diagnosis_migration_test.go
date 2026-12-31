package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

func historicalSpan(td ptrace.Traces, id byte, stats bool) ptrace.Span {
	_, span := appendDiagnosisFixture(td, true, id)
	a := span.Attributes()
	if stats {
		span.SetName("task_stats")
		a.PutStr("stats_scope", "global")
		a.PutStr("owner_id", "")
		a.PutStr("status", "succeeded")
	} else if id == 11 {
		a.PutStr("reviewed_at", "2026-12-21")
	}
	body := a.AsRaw()
	if id == 11 {
		// AgentLens serializes attempt as a string when reviewing a stored detail.
		body["attempt"] = fmt.Sprint(body["attempt"])
	}
	if stats {
		body["stats"] = map[string]any{"evaluated": 1}
	} else {
		body["score"] = id
	}
	raw, _ := json.Marshal(body)
	a.PutStr("record.body", string(raw))
	return span
}

func TestHistoricalOwnership(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(resource, attrs pcommon.Map)
		want historyKind
	}{
		{"verified", func(r, a pcommon.Map) {}, recordSpan},
		{"business namesake", func(r, a pcommon.Map) { r.Remove(traceDeletionEvidencePublisher); r.PutStr(diagnosisKeyID, "user") }, businessSpan},
		{"unattributed", func(r, a pcommon.Map) { r.Remove(traceDeletionEvidencePublisher); r.Remove(diagnosisKeyID) }, unverifiedSpan},
		{"missing key", func(r, a pcommon.Map) { r.Remove(diagnosisKeyID) }, unverifiedSpan},
		{"string publisher", func(r, a pcommon.Map) { r.PutStr(traceDeletionEvidencePublisher, "true") }, unverifiedSpan},
		{"wrong space", func(r, a pcommon.Map) { r.PutStr(trustedSpaceIDKey, "FOREIGN") }, unverifiedSpan},
		{"attempt mismatch", func(r, a pcommon.Map) { a.PutInt("attempt", 17) }, unverifiedSpan},
		{"target mismatch", func(r, a pcommon.Map) { a.PutStr("target_id", "unrelated") }, unverifiedSpan},
		{"invalid body", func(r, a pcommon.Map) { a.PutStr("record.body", "[]") }, unverifiedSpan},
		{"malformed reference", func(r, a pcommon.Map) { a.PutStr(traceDeletionSourceRefs, "[") }, unverifiedSpan},
	} {
		t.Run(tc.name, func(t *testing.T) {
			td := ptrace.NewTraces()
			span := historicalSpan(td, 9, false)
			resource, attrs := td.ResourceSpans().At(0).Resource().Attributes(), span.Attributes()
			tc.edit(resource, attrs)
			e := historyEvent{key: traceSourceKey{"ORG", "SPACE", traceIDString(span.TraceID())}, span: "0900000000000000"}
			r, _ := json.Marshal(resource.AsRaw())
			a, _ := json.Marshal(attrs.AsRaw())
			require.Equal(t, tc.want, e.classify(span.Name(), historyPublisher{service: "agentlens"}, r, a))
		})
	}
}

func migrationFixture(t *testing.T, dsn string) (deletionFixture, *storageMigration) {
	t.Helper()
	f := newDeletionFixture(t, dsn, false)
	return f, f.legacyMigration(t)
}

func (f deletionFixture) legacyMigration(t *testing.T) *storageMigration {
	t.Helper()
	m := &storageMigration{db: f.db, prefix: f.prefix, run: strings.Repeat("d", 32)}
	// Recreate the pinned pre-marker schema, with real withdrawal and read
	// model tables. Raw ingestion below uses its original single destination.
	for _, name := range []string{"diagnosis_storage", "diagnosis_mixed", "diagnosis_outputs"} {
		_, err := f.db.Exec("DROP TABLE " + m.table(name))
		require.NoError(t, err)
	}
	return m
}

func (m *storageMigration) seed(t *testing.T, td ptrace.Traces) {
	t.Helper()
	rows, err := buildSpanRows(td, "ORG")
	require.NoError(t, err)
	ep := endpoint{db: m.db, cfg: Config{TablePrefix: m.prefix}, tracesTable: m.table("traces")}
	require.NoError(t, ep.insertBatch(context.Background(), ep.tracesTable, spanInsertColumns, spanUpsert, writeBatch{rows: rows}))
}

func (m *storageMigration) expect(t *testing.T, action, state string) migrationReport {
	t.Helper()
	report, err := m.execute(context.Background(), action)
	require.NoError(t, err, "%+v", report)
	require.Equal(t, state, report.State, "%+v", report)
	return report
}

func TestDiagnosisMigrationLockRefusal(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		free       int
	}{
		{"competing session", "lock_unavailable", 0},
		{"unowned after restart", "lock_unowned", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			m := &storageMigration{db: db, prefix: "signoz", run: strings.Repeat("a", 32), plan: strings.Repeat("b", 64)}
			mock.ExpectQuery("SELECT GET_LOCK").WithArgs("diagnosis:signoz").WillReturnRows(sqlmock.NewRows([]string{"got"}).AddRow(0))
			mock.ExpectQuery("SELECT IS_FREE_LOCK").WithArgs("diagnosis:signoz").WillReturnRows(sqlmock.NewRows([]string{"free"}).AddRow(tc.free))
			r, err := m.execute(context.Background(), "apply")
			require.Error(t, err)
			require.Equal(t, tc.code, r.Code)
			require.Nil(t, m.lock)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDiagnosisMigrationDB(t *testing.T) {
	for _, name := range []string{"SIGNOZ_TEST_SEEKDB_DSN", "SIGNOZ_TEST_OCEANBASE_DSN"} {
		t.Run(name, func(t *testing.T) {
			dsn := os.Getenv(name)
			if dsn == "" {
				t.Skip("set a disposable test database DSN")
			}
			f, m := migrationFixture(t, dsn)
			ctx := context.Background()
			// An accidental service start must not poison a pre-marker upgrade.
			split := splitStorage(m.prefix)
			require.Error(t, split.initialize(ctx, m.db))
			empty := m.expect(t, "scan", "legacy")
			require.Zero(t, empty.Counts["output_traces"])
			require.Empty(t, empty.ID)
			td := ptrace.NewTraces()
			for i := byte(1); i <= 5; i++ {
				res, _ := appendDiagnosisFixture(td, false, i)
				res.PutStr(diagnosisKeyID, "ordinary")
			}
			for i := byte(6); i <= 14; i++ {
				historicalSpan(td, i, i > 11)
			}
			m.seed(t, td)
			count := func(table string, want int) {
				t.Helper()
				var n int
				require.NoError(t, m.db.QueryRow("SELECT COUNT(*) FROM "+m.table(table)).Scan(&n))
				require.Equal(t, want, n, table)
			}
			count("traces", 14)
			report := m.expect(t, "scan", "legacy")
			require.EqualValues(t, 5, report.Counts["business_traces"])
			require.EqualValues(t, 9, report.Counts["output_traces"])
			require.EqualValues(t, 6, report.Counts["record_versions"])
			require.EqualValues(t, 1, report.Counts["feedback"])
			require.EqualValues(t, 3, report.Counts["statistics"])
			require.Zero(t, report.Blocked)
			require.Equal(t, report.Plan, m.expect(t, "scan", "legacy").Plan)
			t.Setenv("OCEANBASE_DSN", dsn)
			path := filepath.Join(t.TempDir(), "manifest.jsonl")
			args := []string{"--action", "scan", "--prefix", m.prefix, "--report", path}
			var stdout bytes.Buffer
			require.Zero(t, RunDiagnosisMigration(ctx, args, &stdout), stdout.String())
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0600), info.Mode().Perm())
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, 10, bytes.Count(data, []byte("\n")))
			require.Contains(t, string(data), report.Plan)
			require.NotContains(t, string(data), "record.body")
			require.NotContains(t, string(data), dsn)
			require.NotZero(t, RunDiagnosisMigration(ctx, args, &stdout))
			m.plan = strings.Repeat("1", 64)
			_, err = m.execute(ctx, "apply")
			require.Error(t, err)
			for _, suffix := range []string{"diagnosis_outputs", "diagnosis_migration", "diagnosis_storage"} {
				ok, err := m.exists(ctx, suffix)
				require.NoError(t, err)
				require.False(t, ok)
			}
			m.plan = report.Plan
			// A competing operator cannot interleave a new migration at a DDL boundary.
			c, err := m.db.Conn(ctx)
			require.NoError(t, err)
			var locked int
			require.NoError(t, c.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", "diagnosis:"+m.prefix).Scan(&locked))
			require.Equal(t, 1, locked)
			refused, err := m.execute(ctx, "apply")
			require.Error(t, err)
			require.Equal(t, "lock_unavailable", refused.Code)
			_, err = c.ExecContext(ctx, "SELECT RELEASE_LOCK(?)", "diagnosis:"+m.prefix)
			require.NoError(t, err)
			require.NoError(t, c.Close())
			interrupt := errors.New("simulated process interruption")
			action := "apply"
			halt := func(stage string) {
				t.Helper()
				m.checkpoint = func(s string) error {
					if s == stage {
						return interrupt
					}
					return nil
				}
				interrupted, err := m.execute(ctx, action)
				require.ErrorIs(t, err, interrupt, stage)
				if action == "rollback" {
					require.Equal(t, "interrupted", interrupted.State)
				}
				m.checkpoint = nil
				m.expect(t, "probe", "interrupted")
			}
			for _, stage := range []string{"reserved", "fenced", "schema", "copying", "copying-group", "cleaning", "cleaning-group", "verified"} {
				halt(stage)
				switch stage {
				case "copying":
					id := m.expect(t, "probe", "interrupted").ID
					_, err = m.db.Exec("UPDATE "+m.control()+" SET installation_id=? WHERE id=1", strings.Repeat("c", 32))
					require.NoError(t, err)
					_, err = m.execute(ctx, "resume")
					require.Error(t, err)
					count("diagnosis_outputs", 0)
					_, err = m.db.Exec("UPDATE "+m.control()+" SET installation_id=? WHERE id=1", id)
					require.NoError(t, err)
				case "copying-group":
					// A late arrival after a committed copy invalidates the plan.
					late := ptrace.NewTraces()
					_, span := appendDiagnosisFixture(late, false, 31)
					span.SetName("late")
					m.seed(t, late)
					_, err = m.execute(ctx, "resume")
					require.Error(t, err)
					count("traces", 15)
					count("diagnosis_outputs", 1)
					_, err = m.db.Exec("DELETE FROM "+m.table("traces")+" WHERE trace_id=?", traceIDString(span.TraceID()))
					require.NoError(t, err)
					_, err = m.db.Exec("DELETE FROM "+m.table("trace_sources")+" WHERE trace_id=?", traceIDString(span.TraceID()))
					require.NoError(t, err)
				}
				action = "resume"
			}
			ready := m.expect(t, "resume", "ready")
			f.restartAfterMigration(t)
			require.Equal(t, ready.ID, m.expect(t, "verify", "ready").ID)
			m.expect(t, "apply", "ready")
			count("traces", 5)
			count("trace_sources", 5)
			count("diagnosis_outputs", 9)
			require.Equal(t, 409, f.sendTraces(deletionAgent{"ORG", "SPACE", "agent-a"}, traceIDString(pcommon.TraceID{6}), 1, nil).Code)
			action = "rollback"
			_, err = m.db.Exec("INSERT INTO " + m.table(writerDeletionTable) + " (org_id,space_id,agent_id,writer_id) VALUES ('ORG','SPACE','A','rollback-writer')")
			require.NoError(t, err)
			_, err = m.execute(ctx, action)
			require.ErrorContains(t, err, "idle writers")
			m.expect(t, "verify", "ready")
			_, err = m.db.Exec("UPDATE " + m.table(writerDeletionTable) + " SET released=TRUE")
			require.NoError(t, err)
			m.checkpoint = func(stage string) error {
				if stage == "before-rollback-commit" {
					return interrupt
				}
				return nil
			}
			_, err = m.execute(ctx, action)
			require.ErrorIs(t, err, interrupt)
			m.checkpoint = nil
			m.expect(t, "verify", "ready")
			for _, stage := range []string{"reversing", "reversing-group", "reverting", "drop-diagnosis_outputs", "drop-diagnosis_mixed"} {
				halt(stage)
			}
			m.expect(t, "rollback", "legacy")
			count("traces", 14)
			count("trace_sources", 14)
			require.Equal(t, report.Plan, m.expect(t, "scan", "legacy").Plan)
			m.run = strings.Repeat("a", 32)
			require.Equal(t, ready.ID, m.expect(t, "apply", "ready").ID)
			// A new feedback version, a new business execution and a withdrawal
			// after cutover must all survive a second freeze and rollback.
			td = ptrace.NewTraces()
			historicalSpan(td, 21, false)
			_, span := appendDiagnosisFixture(td, false, 22)
			span.SetName("business")
			postSplit(t, f, td, 200)
			_, err = m.db.Exec("DELETE FROM "+m.table("diagnosis_outputs")+" WHERE trace_id=?", traceIDString(pcommon.TraceID{6}))
			require.NoError(t, err)
			m.expect(t, "rollback", "legacy")
			count("traces", 15)
			for _, tc := range []struct {
				id       byte
				expected int
			}{{6, 0}, {21, 1}, {22, 1}} {
				require.Equal(t, tc.expected, f.count(t, "traces", traceIDString(pcommon.TraceID{tc.id})))
			}
		})
	}
}

func TestDiagnosisMigrationReusedTraceDB(t *testing.T) {
	for _, name := range []string{"SIGNOZ_TEST_SEEKDB_DSN", "SIGNOZ_TEST_OCEANBASE_DSN"} {
		t.Run(name, func(t *testing.T) {
			dsn := os.Getenv(name)
			if dsn == "" {
				t.Skip("set a disposable test database DSN")
			}
			f, m := migrationFixture(t, dsn)
			ctx := context.Background()
			m.plan = m.expect(t, "scan", "legacy").Plan
			ready := m.expect(t, "apply", "ready")
			f.restartAfterMigration(t)
			a := deletionAgent{"ORG", "SPACE", "agent-a"}
			b := deletionAgent{"ORG", "SPACE", "agent-b"}
			id, output := strings.Repeat("f", 32), strings.Repeat("d", 32)
			require.Equal(t, 200, f.sendTraces(a, id, 1, nil).Code)
			req := traceDeletionInput{deletionAgent: a, RequestID: "delete-a", ActorKey: "fixture", TraceIDs: []string{id}}
			old := f.command(t, "begin", req, 200)
			require.Len(t, old.Sources, 1)
			f.command(t, "commit", req, 200)
			f.command(t, "finish", req, 200)
			require.Equal(t, 200, f.sendTraces(b, id, 1, nil).Code)
			fresh := f.command(t, "resolve", traceDeletionInput{deletionAgent: b, TraceIDs: []string{id}}, 200)
			require.Len(t, fresh.Sources, 1)
			require.NotEqual(t, old.Sources[0].Source, fresh.Sources[0].Source)

			// The publishing Agent and the referenced Agent can differ.
			td := testTraceData(a, output, 1, fresh.Sources)
			span := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
			attrs := span.Attributes()
			body := attrs.AsRaw()
			delete(body, "record.body")
			delete(body, traceDeletionSourceRefs)
			body["source"] = fresh.Sources[0]
			raw, err := json.Marshal(body)
			require.NoError(t, err)
			attrs.PutStr("record.body", string(raw))
			postSplit(t, f, td, 200)
			require.Equal(t, 1, f.count(t, markerDeletionTable, id))
			require.Equal(t, 1, f.count(t, evidenceDeletionTable, id))
			preflight := func() migrationReport {
				t.Helper()
				r := ready
				require.NoError(t, m.checkRollback(ctx, &r))
				require.EqualValues(t, 1, r.Counts["source_links"])
				return r
			}
			require.Zero(t, preflight().Blocked)

			// Changes after preflight must still stop rollback under lock,
			// before the ready fence changes.
			for _, change := range []struct{ query, current, stale string }{
				{"UPDATE " + m.table(evidenceDeletionTable) + " SET source_id=REPLACE(source_id,?,?) WHERE trace_id=?", fresh.Sources[0].Source, old.Sources[0].Source},
				{"UPDATE " + m.table(ownershipDeletionTable) + " SET provenance=REPLACE(provenance,?,?) WHERE trace_id=?", fresh.Sources[0].Source, old.Sources[0].Source},
				{"UPDATE " + m.table(ownershipDeletionTable) + " SET provenance=REPLACE(provenance,?,?) WHERE trace_id=?", b.Agent, a.Agent},
			} {
				_, err = f.db.Exec(change.query, change.current, change.stale, id)
				require.NoError(t, err)
				_, err = m.execute(ctx, "rollback")
				require.ErrorContains(t, err, "verified source links")
				m.expect(t, "verify", "ready")
				require.EqualValues(t, 1, preflight().Counts["unverified_links"])
				_, err = f.db.Exec(change.query, change.stale, change.current, id)
				require.NoError(t, err)
			}

			// A marker for the actual source Agent must still block recovery.
			_, err = f.db.Exec("INSERT INTO "+m.table(markerDeletionTable)+" (org_id,space_id,trace_id,agent_id) VALUES (?,?,?,?)", b.Org, b.Space, id, b.Agent)
			require.NoError(t, err)
			blocked := preflight()
			require.EqualValues(t, 1, blocked.Blocked)
			require.EqualValues(t, 1, blocked.Counts["withdrawn"])
			_, err = f.db.Exec("DELETE FROM "+m.table(markerDeletionTable)+" WHERE agent_id=?", b.Agent)
			require.NoError(t, err)
			// A live business span can share a trace with the output and
			// survive both rollback and a second migration as a mixed trace.
			require.Equal(t, 200, f.sendTraces(a, output, 3, nil).Code)
			require.Zero(t, preflight().Blocked)
			m.expect(t, "rollback", "legacy")
			require.Equal(t, 1, f.count(t, "traces", id))
			require.Equal(t, 2, f.count(t, "traces", output))
			scan := m.expect(t, "scan", "legacy")
			require.Zero(t, scan.Blocked)
			require.EqualValues(t, 1, scan.Counts["mixed_traces"])
			require.EqualValues(t, 1, scan.Counts["source_links"])
			m.plan, m.run = scan.Plan, strings.Repeat("a", 32)
			m.expect(t, "apply", "ready")
			m.expect(t, "rollback", "legacy")
			require.Equal(t, 2, f.count(t, "traces", output))

			// Without a source generation the old marker remains ambiguous.
			span.SetSpanID(pcommon.SpanID{2})
			attrs.Remove(traceDeletionSourceRefs)
			delete(body, "source")
			raw, err = json.Marshal(body)
			require.NoError(t, err)
			attrs.PutStr("record.body", string(raw))
			m.seed(t, td)
			scan = m.expect(t, "scan", "legacy")
			require.EqualValues(t, 1, scan.Counts["unversioned_links"])
			require.EqualValues(t, 1, scan.Counts["withdrawn"])
			require.EqualValues(t, 1, scan.Blocked)
		})
	}
}

func TestDiagnosisMigrationDestinationDB(t *testing.T) {
	for _, name := range []string{"SIGNOZ_TEST_SEEKDB_DSN", "SIGNOZ_TEST_OCEANBASE_DSN"} {
		t.Run(name, func(t *testing.T) {
			dsn := os.Getenv(name)
			if dsn == "" {
				t.Skip("set a disposable test database DSN")
			}
			f, m := migrationFixture(t, dsn)
			ctx := context.Background()
			m.plan = m.expect(t, "scan", "legacy").Plan
			ready := m.expect(t, "apply", "ready")
			f.restartAfterMigration(t)

			td := ptrace.NewTraces()
			output := historicalSpan(td, 4, false)
			id := traceIDString(output.TraceID())
			postSplit(t, f, td, 200)
			require.Equal(t, 200, f.sendTraces(deletionAgent{"ORG", "OTHER", "agent-a"}, id, 4, nil).Code)
			require.NoError(t, m.checkRollback(ctx, &ready))
			require.Zero(t, ready.Blocked)

			// A conflicting span arrives between scan and rollback. There
			// is no historical locator for either live publication.
			require.Equal(t, 200, f.sendTraces(deletionAgent{"ORG", "SPACE", "agent-a"}, id, 4, nil).Code)
			require.Zero(t, f.count(t, "diagnosis_mixed", id))
			locked, err := m.execute(ctx, "rollback")
			require.ErrorContains(t, err, "conflicting destination span")
			require.EqualValues(t, 1, locked.Blocked)
			require.EqualValues(t, 1, locked.Counts["destination_conflicts"])
			require.Equal(t, "done", m.expect(t, "probe", "ready").Stage)
			for table, want := range map[string]string{"traces": "fixture span", "diagnosis_outputs": "diagnosis_record"} {
				var got string
				require.NoError(t, f.db.QueryRow("SELECT span_name FROM "+m.table(table)+" WHERE "+deletionTraceWhere, "ORG", "SPACE", id).Scan(&got))
				require.Equal(t, want, got)
			}

			var report bytes.Buffer
			m.manifest = json.NewEncoder(&report)
			require.NoError(t, m.checkRollback(ctx, &ready))
			require.Equal(t, locked.Blocked, ready.Blocked)
			require.Equal(t, locked.Counts, ready.Counts)
			var conflict map[string]any
			require.NoError(t, json.Unmarshal(report.Bytes(), &conflict))
			require.Equal(t, "destination_conflict", conflict["action"])
			require.Equal(t, "ORG", conflict["org_id"])
			require.Equal(t, "SPACE", conflict["space_id"])
			require.Equal(t, id, conflict["trace_id"])
			require.Equal(t, spanIDString(output.SpanID()), conflict["span_id"])
			require.NotContains(t, report.String(), "record.body")

			// Legacy business tables can use a case-insensitive collation.
			// Count an alias exactly when the destination lookup matches it.
			td = ptrace.NewTraces()
			alias := historicalSpan(td, 5, false)
			aliasID := traceIDString(alias.TraceID())
			postSplit(t, f, td, 200)
			require.Equal(t, 200, f.sendTraces(deletionAgent{"ORG", "space", "agent-a"}, aliasID, 5, nil).Code)
			require.NoError(t, m.checkRollback(ctx, &ready))
			require.EqualValues(t, 1+f.count(t, "traces", aliasID), ready.Counts["destination_conflicts"])
		})
	}
}

func TestDiagnosisMigrationTraceKeysDB(t *testing.T) {
	for _, name := range []string{"SIGNOZ_TEST_SEEKDB_DSN", "SIGNOZ_TEST_OCEANBASE_DSN"} {
		t.Run(name, func(t *testing.T) {
			dsn := os.Getenv(name)
			if dsn == "" {
				t.Skip("set a disposable test database DSN")
			}
			ctx := context.Background()
			f, m := migrationFixture(t, dsn)
			_, err := f.db.Exec("ALTER TABLE " + m.table("traces") + " CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
			require.NoError(t, err)
			td := ptrace.NewTraces()
			out := historicalSpan(td, 5, false)
			id := traceIDString(out.TraceID())
			m.seed(t, td)
			m.seed(t, testTraceData(deletionAgent{"ORG", "space", "agent-a"}, id, 6, nil))

			// Different span IDs cannot prevent a whole-trace lookup from
			// crossing Space boundaries. Stop before reserving a migration.
			var manifest bytes.Buffer
			m.manifest = json.NewEncoder(&manifest)
			scan := m.expect(t, "scan", "legacy")
			require.EqualValues(t, 1, scan.Blocked)
			require.EqualValues(t, 1, scan.Counts["trace_key_conflicts"])
			require.Contains(t, manifest.String(), `"action":"trace_key_conflict"`)
			require.NotContains(t, manifest.String(), "record.body")
			m.plan = scan.Plan
			_, err = m.execute(ctx, "apply")
			require.Error(t, err)
			require.Empty(t, m.expect(t, "probe", "legacy").Stage)
			require.Equal(t, 2, f.count(t, "traces", id))

			// The same ambiguity can exist entirely among historical outputs.
			_, err = f.db.Exec("DELETE FROM "+m.table("traces")+" WHERE span_id=?", spanIDString(pcommon.SpanID{6}))
			require.NoError(t, err)
			td = ptrace.NewTraces()
			historicalSpan(td, 6, false).SetTraceID(out.TraceID())
			td.ResourceSpans().At(0).Resource().Attributes().PutStr(trustedSpaceIDKey, "space")
			m.seed(t, td)
			require.EqualValues(t, 2, m.expect(t, "scan", "legacy").Counts["trace_key_conflicts"])

			// Leave only business rows in the ambiguous group. A migration
			// of unrelated results must not block or change those rows.
			m.manifest = nil
			_, err = f.db.Exec("DELETE FROM "+m.table("traces")+" WHERE trace_id=?", id)
			require.NoError(t, err)
			m.seed(t, testTraceData(deletionAgent{"ORG", "space", "agent-a"}, id, 6, nil))
			m.seed(t, testTraceData(deletionAgent{"ORG", "SPACE", "agent-a"}, id, 7, nil))
			// These distinct Spaces sort differently under binary ordering.
			td = ptrace.NewTraces()
			for i, space := range []string{"Z", "a"} {
				historicalSpan(td, byte(i+8), false)
				td.ResourceSpans().At(i).Resource().Attributes().PutStr(trustedSpaceIDKey, space)
			}
			m.seed(t, td)
			m.plan = m.expect(t, "scan", "legacy").Plan
			interrupt := errors.New("stop after cleaning one trace")
			m.checkpoint = func(stage string) error {
				if stage == "cleaning-group" {
					return interrupt
				}
				return nil
			}
			_, err = m.execute(ctx, "apply")
			require.ErrorIs(t, err, interrupt)
			m.checkpoint = nil
			ready := m.expect(t, "resume", "ready")
			f.restartAfterMigration(t)
			require.Equal(t, 2, f.count(t, "traces", id))
			require.NoError(t, m.checkRollback(ctx, &ready))
			require.Zero(t, ready.Blocked)

			// Two output-only spellings would collide after restoring the
			// first one. A third output aliases a different business span.
			td = ptrace.NewTraces()
			first := historicalSpan(td, 10, false)
			historicalSpan(td, 11, false).SetTraceID(first.TraceID())
			td.ResourceSpans().At(1).Resource().Attributes().PutStr(trustedSpaceIDKey, "space")
			live := historicalSpan(td, 12, false)
			postSplit(t, f, td, 200)
			require.Equal(t, 200, f.sendTraces(deletionAgent{"ORG", "space", "agent-a"}, traceIDString(live.TraceID()), 13, nil).Code)
			manifest.Reset()
			m.manifest = json.NewEncoder(&manifest)
			require.NoError(t, m.checkRollback(ctx, &ready))
			require.EqualValues(t, 3, ready.Blocked)
			require.EqualValues(t, 3, ready.Counts["trace_key_conflicts"])
			require.Equal(t, 3, strings.Count(manifest.String(), `"action":"trace_key_conflict"`))
			m.manifest = nil
			locked, err := m.execute(ctx, "rollback")
			require.ErrorContains(t, err, "ambiguous trace key")
			require.Equal(t, ready.Counts, locked.Counts)
			require.Equal(t, "done", m.expect(t, "verify", "ready").Stage)
			require.Zero(t, f.count(t, "traces", traceIDString(first.TraceID())))
			f.restartAfterMigration(t)
		})
	}
}

func TestDiagnosisMigrationMixedDB(t *testing.T) {
	for _, name := range []string{"SIGNOZ_TEST_SEEKDB_DSN", "SIGNOZ_TEST_OCEANBASE_DSN"} {
		t.Run(name, func(t *testing.T) {
			dsn := os.Getenv(name)
			if dsn == "" {
				t.Skip("set disposable test DSN")
			}
			f, m := migrationFixture(t, dsn)
			td := ptrace.NewTraces()
			_, business := appendDiagnosisFixture(td, false, 1)
			business.SetName("business")
			out := historicalSpan(td, 2, false)
			out.SetTraceID(business.TraceID())
			out.SetParentSpanID(business.SpanID())
			res, _ := appendDiagnosisFixture(td, false, 3)
			res.Remove(diagnosisKeyID)
			m.seed(t, td)
			scan := m.expect(t, "scan", "legacy")
			require.EqualValues(t, 1, scan.Counts["mixed_traces"])
			require.EqualValues(t, 1, scan.Blocked)
			m.plan = scan.Plan
			_, err := m.execute(context.Background(), "apply")
			require.Error(t, err)
			_, err = m.db.Exec("DELETE FROM "+m.table("traces")+" WHERE trace_id=?", traceIDString(pcommon.TraceID{3}))
			require.NoError(t, err)
			_, err = m.db.Exec("INSERT INTO " + m.table(writerDeletionTable) + " (org_id,space_id,agent_id,writer_id) VALUES ('ORG','SPACE','A','W')")
			require.NoError(t, err)
			require.EqualValues(t, 1, m.expect(t, "scan", "legacy").Blocked)
			_, err = m.db.Exec("UPDATE " + m.table(writerDeletionTable) + " SET released=TRUE")
			require.NoError(t, err)
			m.plan = m.expect(t, "scan", "legacy").Plan
			m.expect(t, "apply", "ready")
			id := traceIDString(business.TraceID())
			f.restartAfterMigration(t)
			require.Equal(t, 2, f.count(t, "traces", id))
			for _, suffix := range []string{"diagnosis_outputs", "diagnosis_mixed"} {
				require.Equal(t, 1, f.count(t, suffix, id))
			}
			require.Equal(t, 409, f.sendTraces(deletionAgent{"ORG", "SPACE", "agent-a"}, id, 2, nil).Code)
			// The same payload and attributes can hide a difference in a
			// nullable column or the original timestamp. Both must block.
			for _, change := range []string{
				"status_message=NULL,updated_at=updated_at",
				"status_message='',updated_at='2020-01-01 00:00:00'",
			} {
				_, err = m.db.Exec("UPDATE "+m.table("traces")+" SET "+change+" WHERE trace_id=? AND span_id=?", id, "0200000000000000")
				require.NoError(t, err)
				blocked, err := m.execute(context.Background(), "rollback")
				require.ErrorContains(t, err, "conflicting destination span")
				require.EqualValues(t, 1, blocked.Counts["destination_conflicts"])
				require.Equal(t, "done", m.expect(t, "probe", "ready").Stage)
			}
			_, err = m.db.Exec("UPDATE "+m.table("traces")+" SET payload='{}' WHERE trace_id=? AND span_id=?", id, "0200000000000000")
			require.NoError(t, err)
			_, err = m.execute(context.Background(), "verify")
			require.Error(t, err)
			_, err = m.execute(context.Background(), "rollback")
			require.Error(t, err)
			require.Equal(t, 1, f.count(t, "diagnosis_outputs", id))
			_, err = m.db.Exec("DELETE FROM "+m.table("traces")+" WHERE trace_id=? AND span_id=?", id, "0200000000000000")
			require.NoError(t, err)
			_, err = m.execute(context.Background(), "rollback")
			require.ErrorContains(t, err, "missing or conflicting mixed copy")
			require.Equal(t, "done", m.expect(t, "probe", "ready").Stage)
		})
	}
}
