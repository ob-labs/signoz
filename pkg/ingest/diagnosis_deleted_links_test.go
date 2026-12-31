package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiagnosisMigrationDeletedEvidenceDB(t *testing.T) {
	for _, name := range []string{"SIGNOZ_TEST_SEEKDB_DSN", "SIGNOZ_TEST_OCEANBASE_DSN"} {
		t.Run(name, func(t *testing.T) {
			dsn := os.Getenv(name)
			if dsn == "" {
				t.Skip("set a disposable test database DSN")
			}
			ctx := context.Background()
			f := newDeletionFixture(t, dsn, false)
			a := deletionAgent{"ORG", "SPACE", "agent-a"}
			publisher := deletionAgent{"ORG", "SPACE", "agent-b"}
			source, removed, live := strings.Repeat("a", 32), strings.Repeat("d", 32), strings.Repeat("e", 32)
			require.Equal(t, 200, f.sendTraces(a, source, 1, nil).Code)
			refs := f.command(t, "resolve", traceDeletionInput{deletionAgent: a, TraceIDs: []string{source}}, 200).Sources
			require.Len(t, refs, 1)

			// A single-table publisher recorded both native ownership and
			// incoming evidence links. Delete one output as its own trace.
			store := newTraceDeletionStore(f.db, f.prefix, a.Org)
			ep := endpoint{cfg: Config{TablePrefix: f.prefix, OrgID: a.Org}, db: f.db, tracesTable: spansTable(f.prefix), traceDeletion: &store}
			for _, id := range []string{removed, live} {
				td := testTraceData(publisher, id, 2, refs)
				attrs := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes()
				body, err := json.Marshal(attrs.AsRaw())
				require.NoError(t, err)
				attrs.PutStr("record.body", string(body))
				rows, err := buildSpanRows(td, a.Org)
				require.NoError(t, err)
				require.NoError(t, ep.insertBatch(ctx, ep.tracesTable, spanInsertColumns, spanUpsert, writeBatch{rows: rows}))
			}
			remove := func(agent deletionAgent, id string) {
				t.Helper()
				req := traceDeletionInput{deletionAgent: agent, RequestID: "delete-" + id, ActorKey: "fixture", TraceIDs: []string{id}}
				for _, op := range []string{"begin", "commit", "finish"} {
					f.command(t, op, req, 200)
				}
			}
			remove(publisher, removed)
			require.Zero(t, f.count(t, "traces", removed))
			require.Equal(t, 2, f.count(t, evidenceDeletionTable, source))
			m := f.legacyMigration(t)
			var manifest bytes.Buffer
			m.manifest = json.NewEncoder(&manifest)
			scan := m.expect(t, "scan", "legacy")
			require.Zero(t, scan.Blocked)
			require.EqualValues(t, 1, scan.Counts["deleted_output_links"])
			require.Contains(t, manifest.String(), `"action":"remove_deleted_output_link"`)
			require.NotContains(t, manifest.String(), "record.body")
			m.manifest, m.plan = nil, scan.Plan
			require.Equal(t, 2, f.count(t, evidenceDeletionTable, source))

			// A requested ID alone is not proof of deletion. The original
			// source generation and the output's cleared ownership matter too.
			exec := func(q string, args ...any) {
				t.Helper()
				_, err := f.db.Exec(q, args...)
				require.NoError(t, err)
			}
			for _, change := range []struct {
				query, before, after string
				blocked              int
			}{
				{"UPDATE " + m.table(commandDeletionTable) + " SET sources=REPLACE(sources,?,?)", removed, live, 1},
				{"UPDATE " + m.table(markerDeletionTable) + " SET space_id=REPLACE(space_id,?,?)", a.Space, "other", 1},
				// Changing the source generation invalidates both links.
				{"UPDATE " + m.table(ownershipDeletionTable) + " SET provenance=REPLACE(provenance,?,?)", refs[0].Source, strings.Repeat("b", 32), 2},
				{"UPDATE " + m.table(ownershipDeletionTable) + " SET provenance=REPLACE(provenance,?,?)", "{}", `{"source_id":"reused"}`, 1},
			} {
				exec(change.query, change.before, change.after)
				rejected := m.expect(t, "scan", "legacy")
				require.EqualValues(t, change.blocked, rejected.Counts["unverified_links"], change.query)
				require.EqualValues(t, change.blocked, rejected.Blocked)
				_, err := m.execute(ctx, "apply")
				require.Error(t, err)
				exec(change.query, change.after, change.before)
			}

			m.seed(t, testTraceData(a, removed, 3, nil))
			require.EqualValues(t, 1, m.expect(t, "scan", "legacy").Counts["unverified_links"])
			exec("DELETE FROM "+m.table("traces")+" WHERE trace_id=?", removed)

			// A new marker after final reconciliation must abort the whole
			// publish transaction. Removing the ambiguity permits resumption.
			m.checkpoint = func(stage string) error {
				if stage == "verified" {
					exec("INSERT INTO "+m.table(markerDeletionTable)+" (org_id,space_id,trace_id,agent_id) VALUES (?,?,?,?)", a.Org, a.Space, removed, a.Agent)
				}
				return nil
			}
			_, err := m.execute(ctx, "apply")
			require.ErrorContains(t, err, "deleted output proof changed")
			require.Equal(t, 2, f.count(t, evidenceDeletionTable, source))
			require.Equal(t, "cleaning", m.expect(t, "probe", "interrupted").Stage)
			m.checkpoint = nil
			_, err = m.execute(ctx, "resume")
			require.ErrorContains(t, err, "unresolved records")
			exec("DELETE FROM "+m.table(markerDeletionTable)+" WHERE agent_id=?", a.Agent)
			m.expect(t, "resume", "ready")
			f.restartAfterMigration(t)
			require.Equal(t, 1, f.count(t, evidenceDeletionTable, source))
			require.Equal(t, 1, f.count(t, markerDeletionTable, removed))
			require.Zero(t, f.count(t, "diagnosis_outputs", removed))
			require.Equal(t, 1, f.count(t, "diagnosis_outputs", live))
			remove(a, source)
			require.Zero(t, f.count(t, "traces", source))
			require.Zero(t, f.count(t, evidenceDeletionTable, source))
			require.Zero(t, f.count(t, "diagnosis_outputs", live))
			m.expect(t, "rollback", "legacy")
			require.Zero(t, f.count(t, "traces", removed))
			require.Equal(t, 1, f.count(t, markerDeletionTable, removed))
		})
	}
}
