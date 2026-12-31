package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

func TestDiagnosisMigrationLegacyDB(t *testing.T) {
	for _, name := range []string{"SIGNOZ_TEST_SEEKDB_DSN", "SIGNOZ_TEST_OCEANBASE_DSN"} {
		t.Run(name, func(t *testing.T) {
			dsn := os.Getenv(name)
			if dsn == "" {
				t.Skip("set a disposable test database DSN")
			}
			f, m := migrationFixture(t, dsn)
			td := ptrace.NewTraces()
			_, record := legacySpan(td, 1, false)
			legacySpan(td, 2, true)
			historicalSpan(td, 3, false)
			m.seed(t, td)
			var manifest bytes.Buffer
			m.manifest = json.NewEncoder(&manifest)
			r := m.expect(t, "scan", "legacy")
			require.EqualValues(t, 2, r.Counts["legacy_key_outputs"])
			require.EqualValues(t, 2, r.Counts["legacy_requires_managed"])
			require.EqualValues(t, 2, r.Blocked)
			require.Contains(t, manifest.String(), `"legacy_key":true`)
			require.NotContains(t, manifest.String(), "record.body")
			m.plan = r.Plan
			_, err := m.execute(context.Background(), "apply")
			require.Error(t, err)
			require.Equal(t, 1, f.count(t, "traces", traceIDString(record.TraceID())))
			m.expect(t, "probe", "legacy")
		})
	}
}

func legacySpan(td ptrace.Traces, id byte, stats bool) (pcommon.Map, ptrace.Span) {
	s := historicalSpan(td, id, stats)
	rs := td.ResourceSpans().At(td.ResourceSpans().Len() - 1)
	rs.ScopeSpans().At(0).Scope().SetName("agentlens.records")
	r := rs.Resource().Attributes()
	r.Remove(traceDeletionEvidencePublisher)
	r.PutStr("aivision.agent.product", "fixture-agent")
	if !stats {
		a := s.Attributes()
		a.PutStr("diagnoser_uuid", "diagnoser")
		body := a.AsRaw()
		delete(body, "record.body")
		body["space_uuid"] = "SPACE"
		raw, _ := json.Marshal(body)
		a.PutStr("record.body", string(raw))
	}
	return r, s
}

func TestLegacyPublisherShape(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*historyPublisher, pcommon.Map, pcommon.Map)
	}{
		{"explicit false", func(_ *historyPublisher, r, a pcommon.Map) { r.PutBool(traceDeletionEvidencePublisher, false) }},
		{"invalid type", func(_ *historyPublisher, r, a pcommon.Map) { r.PutStr(traceDeletionEvidencePublisher, "true") }},
		{"missing key", func(_ *historyPublisher, r, a pcommon.Map) { r.Remove(diagnosisKeyID) }},
		{"modern references", func(_ *historyPublisher, r, a pcommon.Map) { a.PutStr(traceDeletionSourceRefs, "[]") }},
		{"other scope", func(p *historyPublisher, r, a pcommon.Map) { p.scope = "external" }},
		{"user mismatch", func(p *historyPublisher, r, a pcommon.Map) { p.user = "another-user" }},
		{"missing product", func(_ *historyPublisher, r, a pcommon.Map) { r.Remove("aivision.agent.product") }},
		{"changed job", func(_ *historyPublisher, r, a pcommon.Map) { a.PutStr("job_uuid", "other-job") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, s := legacySpan(ptrace.NewTraces(), 9, false)
			p := historyPublisher{"agentlens", "agentlens.records", "user-a", "fixture-agent"}
			tc.edit(&p, r, s.Attributes())
			e := historyEvent{key: traceSourceKey{"ORG", "SPACE", traceIDString(s.TraceID())}, span: "0900000000000000"}
			resource, _ := json.Marshal(r.AsRaw())
			attrs, _ := json.Marshal(s.Attributes().AsRaw())
			require.Equal(t, unverifiedSpan, e.classify(s.Name(), p, resource, attrs))
		})
	}
}

func TestLegacyPublisherVerification(t *testing.T) {
	for _, tc := range []struct {
		name, reason  string
		managed       bool
		rows, matches int
	}{
		{"no app schemas", "legacy_requires_managed", false, 0, 0},
		{"matched", "", true, 1, 1},
		{"deleted job", "legacy_missing_jobs", true, 0, 0},
		{"conflict", "legacy_key_conflicts", true, 1, 0},
		{"ambiguous", "legacy_key_conflicts", true, 2, 1},
		{"unavailable", "", true, -1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			m := storageMigration{db: db, managed: tc.managed}
			v := inventory{counts: map[string]int64{}}
			for i, kind := range []historyKind{recordSpan, statisticsSpan} {
				r, s := legacySpan(ptrace.NewTraces(), byte(i+1), kind == statisticsSpan)
				event := historyEvent{key: traceSourceKey{"ORG", "SPACE", traceIDString(s.TraceID())}, span: "0900000000000000"}
				resource, _ := json.Marshal(r.AsRaw())
				attrs, _ := json.Marshal(s.Attributes().AsRaw())
				p := historyPublisher{"agentlens", "agentlens.records", "user-a", "fixture-agent"}
				require.Equal(t, kind, event.classify(s.Name(), p, resource, attrs))
				v.groups = append(v.groups, historyGroup{events: []historyEvent{event}})
			}
			failure := errors.New("unavailable")
			if tc.managed {
				// A record and its task statistics share one check per inventory.
				q := mock.ExpectQuery(legacyPublisherQuery).WithArgs("SPACE", "agent-a", "task", "job")
				if tc.rows < 0 {
					q.WillReturnError(failure)
				} else {
					q.WillReturnRows(sqlmock.NewRows([]string{"rows", "matches"}).AddRow(tc.rows, tc.matches))
				}
			}
			err = m.checkLegacyPublishers(context.Background(), &v)
			require.NoError(t, mock.ExpectationsWereMet())
			if tc.rows < 0 {
				require.ErrorIs(t, err, failure)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 2, v.counts["legacy_key_outputs"])
			if tc.reason == "" {
				require.Zero(t, v.blocked)
			} else {
				require.EqualValues(t, 2, v.counts[tc.reason])
				require.EqualValues(t, 2, v.blocked)
			}
		})
	}
}
