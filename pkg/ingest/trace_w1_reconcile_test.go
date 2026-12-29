package ingest

import (
	"context"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

func TestW1HistoryRequiresTrustedStamps(t *testing.T) {
	o := W1ReconcileOptions{Org: "org", Space: "space"}
	stamps := `{"aivision.agent.id":"agent","aivision.user.id":"u","aivision.agent.product":"p","aivision.space.id":"space"`
	for _, suffix := range []string{`}`, `,"aivision.org.id":"ORG"}`, `,"aivision.org.id":"org","aivision.user.id":"u"}`, `,"aivision.org.id":true}`} {
		_, ok := o.owner(stamps + suffix)
		require.False(t, ok)
	}
	_, ok := o.owner(stamps + `,"aivision.org.id":"org","other":{"nested":true}}`)
	require.True(t, ok)
	o.PinnedOrg = true
	_, ok = o.owner(stamps + "}")
	require.True(t, ok)
	_, ok = o.owner(stamps + `,"aivision.org.id":"other"}`)
	require.False(t, ok)
}

func TestOceanBaseW1ReconcileScopedPageAndReplay(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, true)
	cfg.TraceWriteIsolationEnabled = false
	legacy := mux.NewRouter()
	t.Setenv("SIGNOZ_AIVISION_TRACE_W1_ENABLED", "false")
	require.NoError(t, AddToRouter(legacy, cfg, testLogger()))
	fixture := w1Fixture("ABBCD")
	spans := fixture.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	spans.At(2).SetSpanID(pcommon.SpanID{23})
	spans.At(0).Attributes().PutStr("note", "中文")
	require.Zero(t, postW1Fixture(t, legacy, fixture, true).PartialSuccess().RejectedSpans())
	raw := spansTable(cfg.TablePrefix)
	_, err := db.Exec("UPDATE "+raw+" SET user_id='USER-1' WHERE trace_id=? AND span_id=?", w1TestTraceID('B'), "1700000000000000")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO "+tableName(cfg.TablePrefix, markerDeletionTable)+"(org_id,space_id,trace_id,agent_id) VALUES('org','trusted-space',?,'agent-a')", w1TestTraceID('C'))
	require.NoError(t, err)
	ctx := context.Background()
	o := W1ReconcileOptions{Prefix: cfg.TablePrefix, Org: "org", Space: "trusted-space", Limit: 2, PinnedOrg: true}
	page := func() W1ReconcilePage {
		p, e := ReconcileW1Page(ctx, db, o)
		require.NoError(t, e)
		return p
	}
	dry := page()
	require.Len(t, dry.Items, 2)
	require.Equal(t, "eligible", dry.Items[0].State)
	require.Equal(t, "unverified_owner", dry.Items[1].State)
	require.Equal(t, w1TestTraceID('B'), dry.Next)
	for _, suffix := range []string{w1TraceTable, w1SpanTable} {
		var n int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+tableName(cfg.TablePrefix, suffix)).Scan(&n))
		require.Zero(t, n)
	}
	o.Apply = true
	o.Space = "TRUSTED-SPACE"
	require.Empty(t, page().Items)
	o.Space = "trusted-space"
	first := page()
	require.Equal(t, "applied", first.Items[0].State)
	require.Equal(t, "unverified_owner", first.Items[1].State)
	require.Equal(t, "existing", page().Items[0].State)
	o.After = first.Next
	second := page()
	require.Empty(t, second.Next)
	require.Equal(t, "deletion_blocked", second.Items[0].State)
	require.Equal(t, "applied", second.Items[1].State)
	snap := readW1Snapshot(t, db, cfg.TablePrefix, 'A')
	rows, err := buildSpanRows(fixture, cfg.OrgID)
	require.NoError(t, err)
	_, size, err := w1NormalizedFacts(rows[0])
	require.NoError(t, err)
	require.Equal(t, size, snap.bytes)
	replay := w1Fixture("ABDE")
	firstSpan := replay.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	firstSpan.Attributes().PutStr("note", "中文")
	result := postW1Fixture(t, router, replay, false).PartialSuccess()
	require.EqualValues(t, 1, result.RejectedSpans())
	require.Contains(t, result.ErrorMessage(), string(w1LegacyCapacityUnproven))
	require.Equal(t, snap, readW1Snapshot(t, db, cfg.TablePrefix, 'A'))
	require.EqualValues(t, 1, readW1Snapshot(t, db, cfg.TablePrefix, 'E').spans)
	firstSpan.SetName("a") // Same length, different bytes under a case-insensitive collation.
	postW1Fixture(t, router, replay, true)
	after := readW1Snapshot(t, db, cfg.TablePrefix, 'A')
	require.Equal(t, snap.bytes, after.bytes)
	require.Equal(t, snap.revision+1, after.revision)
	postW1Fixture(t, router, replay, false)
	require.Equal(t, after, readW1Snapshot(t, db, cfg.TablePrefix, 'A'))
}

func TestOceanBaseW1ReconcileRollbackAndContinuation(t *testing.T) {
	db, _, cfg := w1IntegrationRouter(t, false)
	rows, err := buildSpanRows(w1Fixture("ABC"), cfg.OrgID)
	require.NoError(t, err)
	for _, row := range rows {
		_, err = db.Exec("INSERT INTO "+spansTable(cfg.TablePrefix)+spanInsertColumns, row...)
		require.NoError(t, err)
	}
	o := W1ReconcileOptions{Prefix: cfg.TablePrefix, Org: "org", Space: "trusted-space", Limit: 3, PinnedOrg: true, Apply: true}
	// Force the directory insert to fail after the narrow span insert.
	_, err = db.Exec("CREATE TRIGGER " + cfg.TablePrefix + "_trigger BEFORE INSERT ON " + tableName(cfg.TablePrefix, w1TraceTable) + " FOR EACH ROW BEGIN IF NEW.trace_id='" + w1TestTraceID('B') + "' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test failure'; END IF; END")
	if err != nil {
		t.Skipf("no trigger support: %v", err)
	}
	t.Cleanup(func() { _, _ = db.Exec("DROP TRIGGER IF EXISTS " + cfg.TablePrefix + "_trigger") })
	result, err := ReconcileW1Page(context.Background(), db, o)
	require.Error(t, err)
	require.Len(t, result.Items, 3)
	require.Equal(t, "applied", result.Items[0].State)
	require.Equal(t, "failed", result.Items[1].State)
	require.Equal(t, "applied", result.Items[2].State)
	var count int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM "+tableName(cfg.TablePrefix, w1SpanTable)+" WHERE trace_id=?", w1TestTraceID('B')).Scan(&count))
	require.Zero(t, count)
}

func TestW1InterruptedReconciliationOnlyAdvancesPastAttemptedKeys(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	page, err := reconcileW1Keys(ctx, []string{"a", "b", "c"}, 2, func(context.Context, *W1ReconcileItem) (string, error) {
		cancel()
		return "applied", nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, page.Items, 1)
	require.Equal(t, "a", page.Next)
}
