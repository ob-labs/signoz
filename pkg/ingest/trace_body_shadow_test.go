package ingest

import (
	"context"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func bodyFixture(prefix string) BodyCheck {
	return BodyCheck{Prefix: prefix, Org: "org", Space: "trusted-space", Agent: "agent-a", Product: "prod-a", User: "user-1", PinnedOrg: true, Samples: 2,
		Items: []BodyCheckItem{{Trace: w1TestTraceID('A'), Span: "0102030405060708", Field: "attributes", Revision: 1}}}
}

func TestTraceBodyScopeAndBudget(t *testing.T) {
	base := bodyFixture("signoz")
	require.True(t, base.valid())
	for _, mutate := range []func(*BodyCheck){
		func(o *BodyCheck) { o.Items = nil },
		func(o *BodyCheck) { o.Items = make([]BodyCheckItem, 17) },
		func(o *BodyCheck) { o.Agent = "" },
		func(o *BodyCheck) { o.Org = " org" },
		func(o *BodyCheck) { o.Prefix = "a;" },
		func(o *BodyCheck) { o.Samples = 51 },
		func(o *BodyCheck) { o.Samples = -1 },
	} {
		o := base
		mutate(&o)
		_, err := CheckTraceBodies(context.Background(), nil, o)
		require.Error(t, err)
	}
	require.True(t, base.Items[0].valid())
	for _, mutate := range []func(*BodyCheckItem){
		func(i *BodyCheckItem) { i.Field = "attributes) FROM t --" },
		func(i *BodyCheckItem) { i.SHA256 = strings.Repeat("Z", 64) },
		func(i *BodyCheckItem) { i.Span = "0000000000000000" },
		func(i *BodyCheckItem) { i.Trace = strings.Repeat("0", 32) },
		func(i *BodyCheckItem) { i.Revision = 0 },
	} {
		item := base.Items[0]
		mutate(&item)
		require.False(t, item.valid())
	}
}

func TestOceanBaseTraceBodyHistoricalIsolation(t *testing.T) {
	ctx := context.Background()
	db, _, cfg := w1IntegrationRouter(t, true)
	cfg.TraceWriteIsolationEnabled = false
	t.Setenv("SIGNOZ_AIVISION_TRACE_W1_ENABLED", "false")
	legacy := mux.NewRouter()
	require.NoError(t, AddToRouter(legacy, cfg, testLogger()))
	fixture := w1Fixture("ABC")
	fixture.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().PutStr("body", strings.Repeat("😀", 70000))
	require.Zero(t, postW1Fixture(t, legacy, fixture, true).PartialSuccess().RejectedSpans())
	// Only this test's randomly prefixed legacy row is oversized, before
	// deriving its ledger. No giant value is passed through the client.
	raw := spansTable(cfg.TablePrefix)
	_, err := db.Exec("UPDATE "+raw+` SET attributes=CONCAT('{"body":"',REPEAT('x',?),'"}') WHERE trace_id=?`, shadowComponentMax+1, w1TestTraceID('B'))
	require.NoError(t, err)
	page, err := ReconcileW1Page(ctx, db, W1ReconcileOptions{Prefix: cfg.TablePrefix, Org: "org", Space: "trusted-space", Limit: 10, Apply: true, PinnedOrg: true})
	require.NoError(t, err)
	require.Len(t, page.Items, 3)
	for _, i := range page.Items {
		require.Equal(t, "applied", i.State)
	}
	o := bodyFixture(cfg.TablePrefix)
	a := o.Items[0]
	b, c, old, invalid, changed := a, a, a, a, a
	b.Trace = w1TestTraceID('B')
	c.Trace = w1TestTraceID('C')
	c.Field = "payload"
	old.Revision++
	invalid.Field = "unknown"
	changed.SHA256 = strings.Repeat("0", 64)
	check := func(q BodyCheck, want ...string) []BodyCheckResult {
		t.Helper()
		rows, e := CheckTraceBodies(ctx, db, q)
		require.NoError(t, e)
		var got []string
		for _, r := range rows {
			got = append(got, r.State)
			if r.State != "verified" {
				require.Equal(t, BodyCheckResult{State: r.State}, r)
			}
		}
		require.Equal(t, want, got)
		t.Logf("states %v", got)
		return rows
	}
	before := readW1Snapshot(t, db, cfg.TablePrefix, 'A')
	mixed := o
	mixed.Items = []BodyCheckItem{a, b, old, invalid, changed, c}
	rows := check(mixed, "verified", "component_limit", "unavailable", "invalid_selection", "content_changed", "verified")
	require.Equal(t, 3, rows[0].Pages)
	require.Len(t, rows[0].RawMicros, 2)
	require.Len(t, rows[0].ChunkMicros, 2)
	require.Equal(t, before, readW1Snapshot(t, db, cfg.TablePrefix, 'A'))
	foreign := o
	foreign.Agent = "AGENT-A"
	check(foreign, "unavailable")
	foreign = o
	foreign.User = "USER-1"
	check(foreign, "unavailable")
	_, err = db.Exec("INSERT INTO "+tableName(cfg.TablePrefix, markerDeletionTable)+" (org_id,space_id,trace_id,agent_id) VALUES('org','trusted-space',?,'agent-a')", a.Trace)
	require.NoError(t, err)
	mixed.Items = []BodyCheckItem{a, c}
	check(mixed, "unavailable", "verified")
	_, err = db.Exec("UPDATE " + tableName(cfg.TablePrefix, agentDeletionTable) + " SET gate_request='blocked' WHERE agent_id='agent-a'")
	require.NoError(t, err)
	check(mixed, "unavailable", "unavailable")
}
