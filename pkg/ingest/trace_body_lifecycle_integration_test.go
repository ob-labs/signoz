package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

func TestOceanBaseBodyLifecycle(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, true)
	ctx := context.Background()
	f := deletionFixture{db: db, prefix: cfg.TablePrefix, router: router}
	a := BodySpan{Prefix: f.prefix, Org: "org", Space: "trusted-space", Agent: "agent-a", User: "user-1", Product: "prod-a", Trace: w1TestTraceID('A'), Span: "0102030405060708"}
	b, other, artifact := a, a, a
	b.Trace = w1TestTraceID('B')
	other.Space = "other-space"
	artifact.Trace = w1TestTraceID('C')
	linked := artifact
	linked.Agent = "agent-diagnostic"
	linked.Trace = w1TestTraceID('D')
	req := traceDeletionInput{deletionAgent: deletionAgent{a.Org, a.Space, a.Agent}, RequestID: "body-cancel", ActorKey: "fixture-key", TraceIDs: []string{a.Trace}}

	input := func(ids, space string) ptrace.Traces {
		batch := w1Fixture(ids)
		rs := batch.ResourceSpans().At(0)
		rs.Resource().Attributes().PutStr(trustedOrgIDKey, a.Org)
		rs.Resource().Attributes().PutStr(trustedSpaceIDKey, space)
		spans := rs.ScopeSpans().At(0).Spans()
		for i := 0; i < spans.Len(); i++ {
			spans.At(i).Attributes().PutStr("body", strings.Repeat("x", shadowChunkBytes+1))
		}
		return batch
	}
	batch := input("AB", a.Space)
	require.Zero(t, postW1Fixture(t, router, batch, true).PartialSuccess().RejectedSpans())
	require.Zero(t, postW1Fixture(t, router, input("A", other.Space), true).PartialSuccess().RejectedSpans())
	source := f.command(t, "resolve", req, http.StatusOK).Sources
	require.Len(t, source, 1)
	refs, err := json.Marshal(source)
	require.NoError(t, err)
	evidence := input("C", a.Space)
	rs := evidence.ResourceSpans().At(0)
	rs.Resource().Attributes().PutBool(traceDeletionEvidencePublisher, true)
	rs.ScopeSpans().At(0).Spans().At(0).Attributes().PutStr(traceDeletionSourceRefs, string(refs))
	require.Zero(t, postW1Fixture(t, router, evidence, true).PartialSuccess().RejectedSpans())

	diagnosis := input("D", a.Space)
	dr := diagnosis.ResourceSpans().At(0)
	dr.Resource().Attributes().PutBool(traceDeletionEvidencePublisher, true)
	dr.Resource().Attributes().PutStr(trustedDeletionAgent, linked.Agent)
	dr.ScopeSpans().At(0).Spans().At(0).Attributes().PutStr(traceDeletionSourceRefs, string(refs))
	require.Zero(t, postW1Fixture(t, router, diagnosis, true).PartialSuccess().RejectedSpans())

	require.NoError(t, CreateBodyTrial(ctx, db, f.prefix))
	middle := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	require.NoError(t, CreateDatedBodyTrial(ctx, db, f.prefix, middle, middle.AddDate(0, 0, 1), false))
	layouts := []bodyLayout{{}, {dated: true}}
	count := func(table string, s BodySpan) int {
		t.Helper()
		var n int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE "+storedDeletionTraceWhere,
			s.Org, s.Space, s.Trace, s.Org, s.Space, s.Trace).Scan(&n))
		return n
	}
	verify := func(s BodySpan, denied bool) {
		t.Helper()
		for _, layout := range layouts {
			tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
			require.NoError(t, err)
			attrs, payload, readErr := readBodyPair(ctx, tx, s, nil, layout)
			require.NoError(t, tx.Rollback())
			if denied {
				require.ErrorIs(t, readErr, ErrBodyUnavailable)
				require.Empty(t, attrs)
				require.Empty(t, payload)
				continue
			}
			require.NoError(t, readErr)
			var rawAttrs, rawPayload string
			require.NoError(t, db.QueryRowContext(ctx, "SELECT attributes,payload FROM "+spansTable(f.prefix)+" WHERE "+storedEvidenceSpanWhere,
				s.Org, s.Space, s.Trace, s.Org, s.Space, s.Trace, s.Span).Scan(&rawAttrs, &rawPayload))
			require.True(t, attrs == rawAttrs && payload == rawPayload, "body must match the current scoped row")
		}
	}
	publish := func(s BodySpan) {
		t.Helper()
		require.NoError(t, PublishBodyTrial(ctx, db, s))
		require.NoError(t, PublishDatedBodyTrial(ctx, db, s))
		verify(s, false)
	}
	for _, s := range []BodySpan{a, b, other, artifact, linked} {
		publish(s)
		for _, layout := range layouts {
			require.Equal(t, 2, count(layout.views(f.prefix), s))
			require.Greater(t, count(layout.blocks(f.prefix), s), 1)
		}
	}

	job, err := PrepareBodyTrial(ctx, db, a, false)
	require.NoError(t, err)
	linkJob, err := PrepareBodyTrial(ctx, db, linked, true)
	require.NoError(t, err)
	// Replace a diagnosis with an unrelated Span at the same key. Its original
	// row must survive even though the previous diagnosis had cached bytes.
	replacement := input("C", a.Space)
	replacement.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName("replacement")
	require.Zero(t, postW1Fixture(t, router, replacement, true).PartialSuccess().RejectedSpans())
	// Move the source to a different date partition. A cleanup based on the
	// latest payload hash or timestamp alone would leave the old copy behind.
	changed := input("A", a.Space)
	span := changed.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	span.SetStartTimestamp(1797078050000000000)
	span.SetEndTimestamp(1797078050000002000)
	span.Attributes().PutStr("body", strings.Repeat("y", shadowChunkBytes+1))
	require.Zero(t, postW1Fixture(t, router, changed, true).PartialSuccess().RejectedSpans())
	require.ErrorIs(t, job.Publish(ctx, db), ErrBodyUnavailable)
	publish(a)
	fresh, err := PrepareBodyTrial(ctx, db, a, true)
	require.NoError(t, err)
	for _, l := range layouts {
		require.Equal(t, 4, count(l.views(f.prefix), a))
		t.Logf("published dated=%t target revisions=2 views=4 blocks=%d", l.dated, count(l.blocks(f.prefix), a))
	}

	command := func(op, phase string) {
		t.Helper()
		for range 2 {
			result := f.command(t, op, req, http.StatusOK)
			require.Equal(t, phase, result.Phase)
			require.Equal(t, source, result.Sources)
		}
	}
	// Queue a disjoint job before begin. Publication must succeed while A
	// is prepared, even if the evidence emitter and the source share an Agent.
	sibling := b
	sibling.Trace = w1TestTraceID('E')
	require.Zero(t, postW1Fixture(t, router, input("E", a.Space), true).PartialSuccess().RejectedSpans())
	queued, err := PrepareBodyTrial(ctx, db, sibling, true)
	require.NoError(t, err)
	command("begin", "prepared")
	require.NoError(t, queued.Publish(ctx, db))
	require.NoError(t, PublishBodyTrial(ctx, db, sibling))
	verify(sibling, false)
	verify(b, false)
	require.Equal(t, 200, requestW1Fixture(t, router, input("F", a.Space), true).Code)
	mixed := requestW1Fixture(t, router, input("AG", a.Space), true)
	require.Equal(t, 503, mixed.Code)
	require.EqualValues(t, 1, readW1Snapshot(t, db, f.prefix, 'G').spans)
	beforeA, beforeB := readW1Snapshot(t, db, f.prefix, 'A'), readW1Snapshot(t, db, f.prefix, 'B')
	rejected := input("AB", a.Space)
	rejectedSpans := rejected.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	for i := 0; i < 2; i++ {
		rejectedSpans.At(i).Attributes().PutStr("oversize", strings.Repeat("x", 1<<20))
	}
	require.EqualValues(t, 2, postW1Fixture(t, router, rejected, false).PartialSuccess().RejectedSpans())
	require.Equal(t, beforeA, readW1Snapshot(t, db, f.prefix, 'A'))
	beforeB.rejected++
	require.Equal(t, beforeB, readW1Snapshot(t, db, f.prefix, 'B'))
	t.Log("prepared: rejected-only W1 attempts left A unchanged and incremented B once")
	t.Log("prepared: same-Agent queued publication succeeded, both layouts readable; W1 accepted unrelated F and mixed-batch G")
	verify(a, true)
	verify(linked, true)
	require.ErrorIs(t, linkJob.Publish(ctx, db), ErrBodyUnavailable)
	require.ErrorIs(t, fresh.Publish(ctx, db), ErrBodyUnavailable)
	verify(other, false)
	t.Log("prepared: reads and queued publications denied for source and cross-Agent evidence, other Space still readable")
	command("cancel", "canceled")
	verify(a, false)
	verify(linked, false)
	t.Log("canceled: source and linked evidence readable again")
	req.RequestID = "body-delete"
	command("begin", "prepared")
	// A mismatched generation in the last table must roll back deletes
	// in earlier tables as well as the marker and evidence cleanup.
	broken := layouts[1].views(f.prefix)
	_, err = db.Exec("UPDATE "+broken+" SET source_epoch='unexpected' WHERE space_id=? AND trace_id=?", a.Space, a.Trace)
	require.NoError(t, err)
	store := newTraceDeletionStore(db, f.prefix, a.Org)
	_, err = store.execute(ctx, "commit", req)
	require.ErrorIs(t, err, errTraceNotDeletable)
	command("state", "prepared")
	verify(b, false)
	require.Equal(t, 4, count(layouts[0].views(f.prefix), a))
	require.Equal(t, 2, count(layouts[0].views(f.prefix), linked))
	require.Zero(t, count(tableName(f.prefix, markerDeletionTable), a))
	require.Equal(t, 1, count(spansTable(f.prefix), a))
	verify(a, true)
	verify(linked, true)
	t.Log("injected cleanup conflict: phase=prepared marker=0 raw=1 plain_views=4 evidence_views=2 access=denied")
	_, err = db.Exec("UPDATE "+broken+" SET source_epoch=? WHERE space_id=? AND trace_id=?", store.epoch, a.Space, a.Trace)
	require.NoError(t, err)
	command("commit", "committed")
	verify(b, false)
	command("finish", "complete")
	command("commit", "complete")

	// Replaying the original mixed envelope must refuse only A.
	replay := postW1Fixture(t, router, batch, true).PartialSuccess()
	require.EqualValues(t, 1, replay.RejectedSpans())
	require.Contains(t, replay.ErrorMessage(), string(w1Deleted))
	require.EqualValues(t, 1, postW1Fixture(t, router, evidence, true).PartialSuccess().RejectedSpans())
	require.ErrorIs(t, fresh.Publish(ctx, db), ErrBodyUnavailable)
	require.ErrorIs(t, linkJob.Publish(ctx, db), ErrBodyUnavailable)
	require.Error(t, PublishBodyTrial(ctx, db, a))
	require.Error(t, PublishDatedBodyTrial(ctx, db, a))
	verify(a, true)
	require.Equal(t, 1, count(tableName(f.prefix, markerDeletionTable), a))
	for _, suffix := range []string{"traces", w1TraceTable, w1SpanTable} {
		require.Zero(t, count(tableName(f.prefix, suffix), a), suffix)
	}
	for _, layout := range layouts {
		for _, s := range []BodySpan{a, artifact, linked} {
			require.Zero(t, count(layout.views(f.prefix), s))
			require.Zero(t, count(layout.blocks(f.prefix), s))
		}
	}
	var name string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT span_name FROM "+spansTable(f.prefix)+" WHERE "+storedEvidenceSpanWhere,
		a.Org, a.Space, artifact.Trace, a.Org, a.Space, artifact.Trace, artifact.Span).Scan(&name))
	require.Equal(t, "replacement", name)
	verify(b, false)
	verify(other, false)
	require.Zero(t, count(spansTable(f.prefix), linked))
	t.Logf("complete: raw=0 marker=1 views=0 blocks=0 overwritten_evidence=preserved linked_evidence=erased")
	t.Logf("replay: mixed rejected=%d/2 evidence rejected=1/1 queued jobs denied=2/2 sibling=readable other_space_same_id=readable", replay.RejectedSpans())
}

// Simulate a queued job selecting a row before a repair, a concurrent
// deletion command, and a layout left with only its last physical copy.
func TestOceanBaseBodyPublicationFence(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	f := deletionFixture{db: db, prefix: cfg.TablePrefix, router: router}
	s := BodySpan{Prefix: f.prefix, Org: "org", Space: "trusted-space", Agent: "agent-a", User: "user-1", Product: "prod-a", Trace: w1TestTraceID('A'), Span: "0102030405060708"}
	batch := w1Fixture("A")
	rs := batch.ResourceSpans().At(0)
	rs.Resource().Attributes().PutStr(trustedOrgIDKey, s.Org)
	rs.ScopeSpans().At(0).Spans().At(0).Attributes().PutStr("stamp", "old-data")
	require.Zero(t, postW1Fixture(t, router, batch, true).PartialSuccess().RejectedSpans())
	require.NoError(t, CreateBodyTrial(ctx, db, f.prefix))
	exec := func(q string, args ...any) {
		t.Helper()
		result, err := db.ExecContext(ctx, q, args...)
		require.NoError(t, err)
		n, err := result.RowsAffected()
		require.NoError(t, err)
		require.Positive(t, n)
	}
	nrows := func(name string) int {
		t.Helper()
		var n int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tableName(f.prefix, name)).Scan(&n))
		return n
	}
	read := func(want error) {
		t.Helper()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		require.NoError(t, err)
		defer tx.Rollback()
		attrs, body, err := ReadBodyPair(ctx, tx, s)
		if want != nil {
			require.ErrorIs(t, err, want)
			require.Empty(t, attrs)
			require.Empty(t, body)
		} else {
			require.NoError(t, err)
			require.Contains(t, attrs, "new-data")
			require.Contains(t, body, "new-data")
		}
	}
	selectJob := func() BodyTrialPublication {
		t.Helper()
		job, err := PrepareBodyTrial(ctx, db, s, false)
		require.NoError(t, err)
		return job
	}
	old := selectJob()
	exec("UPDATE "+spansTable(f.prefix)+" SET attributes=REPLACE(attributes,'old-data','new-data'),payload=REPLACE(payload,'old-data','new-data') WHERE trace_id=?", s.Trace)
	fresh := selectJob()
	require.Equal(t, old.lineage, fresh.lineage)
	require.Equal(t, old.timestamp, fresh.timestamp)
	require.NotEqual(t, old.attributes, fresh.attributes)
	require.ErrorIs(t, old.Publish(ctx, db), ErrBodyUnavailable)
	require.Zero(t, nrows(bodyBlocks))
	require.Zero(t, nrows(bodyViews))
	t.Log("same length, timestamp and W1 revision: old job denied, no bytes published")
	store := newTraceDeletionStore(db, f.prefix, s.Org)
	req := traceDeletionInput{deletionAgent: deletionAgent{s.Org, s.Space, s.Agent}, RequestID: "racing-delete", ActorKey: "fixture-key", TraceIDs: []string{s.Trace}}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	require.NoError(t, err)
	defer tx.Rollback()
	prepared, err := store.transition(ctx, tx, "begin", req)
	require.NoError(t, err)
	require.Equal(t, "prepared", prepared.Phase)
	require.Len(t, prepared.Sources, 1)
	// Hold a real uncommitted gate. A snapshot-only reader could publish
	// immediately. The writer must wait and observe the committed gate.
	done := make(chan error, 1)
	go func() { done <- fresh.Publish(ctx, db) }()
	require.Eventually(t, func() bool { return db.Stats().InUse >= 2 && BodyWriteActive() }, 3*time.Second, time.Millisecond)
	select {
	case err = <-done:
		t.Fatalf("publisher passed a held deletion gate: %v", err)
	case <-time.After(75 * time.Millisecond):
	}
	require.NoError(t, tx.Commit())
	require.ErrorIs(t, <-done, ErrBodyUnavailable)
	require.Zero(t, nrows(bodyBlocks))
	require.Equal(t, "canceled", f.command(t, "cancel", req, http.StatusOK).Phase)
	require.NoError(t, fresh.Publish(ctx, db))
	read(nil)
	t.Log("concurrent publication waited for the transaction and refused the committed gate, retry after cancel succeeded")
	// Keep digest, Agent and W1 identical but change the source incarnation.
	table := tableName(f.prefix, ownershipDeletionTable)
	var original string
	require.NoError(t, db.QueryRow("SELECT provenance FROM "+table+" WHERE trace_id=?", s.Trace).Scan(&original))
	exec("UPDATE "+table+" SET provenance=REPLACE(provenance,?,?) WHERE trace_id=?", fresh.lineage.source, strings.Repeat("f", 32), s.Trace)
	read(ErrBodyUnavailable)
	require.ErrorIs(t, fresh.Publish(ctx, db), ErrBodyUnavailable)
	exec("UPDATE "+table+" SET provenance=? WHERE trace_id=?", original, s.Trace)
	read(nil)
	exec("DELETE FROM " + tableName(f.prefix, bodyViews))
	read(ErrBodyUnavailable)
	// The original still exists. Losing W1 must not convert orphaned
	// blocks into a cache miss and allow a fallback to that original.
	exec("DELETE FROM "+tableName(f.prefix, w1TraceTable)+" WHERE trace_id=?", s.Trace)
	read(ErrBodyUnavailable)
	t.Log("missing W1 with an original and orphan blocks: fallback refused")
	// Hide just the orphan blocks in this transaction. A clean legacy
	// source must retain the bounded raw path. Roll back for cleanup.
	probe, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	require.NoError(t, err)
	defer probe.Rollback()
	_, err = probe.ExecContext(ctx, "DELETE FROM "+tableName(f.prefix, bodyBlocks)+" WHERE trace_id=?", s.Trace)
	require.NoError(t, err)
	_, _, err = ReadBodyPair(ctx, probe, s)
	require.ErrorIs(t, err, ErrBodyNotPrepared)
	require.NoError(t, probe.Rollback())
	t.Log("missing W1 with an authorized original and no copies: bounded fallback permitted")
	for _, name := range []string{"traces", w1SpanTable, "trace_sources"} {
		exec("DELETE FROM "+tableName(f.prefix, name)+" WHERE trace_id=?", s.Trace)
	}
	require.Positive(t, nrows(bodyBlocks))
	req.RequestID = "orphan-cleanup"
	result := f.command(t, "begin", req, http.StatusOK)
	require.Equal(t, "prepared", result.Phase)
	require.Len(t, result.Sources, 1)
	require.Equal(t, "committed", f.command(t, "commit", req, http.StatusOK).Phase)
	require.Equal(t, "complete", f.command(t, "finish", req, http.StatusOK).Phase)
	require.Zero(t, nrows(bodyBlocks))
	require.Equal(t, 1, nrows(markerDeletionTable))
	require.ErrorIs(t, fresh.Publish(ctx, db), ErrBodyUnavailable)
	t.Log("different generation refused, orphan fallback refused, block-only cleanup verified, delayed publication refused")
}
