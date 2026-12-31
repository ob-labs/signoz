package aivision

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/instrumentation/instrumentationtest"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/SigNoz/signoz/pkg/telemetrystore/oceanbasetelemetrystore"
	"github.com/stretchr/testify/require"
)

// OceanBase limits each REPEAT result to max_allowed_packet. Concatenate
// smaller runs on the server so the stored fixture keeps its exact byte size.
func traceFixtureRepeatSQL(ch byte, size int) string {
	var runs []string
	for size > 0 {
		n := min(size, 8<<20)
		runs = append(runs, fmt.Sprintf("REPEAT('%c',%d)", ch, n))
		size -= n
	}
	return "CONCAT(" + strings.Join(runs, ",") + ")"
}

func newTraceIsolationStore(t *testing.T, queryTimeout time.Duration) (*oceanBaseStore, tracePageIntegrationFixture) {
	t.Helper()
	db, prefix, org := newPreparedTraceListDB(t)
	ctx := context.Background()
	cfg := telemetrystore.NewConfigFactory().New().(telemetrystore.Config)
	cfg.Provider = "oceanbase"
	cfg.OceanBase.DSN = os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	cfg.OceanBase.TablePrefix = prefix
	if queryTimeout > 0 {
		cfg.OceanBase.QueryTimeout = queryTimeout
	}
	settings := instrumentationtest.New().ToProviderSettings()
	backend, err := oceanbasetelemetrystore.New(ctx, settings, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backend.(interface{ Close() error }).Close()) })
	store := NewModule(settings, backend, nil, cfg).store
	f := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)}
	return store, f
}

func TestOceanBaseTraceOutlineIsolatesOversizedSpan(t *testing.T) {
	ctx := context.Background()
	store, f := newTraceIsolationStore(t, 0)
	db, org := f.db, f.org
	root, child := f.pair("scope", 1)
	child.attributes["gen_ai.input.messages"] = "small"
	_, withEvents := f.pair("scope", 2)
	_, withPayload := f.pair("scope", 3)
	withEvents.traceID, withEvents.parent, withEvents.start = root.traceID, root.spanID, child.start+1
	withPayload.traceID, withPayload.parent, withPayload.start = root.traceID, root.spanID, child.start+2
	f.insert(t, []tracePageIntegrationSpan{root, child, withEvents, withPayload})
	// Build large bodies in storage so the test never transfers them.
	for id, assignment := range map[string]string{
		root.spanID:        "attributes=JSON_OBJECT('gen_ai.input.messages'," + traceFixtureRepeatSQL('x', 33<<20) + ")",
		withEvents.spanID:  "events=JSON_ARRAY(JSON_OBJECT('body'," + traceFixtureRepeatSQL('y', 33<<20) + "))",
		withPayload.spanID: "payload=JSON_OBJECT('attributes',JSON_OBJECT('gen_ai.output.messages'," + traceFixtureRepeatSQL('z', 33<<20) + "))",
	} {
		_, err := db.Exec("UPDATE "+f.table+" SET "+assignment+" WHERE org_id=? AND trace_id=? AND span_id=?", org, root.traceID, id)
		require.NoError(t, err)
	}
	params := nativeListParams{
		From: f.start.UnixMilli(), To: f.start.Add(time.Minute).UnixMilli(),
		SpaceID: "scope", User: "subject", AgentProduct: "Codex", TraceOutline: true,
		Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: "agent"}},
	}
	tree, err := store.getTraceDetail(ctx, org, root.traceID, params)
	require.NoError(t, err)
	require.Len(t, tree.Spans, 4)
	require.False(t, tree.FullPreviewAvailable)
	require.Equal(t, "span_payload_limit", tree.Spans[0]["contentUnavailableReason"])
	require.Equal(t, "clipped", tree.Spans[0]["outline_pricing_evidence"])
	require.Equal(t, root.spanID, tree.Spans[0]["span_id"])
	require.Equal(t, "agent", tree.Spans[0]["resource"].(map[string]any)["aivision.agent.id"])
	require.NotContains(t, tree.Spans[0]["attributes"], "gen_ai.input.messages")
	require.Contains(t, tree.Spans[0]["attributes"], "langfuse.trace.tags")
	require.Equal(t, root.spanID, tree.Spans[1]["parent_span_id"])
	require.NotContains(t, tree.Spans[1], "contentUnavailableReason")
	for _, span := range tree.Spans[2:] {
		require.Equal(t, "span_payload_limit", span["contentUnavailableReason"])
		require.Equal(t, "chat", span["attributes"].(map[string]any)["gen_ai.operation.name"])
		require.NotContains(t, span, "events")
		require.NotContains(t, span, "payload")
	}
	// Oversized events do not change pricing or environment evidence.
	require.Equal(t, "complete", tree.Spans[2]["outline_pricing_evidence"])
	require.Equal(t, "complete", tree.Spans[2]["outline_environment_evidence"])
	require.Equal(t, "clipped", tree.Spans[3]["outline_pricing_evidence"])
	require.Equal(t, "clipped", tree.Spans[3]["outline_environment_evidence"])

	params.TraceID = root.traceID
	params.TraceOutline = false
	params.SpanIDs = []string{child.spanID}
	batch, err := store.getSpanBatch(ctx, org, params)
	require.NoError(t, err)
	require.Len(t, batch.Spans, 1)
	require.Equal(t, "small", batch.Spans[0]["attributes"].(map[string]any)["gen_ai.input.messages"])
	require.Equal(t, tree.Spans[1]["source_row_revision"], batch.Spans[0]["source_row_revision"])
	params.SpanIDs = []string{root.spanID}
	_, err = store.getSpanBatch(ctx, org, params)
	require.ErrorIs(t, err, errTraceWindowPayloadBudget)
	params.SpanIDs = []string{child.spanID, root.spanID}
	_, err = store.getSpanBatch(ctx, org, params)
	require.ErrorIs(t, err, errTraceWindowPayloadBudget)
	params.Filters[0].Value = "another-agent"
	empty, err := store.getSpanBatch(ctx, org, params)
	require.NoError(t, err)
	require.Empty(t, empty.Spans)
}

// Exercise the actual stored byte count, including the per-Span overhead.
func TestOceanBaseTraceOutlineByteBoundary(t *testing.T) {
	ctx := context.Background()
	// A remote 32 MiB read can take over a minute. This checks byte limits, not latency.
	store, f := newTraceIsolationStore(t, 180*time.Second)
	db, org := f.db, f.org
	root, child := f.pair("scope", 1)
	_, last := f.pair("scope", 2)
	last.traceID, last.parent, last.start = root.traceID, root.spanID, child.start+1
	f.insert(t, []tracePageIntegrationSpan{root, child, last})
	for i, id := range []string{root.spanID, child.spanID, last.spanID} {
		var base int
		_, err := db.Exec("UPDATE "+f.table+" SET events=JSON_ARRAY('') WHERE span_id=?", id)
		require.NoError(t, err)
		sizeSQL := "SELECT " + nativeSpanSourceBytesSQL() + " FROM " + f.table + " WHERE span_id=?"
		require.NoError(t, db.QueryRow(sizeSQL, id).Scan(&base))
		target := (32 << 20) + i - 1
		_, err = db.Exec("UPDATE "+f.table+" SET events=JSON_ARRAY("+traceFixtureRepeatSQL('x', target-base)+") WHERE span_id=?", id)
		require.NoError(t, err)
		var stored int
		require.NoError(t, db.QueryRow(sizeSQL, id).Scan(&stored))
		require.Equal(t, target, stored)
	}
	params := nativeListParams{From: f.start.UnixMilli(), To: f.start.Add(time.Minute).UnixMilli(), SpaceID: "scope", User: "subject", AgentProduct: "Codex", TraceOutline: true}
	tree, err := store.getTraceDetail(ctx, org, root.traceID, params)
	require.NoError(t, err)
	require.Len(t, tree.Spans, 3)
	params.TraceOutline = false
	params.TraceID = root.traceID
	for i, span := range tree.Spans {
		params.SpanIDs = []string{span["span_id"].(string)}
		batch, err := store.getSpanBatch(ctx, org, params)
		if i == 2 {
			require.Equal(t, "span_payload_limit", span["contentUnavailableReason"])
			require.ErrorIs(t, err, errTraceWindowPayloadBudget)
			continue
		}
		require.NotContains(t, span, "contentUnavailableReason")
		require.NoError(t, err)
		require.Len(t, batch.Spans, 1)
	}
}
