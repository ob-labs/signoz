package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func TestOceanBaseSessionRecoveryCandidateScope(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set isolated real SQL DSN")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	prefix := "session_recovery_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	org := valuer.GenerateUUID().StringValue()
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-session-test"}, slog.New(slog.DiscardHandler)))
	t.Cleanup(func() {
		for _, suffix := range []string{"traces", "logs", "metric_samples", "trace_sources", "trace_projections", "trace_projection_coverage", "projection_maintenance"} {
			_, err := db.Exec("DROP TABLE IF EXISTS `" + prefix + "_" + suffix + "`")
			require.NoError(t, err)
		}
	})
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	start := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	fixture := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: start}
	root, child := fixture.pair("scope", 1)
	otherRoot, otherChild := fixture.pair("scope", 2)
	otherRoot.attributes["gen_ai.conversation.id"] = "another-canonical-session"
	otherChild.attributes["langfuse.session.id"] = " Target "
	upperRoot, upperChild := fixture.pair("scope", 3)
	upperChild.attributes["session.id"] = " TARGET "
	foreignRoot, foreignChild := fixture.pair("elsewhere", 4)
	foreignRoot.attributes["session.id"] = " Target "
	lateRoot, lateChild := fixture.pair("scope", 5)
	lateChild.start += int64(time.Minute)
	lateChild.end += int64(time.Minute)
	lateChild.attributes["session.id"] = " Target "
	wrappedRoot, wrappedChild := fixture.pair("scope", 6)
	fixture.insert(t, []tracePageIntegrationSpan{root, child, otherRoot, otherChild, upperRoot, upperChild, foreignRoot, foreignChild, lateRoot, lateChild, wrappedRoot, wrappedChild})
	_, err = db.Exec("UPDATE "+store.tracesTable()+" SET payload=? WHERE org_id=? AND space_id=? AND trace_id=? AND span_id=?",
		`{"attributes":{"gen_ai.conversation.id":" Target ","input.value":"完整正文"}}`, org, "scope", child.traceID, child.spanID)
	require.NoError(t, err)
	// Historical writers stored the entire payload as a JSON string.
	wrappedPayload := `{"attributes":{"langfuse.session.id":"Next"}}`
	encodedPayload, err := json.Marshal(wrappedPayload)
	require.NoError(t, err)
	_, err = db.Exec("UPDATE "+store.tracesTable()+" SET payload=? WHERE org_id=? AND space_id=? AND trace_id=? AND span_id=?",
		string(encodedPayload), org, "scope", wrappedChild.traceID, wrappedChild.spanID)
	require.NoError(t, err)
	var records []map[string]any
	params := nativeListParams{From: start.UnixMilli(), To: start.Add(time.Minute).UnixMilli(), SpaceID: "scope", User: "subject", AgentProduct: "Codex", AgentUUID: "agent", SessionIDs: []string{" Target ", "Next"}}
	err = store.streamSessionRecovery(context.Background(), org, params, func(line []byte) error {
		var row map[string]any
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		records = append(records, row)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, records, 4, "the wrapped historical payload must contribute a candidate Trace")
	require.Equal(t, root.traceID, records[0]["traceId"])
	require.Len(t, records[0]["spans"], 2, "an alias match must retain the root and all in-window siblings")
	require.Equal(t, otherRoot.traceID, records[1]["traceId"], "ultimate canonical membership is resolved on the whole Trace by the application")
	require.Len(t, records[1]["spans"], 2)
	require.Equal(t, wrappedRoot.traceID, records[2]["traceId"])
	wrappedSpans := records[2]["spans"].([]any)
	require.Len(t, wrappedSpans, 2)
	require.Equal(t, wrappedPayload, wrappedSpans[1].(map[string]any)["payload"])
	require.Equal(t, []any{" Target ", "Next"}, records[3]["sessionIds"])
	require.EqualValues(t, 3, records[3]["traceCount"])
	require.EqualValues(t, 6, records[3]["spanCount"])
}
