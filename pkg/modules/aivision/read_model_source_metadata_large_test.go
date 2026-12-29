package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func TestMetadataSnapshotOverSpanCountDoesNotLoadData(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	expectSourcePageFence(mock, 4, 7, true)
	mock.ExpectQuery("SELECT COUNT.*SUM.*OCTET_LENGTH.*MAX.*OCTET_LENGTH").
		WithArgs("org", "org", "space", "space", "abc", "abc").
		WillReturnRows(sqlmock.NewRows([]string{"count", "bytes", "max"}).AddRow(100001, 7000*100001, 7000))
	mock.ExpectRollback()
	result, err := store.traceSourceSnapshot(context.Background(), "org", "space", "abc", true)
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_metadata_payload_limit"), result)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMetadataSnapshotLargeInputGuards(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		attributes, payload, retained int
		compact, spans                int
		reason                        string
	}{
		{"attributes", sourcePageTraceByteLimit + 1, 100, 7010, 0, 0, "source_metadata_payload_limit"},
		{"payload", 100, sourcePageTraceByteLimit + 1, 7010, 0, 0, "source_metadata_payload_limit"},
		{"events", 66 << 20, 66 << 20, projectionBatchPayloadLimit + 1, 0, 0, "source_metadata_payload_limit"},
		{"tool_evidence", 66 << 20, 66 << 20, 7010, traceSpanSourceByteLimit + 1, 1, "source_metadata_payload_limit"},
		{"inconsistent_count", 66 << 20, 66 << 20, 7010, 8000, 2, "source_snapshot_incomplete"},
		{"metadata_only", 66 << 20, 66 << 20, 7010, 8000, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			expectSourcePageFence(mock, 4, 7, true)
			raw := tc.attributes + tc.payload + tc.retained
			mock.ExpectQuery("SELECT COUNT.*SUM.*OCTET_LENGTH.*MAX.*OCTET_LENGTH").
				WithArgs("org", "org", "space", "space", "abc", "abc").
				WillReturnRows(sqlmock.NewRows([]string{"count", "bytes", "max"}).AddRow(1, raw, raw))
			mock.ExpectQuery("SELECT COALESCE.*MAX.*OCTET_LENGTH.*attributes.*MAX.*OCTET_LENGTH.*payload.*SUM.*events.*BINARY trace_id").
				WithArgs("org", "org", "space", "space", "abc", "abc").
				WillReturnRows(sqlmock.NewRows([]string{"attributes", "payload", "retained"}).AddRow(tc.attributes, tc.payload, tc.retained))
			if tc.compact != 0 {
				mock.ExpectQuery("SELECT COUNT.*SUM.*JSON_REMOVE.*MAX.*BINARY trace_id").
					WithArgs("org", "org", "space", "space", "abc", "abc").
					WillReturnRows(sqlmock.NewRows([]string{"count", "bytes", "max"}).AddRow(tc.spans, tc.compact, tc.compact))
			}
			if tc.reason == "" {
				mock.ExpectQuery("SELECT trace_id,.*JSON_REMOVE.* AS attributes,.*JSON_REMOVE.* AS payload.*BINARY trace_id.*ORDER BY").
					WithArgs("org", "org", "space", "space", "abc", "abc").
					WillReturnRows(sqlmock.NewRows([]string{"trace_id", "span_id", "attributes", "payload", "resource_attributes", "status_code"}).
						AddRow("abc", "001", `{"gen_ai.usage.input_tokens":42}`, `{"attributes":{"langfuse.trace.name":"historical"}}`, `{"aivision.agent.id":"agent"}`, 0))
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			result, err := store.traceSourceSnapshot(context.Background(), "org", "space", "abc", true)
			require.NoError(t, err)
			if tc.reason != "" {
				require.Equal(t, readModelUnsupported(tc.reason), result)
			} else {
				snapshot := result.(map[string]any)
				require.Equal(t, true, snapshot["supported"])
				require.EqualValues(t, 4, snapshot["source_revision"])
				require.EqualValues(t, 7, snapshot["maintenance_generation"])
				require.Equal(t, true, snapshot["body_unavailable"])
				require.Equal(t, "owner", snapshot["source_user_id"])
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// Use only newly named tables in an explicitly configured test database.
// The test never changes server settings and never fetches raw bodies.
func TestOceanBaseMetadataOverRawBudget(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set SIGNOZ_TEST_OCEANBASE_DSN for isolated real SQL validation")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	prefix := "rm_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	org := valuer.GenerateUUID().StringValue()
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "isolated-test-key"}, slog.New(slog.NewTextHandler(io.Discard, nil))))
	defer func() {
		for _, suffix := range []string{
			"trace_list_jobs", "trace_list_rows", "traces", "logs", "metric_samples", "trace_sources",
			"trace_projections", "trace_projection_coverage", "projection_maintenance",
			"trace_delete_agents", "trace_delete_commands", "trace_delete_evidence", "trace_delete_evidence_media",
			"trace_delete_markers", "trace_delete_ownership", "trace_delete_writers",
			"trace_media", "trace_media_original", "trace_media_quota",
		} {
			_, err := db.Exec("DROP TABLE IF EXISTS " + prefix + "_" + suffix)
			require.NoError(t, err)
		}
	}()
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	fixture := tracePageIntegrationFixture{db: db, table: store.tracesTable(), org: org, start: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)}
	for _, tc := range []struct {
		name         string
		count, width int
	}{
		{"single", 1, 66 << 20},
		{"many", 8, 9 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, _ := fixture.pair(tc.name, 10)
			other, _ := fixture.pair(tc.name, 11)
			batch := []tracePageIntegrationSpan{other, root}
			for i := 1; i < tc.count; i++ {
				child := root
				child.spanID = fmt.Sprintf("%016x", 100+i)
				child.parent = root.spanID
				batch = append(batch, child)
			}
			fixture.insert(t, batch)
			// Build the JSON arrays inside OB. Each REPEAT result stays below
			// the default 16 MiB packet, even for the 66 MiB columns.
			chunk := fmt.Sprintf("REPEAT('x',%d)", tc.width/6)
			body := "JSON_ARRAY(" + strings.Repeat(chunk+",", 5) + chunk + ")"
			_, err := db.Exec("UPDATE "+store.tracesTable()+
				" SET attributes=JSON_OBJECT('gen_ai.operation.name','chat','gen_ai.usage.input_tokens',42,'gen_ai.output.messages',"+body+"),"+
				"payload=JSON_OBJECT('attributes',JSON_OBJECT('langfuse.trace.name','legacy','gen_ai.output.messages',"+body+"))"+
				" WHERE org_id=? AND space_id=? AND trace_id=?", org, tc.name, root.traceID)
			require.NoError(t, err)
			enrolled, err := store.backfillTraceSources(ctx, org, tc.name, 10)
			require.NoError(t, err)
			require.Equal(t, true, enrolled.(map[string]any)["complete"])
			raw, err := store.traceSourcePage(ctx, org, tc.name, root.traceID, "")
			require.NoError(t, err)
			require.Equal(t, readModelUnsupported("source_trace_payload_limit"), raw)
			start := time.Now()
			value, err := store.traceSourceSnapshot(ctx, org, tc.name, root.traceID, true)
			require.NoError(t, err)
			snapshot := value.(map[string]any)
			require.Equal(t, true, snapshot["supported"], "%v", snapshot["reason"])
			require.EqualValues(t, tc.count, snapshot["span_count"])
			require.Equal(t, true, snapshot["body_unavailable"])
			wire, err := json.Marshal(snapshot)
			require.NoError(t, err)
			require.Less(t, len(wire), 1<<16)
			require.Contains(t, string(wire), `"gen_ai.usage.input_tokens":42`)
			require.Contains(t, string(wire), `"langfuse.trace.name":"legacy"`)
			require.NotContains(t, string(wire), "gen_ai.output.messages")
			t.Logf("stripped %d MiB from %d spans in %v, response %d bytes", 2*tc.width*tc.count>>20, tc.count, time.Since(start), len(wire))
			normal, err := store.traceSourceSnapshot(ctx, org, tc.name, other.traceID, false)
			require.NoError(t, err)
			require.Equal(t, true, normal.(map[string]any)["supported"])
			require.NotContains(t, normal, "body_unavailable")
		})
	}
}
