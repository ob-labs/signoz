package aivision

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/require"
)

func TestOceanBaseCodexModelTokenTimeseries(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set an isolated database DSN to run the Codex token query")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	prefix := "codex_token_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	store := &oceanBaseStore{cfg: config{TablePrefix: prefix}}
	table := store.logsTable()
	_, err = db.ExecContext(ctx, `CREATE TABLE `+table+` (
  org_id VARCHAR(32), space_id VARCHAR(32), user_id VARCHAR(32), agent_product VARCHAR(32),
  timestamp BIGINT UNSIGNED, log_id VARCHAR(64) PRIMARY KEY, trace_id VARCHAR(32) NOT NULL,
  span_id VARCHAR(16) NOT NULL, event_name VARCHAR(64), attributes LONGTEXT NOT NULL,
  `+ingest.LogQueryAttributesColumn+` LONGTEXT GENERATED ALWAYS AS (`+ingest.LogQueryAttributesExpression+`) STORED
)`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.ExecContext(ctx, "DROP TABLE "+table)
		require.NoError(t, err)
	})

	from := time.Date(2026, time.December, 10, 2, 0, 0, 0, time.UTC)
	step := time.Hour
	const request = "codex.api_request"
	const completion = "codex.sse_event"
	fixtures := []struct {
		offset                 time.Duration
		logID, traceID, spanID string
		event, attrs           string
	}{
		{0, "request", "trace-1", "span-1", request, `{"model":"fixture-model","input_token_count":1200,"output_token_count":150}`},
		{0, "companion", "trace-1", "span-1", completion, `{"event.kind":"response.completed","model":"fixture-model"}`},
		{time.Second, "both-request", "trace-2", "span-2", request, `{"model":"fixture-model","input_token_count":900,"output_token_count":105}`},
		{time.Second, "both-completion", "trace-2", "span-2", completion, `{"event.kind":"response.completed","model":"other-model","input_token_count":900,"output_token_count":105}`},
		{step, "legacy", "trace-3", "span-3", completion, `{"event.kind":"response.completed","model":"fixture-model","input_token_count":"600","output_token_count":60}`},
		{step, "legacy-same-time", "trace-3", "span-3", completion, `{"event.kind":"response.completed","model":"fixture-model","input_token_count":150,"output_token_count":15}`},
		{step + time.Nanosecond, "legacy-same-span", "trace-3", "span-3", completion, `{"event.kind":"response.completed","model":"fixture-model","input_token_count":200,"output_token_count":25}`},
		{step, "no-span", "trace-4", "", request, `{"model":"fixture-model","input_token_count":300,"output_token_count":35}`},
		{step, "another-no-span", "trace-4", "", request, `{"model":"fixture-model","input_token_count":100,"output_token_count":30}`},
		{step * 2, "ws-request", "trace-5", "span-5", "codex.websocket_request", `{"input_token_count":0,"output_token_count":null}`},
		{step * 2, "ws-completion", "trace-5", "span-5", completion, `{"event.kind":"response.completed","model":"fixture-model","input_token_count":999,"output_token_count":200}`},
		{step * 2, "standalone", "trace-6", "span-6", request, `{"model":"fixture-model","input_token_count":1750,"output_token_count":30}`},
		{0, "ignore-uncompleted", "trace-7", "span-7", completion, `{"event.kind":"response.delta","model":"fixture-model","input_token_count":9999,"output_token_count":9999}`},
	}
	insert := func(org, space, user, product string, offset time.Duration, logID, traceID, spanID, event, attrs string) {
		_, err := db.ExecContext(ctx, `INSERT INTO `+table+`
  (org_id, space_id, user_id, agent_product, timestamp, log_id, trace_id, span_id, event_name, attributes)
  VALUES (?,?,?,?,?,?,?,?,?,?)`,
			org, space, user, product, from.Add(offset).UnixNano(), logID, traceID, spanID, event, attrs)
		require.NoError(t, err)
	}
	for _, fixture := range fixtures {
		insert("org", "space", "owner", "Codex", fixture.offset, fixture.logID, fixture.traceID, fixture.spanID, fixture.event, fixture.attrs)
	}
	const outsideUsage = `{"model":"fixture-model","input_token_count":9999,"output_token_count":9999}`
	insert("other-org", "space", "owner", "Codex", 0, "other-org", "trace-1", "span-1", request, outsideUsage)
	insert("org", "other-space", "owner", "Codex", 0, "other-space", "trace-1", "span-1", request, outsideUsage)
	insert("org", "space", "other-user", "Codex", 0, "other-user", "trace-1", "span-1", request, outsideUsage)
	insert("org", "space", "owner", "other-agent", 0, "other-agent", "trace-1", "span-1", request, outsideUsage)
	insert("org", "space", "owner", "Codex", step*3, "at-end", "trace-8", "span-8", request, outsideUsage)
	const requestUsage = `{"model":"fixture-model","input_token_count":100,"output_token_count":10}`
	const completionUsage = `{"event.kind":"response.completed","model":"fixture-model","input_token_count":180,"output_token_count":25}`
	insert("org", "space", "user-a", "Codex", 0, "user-a", "user-trace", "span", request, requestUsage)
	insert("org", "space", "user-b", "Codex", 0, "user-b", "user-trace", "span", completion, completionUsage)
	insert("org", "space", "owner", "product-a", 0, "product-a", "product-trace", "span", request, requestUsage)
	insert("org", "space", "owner", "product-b", 0, "product-b", "product-trace", "span", completion, completionUsage)

	query := dashboardRequest{
		QueryKey: "codex.models.token_timeseries", SpaceID: "space", User: "owner", AgentProduct: "Codex",
		From: from.UnixMilli(), To: from.Add(3 * step).UnixMilli(), Params: map[string]any{"step_ms": step.Milliseconds()},
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	check := func(t *testing.T, query dashboardRequest, want [][2]float64) {
		t.Helper()
		where, args, err := dashboardWhere("org", query)
		require.NoError(t, err)
		statement, handled, err := buildCodexDashboardStatement(store, query, where, args)
		require.NoError(t, err)
		require.True(t, handled)
		rows, err := scanReadModelRows(ctx, tx, statement.SQL, statement.Args...)
		require.NoError(t, err)
		require.Len(t, rows, len(want))
		for i, row := range rows {
			stamp, err := asInt64(row["time"])
			require.NoError(t, err)
			require.Equal(t, from.Add(time.Duration(i)*step).UnixMilli(), stamp)
			require.Equal(t, "fixture-model", row["model"])
			for j, key := range []string{"input_tokens", "output_tokens"} {
				tokens, err := asFloat64(row[key])
				require.NoError(t, err)
				require.Equal(t, want[i][j], tokens, "bucket %d, %s", i, key)
			}
		}
	}
	t.Run("scoped", func(t *testing.T) {
		check(t, query, [][2]float64{{2100, 255}, {1350, 165}, {1750, 230}})
	})
	t.Run("space-wide", func(t *testing.T) {
		query.User, query.AgentProduct = "", ""
		// Include the two 9999-token events and both independent cross-scope pairs.
		check(t, query, [][2]float64{{2100 + 2*9999 + 2*(100+180), 255 + 2*9999 + 2*(10+25)}, {1350, 165}, {1750, 230}})
	})
	require.NoError(t, tx.Commit())
}
