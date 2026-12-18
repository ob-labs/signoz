package aivision

import (
	"context"
	"database/sql"
	"os"
	"strconv"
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
  span_id VARCHAR(16) NOT NULL, session_id VARCHAR(64) NOT NULL DEFAULT '', event_name VARCHAR(64), attributes LONGTEXT NOT NULL,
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
	insertAt := func(base time.Time, org, space, user, product string, offset time.Duration, logID, traceID, spanID, event, attrs string) {
		_, err := db.ExecContext(ctx, `INSERT INTO `+table+`
  (org_id, space_id, user_id, agent_product, timestamp, log_id, trace_id, span_id, event_name, attributes)
  VALUES (?,?,?,?,?,?,?,?,?,?)`,
			org, space, user, product, base.Add(offset).UnixNano(), logID, traceID, spanID, event, attrs)
		require.NoError(t, err)
	}
	insert := func(org, space, user, product string, offset time.Duration, logID, traceID, spanID, event, attrs string) {
		insertAt(from, org, space, user, product, offset, logID, traceID, spanID, event, attrs)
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

	usageFrom := from.Add(10 * time.Hour)
	usageFixtures := []struct {
		name          string
		model         string
		requests      []string
		missing       bool
		wantInput     float64
		wantOutput    float64
		wantCacheRead float64
	}{
		{
			name:     "missing",
			model:    "missing-model",
			requests: []string{`{"model":"missing-model"}`, `{"model":"missing-model"}`},
			missing:  true,
		},
		{
			name:     "explicit-zero",
			model:    "zero-model",
			requests: []string{`{"model":"zero-model","input_token_count":0,"output_token_count":0,"cached_token_count":0}`, `{"model":"zero-model","input_token_count":0,"output_token_count":0,"cached_token_count":0}`},
		},
		{
			name:          "measured",
			model:         "measured-model",
			requests:      []string{`{"model":"measured-model","input_token_count":100,"output_token_count":30,"cached_token_count":0}`, `{"model":"measured-model","input_token_count":200,"output_token_count":50,"cached_token_count":0}`},
			wantInput:     300,
			wantOutput:    80,
			wantCacheRead: 0,
		},
	}
	for i, fixture := range usageFixtures {
		for j, attrs := range fixture.requests {
			logID := fixture.name + "-" + strconv.Itoa(j)
			insertAt(usageFrom, "org", "space", "owner", "Codex", time.Duration(i)*step,
				logID, logID+"-trace", "span-"+strconv.Itoa(j), request, attrs)
		}
	}
	for i, fixture := range usageFixtures {
		t.Run("summary-"+fixture.name, func(t *testing.T) {
			start := usageFrom.Add(time.Duration(i) * step)
			query := dashboardRequest{
				SpaceID: "space", User: "owner", AgentProduct: "Codex",
				From: start.UnixMilli(), To: start.Add(step).UnixMilli(),
			}
			where, args, err := dashboardWhere("org", query)
			require.NoError(t, err)
			rows, err := scanReadModelRows(ctx, tx, codexDashboardSummarySQL(table, where), args...)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			row := rows[0]
			requestCount, err := asInt64(row["request_count"])
			require.NoError(t, err)
			require.EqualValues(t, 2, requestCount)
			for key, want := range map[string]float64{
				"input_tokens": fixture.wantInput, "output_tokens": fixture.wantOutput, "cache_read_tokens": fixture.wantCacheRead,
			} {
				if fixture.missing {
					require.Nil(t, row[key], key)
					continue
				}
				got, err := asFloat64(row[key])
				require.NoError(t, err, key)
				require.Equal(t, want, got, key)
			}
		})
	}
	t.Run("model-token-series-missing-zero-measured", func(t *testing.T) {
		query := dashboardRequest{
			QueryKey: "codex.models.token_timeseries", SpaceID: "space", User: "owner", AgentProduct: "Codex",
			From: usageFrom.UnixMilli(), To: usageFrom.Add(3 * step).UnixMilli(),
			Params: map[string]any{"step_ms": step.Milliseconds()},
		}
		where, args, err := dashboardWhere("org", query)
		require.NoError(t, err)
		statement, handled, err := buildCodexDashboardStatement(store, query, where, args)
		require.NoError(t, err)
		require.True(t, handled)
		rows, err := scanReadModelRows(ctx, tx, statement.SQL, statement.Args...)
		require.NoError(t, err)
		require.Len(t, rows, len(usageFixtures))
		for i, fixture := range usageFixtures {
			row := rows[i]
			stamp, err := asInt64(row["time"])
			require.NoError(t, err)
			require.Equal(t, usageFrom.Add(time.Duration(i)*step).UnixMilli(), stamp)
			require.Equal(t, fixture.model, row["model"])
			for key, want := range map[string]float64{"input_tokens": fixture.wantInput, "output_tokens": fixture.wantOutput} {
				if fixture.missing {
					require.Nil(t, row[key], key)
					continue
				}
				got, err := asFloat64(row[key])
				require.NoError(t, err, key)
				require.Equal(t, want, got, key)
			}
		}
	})
	require.NoError(t, tx.Commit())
}

func TestOceanBaseCodexPilotRequestResponsePairing(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		t.Skip("set an isolated database DSN to run Codex request/response pairing")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	prefix := "codex_pair_" + strings.ReplaceAll(valuer.GenerateUUID().StringValue(), "-", "")[:12]
	store := &oceanBaseStore{cfg: config{TablePrefix: prefix, MaxLimit: 100}}
	table := store.logsTable()
	_, err = db.ExecContext(ctx, `CREATE TABLE `+table+` (
  org_id VARCHAR(32), space_id VARCHAR(32), user_id VARCHAR(32), agent_product VARCHAR(32),
  timestamp BIGINT UNSIGNED, log_id VARCHAR(64) PRIMARY KEY, trace_id VARCHAR(32) NOT NULL,
  span_id VARCHAR(16) NOT NULL, session_id VARCHAR(64) NOT NULL, event_name VARCHAR(64),
  resource_attributes LONGTEXT NOT NULL, attributes LONGTEXT NOT NULL,
  `+ingest.LogQueryAttributesColumn+` LONGTEXT GENERATED ALWAYS AS (`+ingest.LogQueryAttributesExpression+`) STORED
)`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.ExecContext(ctx, "DROP TABLE "+table)
		require.NoError(t, err)
	})

	base := time.Date(2026, time.December, 10, 12, 0, 0, 0, time.UTC)
	const step = time.Hour
	const instanceResource = `{"aivision.agent.id":"agent-instance"}`
	resourceWithAgent := func(agent string) string {
		return `{"aivision.agent.id":"agent-instance","gen_ai.agent.id":"` + agent + `"}`
	}
	insert := func(start time.Time, session, logID string, offset time.Duration, event, resource, attrs string) {
		_, err := db.ExecContext(ctx, `INSERT INTO `+table+`
  (org_id, space_id, user_id, agent_product, timestamp, log_id, trace_id, span_id, session_id, event_name, resource_attributes, attributes)
  VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
			"org", "space", "owner", "Codex", start.Add(offset).UnixNano(), logID, "trace-"+session, "span-1", session, event, resource, attrs)
		require.NoError(t, err)
	}
	type responseFixture struct {
		offset   time.Duration
		resource string
		attrs    string
	}
	cases := []struct {
		name          string
		resource      string
		request       string
		requests      []string
		responses     []responseFixture
		wantCost      *float64
		wantStatus    *string
		wantErrors    int64
		wantServerErr int64
	}{
		{
			name:      "legacy-split-503",
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			responses: []responseFixture{{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503,"error.type":"upstream"}`}},
			wantCost:  floatPtr(400), wantStatus: stringPtr("503"), wantErrors: 1, wantServerErr: 1,
		},
		{
			name:      "same-batch-explicit-status",
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","duration_ms":400,"http.response.status_code":503}`,
			responses: []responseFixture{{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":418}`}},
			wantCost:  floatPtr(400), wantStatus: stringPtr("503"), wantErrors: 1, wantServerErr: 1,
		},
		{
			name:      "explicit-request-status",
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":418}`,
			responses: []responseFixture{{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`}},
			wantCost:  floatPtr(400), wantStatus: stringPtr("418"), wantErrors: 1, wantServerErr: 0,
		},
		{
			name:      "explicit-request-200",
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":200}`,
			responses: []responseFixture{{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`}},
			wantCost:  floatPtr(400), wantStatus: stringPtr("200"), wantErrors: 0, wantServerErr: 0,
		},
		{
			name:      "legacy-agent-conflict",
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			responses: []responseFixture{{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-2","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`}},
		},
		{
			name:      "resource-split-503",
			resource:  resourceWithAgent("agent-1"),
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			responses: []responseFixture{{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`}},
			wantCost:  floatPtr(400), wantStatus: stringPtr("503"), wantErrors: 1, wantServerErr: 1,
		},
		{
			name:      "resource-agent-conflict",
			resource:  resourceWithAgent("agent-1"),
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			responses: []responseFixture{{400 * time.Millisecond, resourceWithAgent("agent-2"), `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`}},
		},
		{
			name:      "resource-beats-log-reject",
			resource:  resourceWithAgent("agent-1"),
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			responses: []responseFixture{{400 * time.Millisecond, resourceWithAgent("agent-2"), `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`}},
		},
		{
			name:      "resource-beats-log-match",
			resource:  resourceWithAgent("agent-1"),
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			responses: []responseFixture{{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-2","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`}},
			wantCost:  floatPtr(400), wantStatus: stringPtr("503"), wantErrors: 1, wantServerErr: 1,
		},
		{
			name:      "turn-conflict",
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			responses: []responseFixture{{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-2","model":"model-1","http.response.status_code":503}`}},
		},
		{
			name:      "request-id-conflict",
			request:   `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.request.id":"req-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			responses: []responseFixture{{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.request.id":"req-2","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`}},
		},
		{
			name:    "ambiguous-responses",
			request: `{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			responses: []responseFixture{
				{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`},
				{500 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":504}`},
			},
		},
		{
			name: "ambiguous-request-retries",
			requests: []string{
				`{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.request.id":"req-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
				`{"pilot.event.name":"llm.request","gen_ai.step.id":"step-1","gen_ai.request.id":"req-2","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1"}`,
			},
			responses: []responseFixture{
				{400 * time.Millisecond, "", `{"pilot.event.name":"llm.response","gen_ai.step.id":"step-1","gen_ai.agent.id":"agent-1","gen_ai.turn.id":"turn-1","model":"model-1","http.response.status_code":503}`},
			},
		},
	}
	for i, tc := range cases {
		start := base.Add(time.Duration(i) * step)
		resource := tc.resource
		if resource == "" {
			resource = instanceResource
		}
		requests := tc.requests
		if len(requests) == 0 {
			requests = []string{tc.request}
		}
		for j, request := range requests {
			insert(start, tc.name, tc.name+"-request-"+strconv.Itoa(j), 0, "codex.api_request", resource, request)
		}
		for j, response := range tc.responses {
			responseResource := response.resource
			if responseResource == "" {
				responseResource = resource
			}
			insert(start, tc.name, tc.name+"-response-"+strconv.Itoa(j), response.offset, "codex.sse_event", responseResource, response.attrs)
		}
	}

	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := base.Add(time.Duration(i) * step)
			check := func(queryKey string) []map[string]any {
				query := dashboardRequest{
					QueryKey: queryKey, SpaceID: "space", User: "owner", AgentProduct: "Codex",
					From: start.UnixMilli(), To: start.Add(step).UnixMilli(),
					Params: map[string]any{"limit": 10, "step_ms": step.Milliseconds()},
				}
				where, args, err := dashboardWhere("org", query)
				require.NoError(t, err)
				statement, handled, err := buildCodexDashboardStatement(store, query, where, args)
				require.NoError(t, err)
				require.True(t, handled)
				rows, err := scanReadModelRows(ctx, tx, statement.SQL, statement.Args...)
				require.NoError(t, err)
				return rows
			}

			details := check("codex.models.api_detail")
			wantRequests := len(tc.requests)
			if wantRequests == 0 {
				wantRequests = 1
			}
			require.Len(t, details, wantRequests)
			for _, detail := range details {
				require.Equal(t, tc.name, detail["session_id"])
				if tc.wantCost == nil {
					require.Nil(t, detail["cost_ms"])
				} else {
					cost, err := asFloat64(detail["cost_ms"])
					require.NoError(t, err)
					require.Equal(t, *tc.wantCost, cost)
				}
				if tc.wantStatus == nil {
					require.Nil(t, detail["status_code"])
				} else {
					require.Equal(t, *tc.wantStatus, optionalNativeText(detail["status_code"]))
				}
			}

			errorsRows := check("codex.api.errors")
			require.Len(t, errorsRows, 1)
			errorsRow := errorsRows[0]
			total, err := asInt64(errorsRow["total_requests"])
			require.NoError(t, err)
			require.EqualValues(t, wantRequests, total)
			errorCount, err := asInt64(errorsRow["error_requests"])
			require.NoError(t, err)
			require.Equal(t, tc.wantErrors, errorCount)
			serverErrors, err := asInt64(errorsRow["server_errors"])
			require.NoError(t, err)
			require.Equal(t, tc.wantServerErr, serverErrors)
		})
	}
}

func floatPtr(value float64) *float64 { return &value }

func stringPtr(value string) *string { return &value }
