package aivision

import (
	"reflect"
	"strings"
	"testing"
)

func TestDashboardWhereIncludesSpaceBoundary(t *testing.T) {
	request := dashboardRequest{
		From:         1_700_000_000_000,
		To:           1_700_003_600_000,
		SpaceID:      "space-7",
		User:         "user-9",
		AgentProduct: "Codex",
	}
	where, args, err := dashboardWhere("org-3", request)
	if err != nil {
		t.Fatal(err)
	}
	wantWhere := "org_id = ? AND timestamp >= ? AND timestamp < ? AND space_id = ? AND user_id = ? AND agent_product = ?"
	if where != wantWhere {
		t.Fatalf("where = %q, want %q", where, wantWhere)
	}
	wantArgs := []any{"org-3", int64(1_700_000_000_000_000_000), int64(1_700_003_600_000_000_000), "space-7", "user-9", "Codex"}
	if !reflect.DeepEqual(args, wantArgs) {
		t.Fatalf("args = %#v, want %#v", args, wantArgs)
	}
}

func TestDashboardWhereRejectsOversizedSpaceID(t *testing.T) {
	_, _, err := dashboardWhere("default", dashboardRequest{SpaceID: strings.Repeat("x", 256)})
	if err == nil || !strings.Contains(err.Error(), "space_id") {
		t.Fatalf("error = %v, want invalid space_id", err)
	}
}

func TestDashboardWhereRejectsMissingSpaceID(t *testing.T) {
	_, _, err := dashboardWhere("default", dashboardRequest{})
	if err == nil || !strings.Contains(err.Error(), "space_id") {
		t.Fatalf("error = %v, want invalid space_id", err)
	}
}

func TestCodexDashboardStatementsMatchFrontendContracts(t *testing.T) {
	store := &oceanBaseStore{cfg: config{TablePrefix: "verify", MaxLimit: 75}}
	request := dashboardRequest{
		From:    1_700_000_000_000,
		To:      1_700_003_600_000,
		SpaceID: "space-7",
		Params:  map[string]any{"step_ms": 60_000},
	}
	where, args, err := dashboardWhere("org-3", request)
	if err != nil {
		t.Fatal(err)
	}

	contracts := map[string][]string{
		"codex.tokens.summary":            {"input_tokens", "output_tokens", "cache_read_tokens", "cache_creation_tokens", "active_time_ms", "request_count"},
		"codex.sessions.summary":          {"total_sessions", "total_events"},
		"codex.sessions.list":             {"session_id", "logs", "start_time", "end_time", "app_version", "terminal_type", "service_name"},
		"codex.sessions.timeseries":       {"time", "session_count"},
		"codex.events.timeseries":         {"time", "event_name", "count"},
		"codex.user_prompt.detail":        {"time", "session_id", "prompt", "cost_ms", "prompt_length", "app_version", "terminal_type"},
		"codex.models.summary":            {"model", "request_count", "input_tokens", "output_tokens", "avg_duration_ms"},
		"codex.models.timeseries":         {"time", "event_name", "count"},
		"codex.api.errors":                {"total_requests", "error_requests", "server_errors"},
		"codex.models.latency_timeseries": {"time", "model", "value"},
		"codex.models.token_timeseries":   {"time", "model", "input_tokens", "output_tokens"},
		"codex.models.api_detail":         {"time", "session_id", "model", "cost_ms", "endpoint", "status_code", "app_version", "terminal_type"},
		"codex.tools.summary":             {"tool_name", "invocation_count", "avg_duration_ms", "avg_result_size"},
		"codex.tools.timeseries":          {"time", "tool_name", "count"},
		"codex.tools.decision_timeseries": {"time", "decision", "count"},
		"codex.tools.detail":              {"time", "session_id", "tool", "cost_ms", "app_version", "terminal_type"},
		"codex.team.summary":              {"total_users", "total_tokens", "total_sessions", "request_count"},
		"codex.team.member_ranking":       {"username", "total_tokens", "total_sessions", "request_count"},
		"codex.team.member_trend":         {"time", "active_users", "total_tokens"},
		"codex.team.member_trend.users":   {"time", "active_users", "total_tokens"},
		"codex.team.member_trend.tokens":  {"time", "active_users", "total_tokens"},
		"codex.team.model_distribution":   {"model", "total_tokens", "request_count"},
	}

	for queryKey, wantColumns := range contracts {
		t.Run(queryKey, func(t *testing.T) {
			request.QueryKey = queryKey
			statement, handled, err := buildCodexDashboardStatement(store, request, where, args)
			if err != nil {
				t.Fatal(err)
			}
			if !handled {
				t.Fatal("query key was not handled")
			}
			if !strings.Contains(statement.SQL, "FROM `verify_logs`") {
				t.Fatalf("query does not use the configured logs table: %s", statement.SQL)
			}
			if !strings.Contains(statement.SQL, "space_id = ?") {
				t.Fatalf("query lost the common space boundary: %s", statement.SQL)
			}
			if !containsArgument(statement.Args, "space-7") {
				t.Fatalf("args lost space id: %#v", statement.Args)
			}
			gotColumns := make([]string, 0, len(statement.Columns))
			for _, column := range statement.Columns {
				gotColumns = append(gotColumns, column.Key)
			}
			if !reflect.DeepEqual(gotColumns, wantColumns) {
				t.Fatalf("columns = %#v, want %#v", gotColumns, wantColumns)
			}
		})
	}
}

func TestCodexDashboardStatementRejectsUnknownKey(t *testing.T) {
	store := &oceanBaseStore{cfg: config{TablePrefix: "verify", MaxLimit: 100}}
	statement, handled, err := buildCodexDashboardStatement(store, dashboardRequest{QueryKey: "codex.unknown"}, "org_id = ?", []any{"default"})
	if err != nil {
		t.Fatal(err)
	}
	if handled || statement.SQL != "" {
		t.Fatalf("unknown key unexpectedly handled: %#v", statement)
	}
}

func TestCodexDashboardListLimitIsBounded(t *testing.T) {
	store := &oceanBaseStore{cfg: config{TablePrefix: "verify", MaxLimit: 25}}
	request := dashboardRequest{QueryKey: "codex.models.api_detail", Params: map[string]any{"limit": 9999}}
	statement, handled, err := buildCodexDashboardStatement(store, request, "org_id = ?", []any{"default"})
	if err != nil || !handled {
		t.Fatalf("handled=%v err=%v", handled, err)
	}
	if got := statement.Args[len(statement.Args)-1]; got != 25 {
		t.Fatalf("limit = %#v, want 25", got)
	}
}

func TestCodexDashboardPreservesMissingValues(t *testing.T) {
	store := &oceanBaseStore{cfg: config{TablePrefix: "verify", MaxLimit: 100}}
	for _, tc := range []struct {
		key    string
		need   []string
		reject []string
	}{
		{
			key:    "codex.models.api_detail",
			need:   []string{pilotRequestStatusSQL("`verify_logs`") + ` AS status_code`},
			reject: []string{`COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(query_attributes_v1, '$."http.response.status_code"')), ''), '') AS status_code`},
		},
		{
			key:    "codex.tools.summary",
			need:   []string{`AVG(CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(query_attributes_v1, '$."tool_result_size_bytes"')), '') AS DECIMAL(38,9))) AS avg_result_size`},
			reject: []string{`COALESCE(AVG(CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(query_attributes_v1, '$."tool_result_size_bytes"')), '') AS DECIMAL(38,9))), 0) AS avg_result_size`},
		},
	} {
		t.Run(tc.key, func(t *testing.T) {
			statement, handled, err := buildCodexDashboardStatement(store, dashboardRequest{QueryKey: tc.key}, "org_id = ?", []any{"default"})
			if err != nil || !handled {
				t.Fatalf("handled=%v err=%v", handled, err)
			}
			for _, want := range tc.need {
				if !strings.Contains(statement.SQL, want) {
					t.Fatalf("SQL missing %q: %s", want, statement.SQL)
				}
			}
			for _, reject := range tc.reject {
				if strings.Contains(statement.SQL, reject) {
					t.Fatalf("SQL unexpectedly contains %q: %s", reject, statement.SQL)
				}
			}
		})
	}
	eventStream := codexEventStreamSQL("verify_logs", "event", "org_id = ?")
	for _, want := range []string{
		`CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(query_attributes_v1, '$."input_token_count"')), '') AS DECIMAL(38,9)) AS input_tokens`,
		`CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(query_attributes_v1, '$."cached_token_count"')), '') AS DECIMAL(38,9)) AS cache_read_tokens`,
		`CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(query_attributes_v1, '$."output_token_count"')), '') AS DECIMAL(38,9)) AS output_tokens`,
	} {
		if !strings.Contains(eventStream, want) {
			t.Fatalf("event stream SQL missing %q: %s", want, eventStream)
		}
	}
	for _, reject := range []string{
		`COALESCE(CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(query_attributes_v1, '$."input_token_count"')), '') AS DECIMAL(38,9)), 0) AS input_tokens`,
		`COALESCE(CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(query_attributes_v1, '$."cached_token_count"')), '') AS DECIMAL(38,9)), 0) AS cache_read_tokens`,
		`COALESCE(CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(query_attributes_v1, '$."output_token_count"')), '') AS DECIMAL(38,9)), 0) AS output_tokens`,
	} {
		if strings.Contains(eventStream, reject) {
			t.Fatalf("event stream SQL unexpectedly coalesces missing tokens: %s", eventStream)
		}
	}
}

func TestCodexDashboardReconcilesSplitRequestStatus(t *testing.T) {
	store := &oceanBaseStore{cfg: config{TablePrefix: "verify", MaxLimit: 100}}
	status := pilotRequestStatusSQL("`verify_logs`")
	for _, key := range []string{"codex.models.api_detail", "codex.api.errors"} {
		t.Run(key, func(t *testing.T) {
			statement, handled, err := buildCodexDashboardStatement(store, dashboardRequest{QueryKey: key}, "org_id = ?", []any{"default"})
			if err != nil || !handled {
				t.Fatalf("handled=%v err=%v", handled, err)
			}
			if !strings.Contains(statement.SQL, status) {
				t.Fatalf("query does not reconcile split response status: %s", statement.SQL)
			}
			if !strings.Contains(status, pilotPairMatchSQL("`verify_logs`")) {
				t.Fatalf("status lookup does not share the unambiguous pair matcher: %s", status)
			}
			if !strings.Contains(status, `COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(`+"`verify_logs`"+`.query_attributes_v1, '$."http.response.status_code"')), '')`) {
				t.Fatalf("explicit request status must take precedence: %s", status)
			}
		})
	}
}

func TestCodexDashboardTokenSumsRemainNullable(t *testing.T) {
	statement, handled, err := buildCodexDashboardStatement(
		&oceanBaseStore{cfg: config{TablePrefix: "verify", MaxLimit: 100}},
		dashboardRequest{QueryKey: "codex.models.token_timeseries"},
		"org_id = ?",
		[]any{"default"},
	)
	if err != nil || !handled {
		t.Fatalf("handled=%v err=%v", handled, err)
	}
	for _, want := range []string{"SUM(input_tokens) AS input_tokens", "SUM(output_tokens) AS output_tokens"} {
		if !strings.Contains(statement.SQL, want) {
			t.Fatalf("SQL missing nullable aggregate %q: %s", want, statement.SQL)
		}
	}
	for _, reject := range []string{"COALESCE(SUM(input_tokens), 0)", "COALESCE(SUM(output_tokens), 0)"} {
		if strings.Contains(statement.SQL, reject) {
			t.Fatalf("SQL unexpectedly defaults missing usage to zero: %s", statement.SQL)
		}
	}
	sum := logTokenSumSQL("input_token_count")
	if !strings.Contains(sum, logOptionalNumberAttributeSQL("input_token_count")) || strings.Contains(sum, "COALESCE") {
		t.Fatalf("summary token sum must remain nullable: %s", sum)
	}
}

func containsArgument(args []any, want any) bool {
	for _, value := range args {
		if reflect.DeepEqual(value, want) {
			return true
		}
	}
	return false
}
