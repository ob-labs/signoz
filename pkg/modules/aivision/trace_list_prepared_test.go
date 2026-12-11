package aivision

import (
	"context"
	"encoding/json"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func validPreparedRequest() traceListPrepareRequest {
	return traceListPrepareRequest{SpaceID: "space", User: "owner", AgentProduct: "product", AgentUUID: "agent", From: 100, To: 200, ProjectionContext: strings.Repeat("a", 64), QuerySpec: map[string]any{"orderBy": "total_tokens.desc", "fields": "metadata"}}
}
func TestPreparedQueryIdentityBindsScopeAndPredicatesButRejectsPagination(t *testing.T) {
	p := validPreparedRequest()
	require.NoError(t, validateTraceListPrepare(p))
	id, err := traceListQueryID(p)
	require.NoError(t, err)
	other := validPreparedRequest()
	other.User = "another"
	otherID, _ := traceListQueryID(other)
	require.NotEqual(t, id, otherID)
	other = validPreparedRequest()
	other.QuerySpec["keyword"] = "private"
	otherID, _ = traceListQueryID(other)
	require.NotEqual(t, id, otherID)
	p.QuerySpec["page"] = 2
	require.Error(t, validateTraceListPrepare(p))
	p = validPreparedRequest()
	p.To = p.From + 32*24*60*60*1000
	require.Error(t, validateTraceListPrepare(p))
}
func validPreparedRow() traceListPreparedRow {
	return traceListPreparedRow{TraceID: "abc", SourceRevision: 1, Eligible: true, Matches: true, SortKey: "006162630000", Row: json.RawMessage(`{"trace_id":"abc","ioPreview":{"version":"native-trace-preview-v1","complete":true,"input":"preview","output":null,"inputTruncated":true,"outputTruncated":false,"rootObservationId":"a"}}`), Facets: map[string][]string{"env": {"prod"}, "scene": {}, "username": {}, "tags": {"tag"}}}
}
func TestPreparedPublicationRejectsFullBodiesAndUnboundedMetadata(t *testing.T) {
	require.NoError(t, validateTraceListPreparedRow(validPreparedRow()))
	for _, raw := range []string{`{"trace_id":"abc","spans":[]}`, `{"trace_id":"abc","attributes.gen_ai.input.messages":"full body"}`, `{"trace_id":"another"}`} {
		p := validPreparedRow()
		p.Row = json.RawMessage(raw)
		require.Error(t, validateTraceListPreparedRow(p))
	}
	p := validPreparedRow()
	p.Row = json.RawMessage(`{"trace_id":"abc","name":"` + strings.Repeat("x", 65536) + `"}`)
	require.Error(t, validateTraceListPreparedRow(p))
	p = validPreparedRow()
	p.Eligible = false
	require.Error(t, validateTraceListPreparedRow(p))
	p = validPreparedRow()
	p.SortKey = "not-hex"
	require.Error(t, validateTraceListPreparedRow(p))
	p = validPreparedRow()
	p.Facets["tags"] = []string{"same", "same"}
	require.Error(t, validateTraceListPreparedRow(p))
}
func TestPreparedPageCannotReadAnotherOrganizationJob(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, false)
	mock.ExpectQuery("SELECT request_json,state,reason").WithArgs("other-org", "space", strings.Repeat("b", 64)).WillReturnRows(sqlmock.NewRows([]string{"request_json", "state", "reason", "failure_code", "generation", "total", "prepared", "bytes", "lease", "lease_until", "expires"}))
	mock.ExpectRollback()
	got, err := s.traceListPage(context.Background(), "other-org", "space", strings.Repeat("b", 64), 1, 20)
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("preparation_not_found"), got)
	require.NotContains(t, got.(map[string]any), "data")
	require.NoError(t, mock.ExpectationsWereMet())
}
func TestPreparedPublishExpiredLeaseDoesNotWriteAnyRows(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	raw, _ := json.Marshal(p)
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT request_json,state,reason").WithArgs("org", "space", strings.Repeat("b", 64)).WillReturnRows(sqlmock.NewRows([]string{"request_json", "state", "reason", "failure_code", "generation", "total", "prepared", "bytes", "lease", "lease_until", "expires"}).AddRow(string(raw), "preparing", "", 0, 1, 1, 0, 0, "token", time.Now().Unix()-1, time.Now().Unix()+900))
	mock.ExpectRollback()
	got, err := s.traceListPublish(context.Background(), "org", traceListPublishRequest{SpaceID: "space", QueryID: strings.Repeat("b", 64), LeaseToken: "token", MaintenanceGeneration: 1, Rows: []traceListPreparedRow{validPreparedRow()}})
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("preparation_lease_expired"), got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func preparedJobRows(p traceListPrepareRequest, state string, total, prepared int, bytes int64, expires int64) *sqlmock.Rows {
	raw, _ := json.Marshal(p)
	return sqlmock.NewRows([]string{"request_json", "state", "reason", "failure_code", "generation", "total", "prepared", "bytes", "lease", "lease_until", "expires"}).AddRow(string(raw), state, "", 0, 1, total, prepared, bytes, "token", time.Now().Unix()+120, expires)
}
func TestPreparedPageRevokesCompletedResultOnCandidateOrRevisionChange(t *testing.T) {
	for _, scenario := range []string{"new-candidate", "revised-source"} {
		t.Run(scenario, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, false)
			mock.ExpectQuery("SELECT request_json,state,reason").WithArgs("org", "space", strings.Repeat("b", 64)).WillReturnRows(preparedJobRows(validPreparedRequest(), "ready", 1, 1, 200, time.Now().Unix()+900))
			count := 1
			if scenario == "new-candidate" {
				count = 2
			}
			mock.ExpectQuery("SELECT COUNT\\(\\*\\) FROM `test_trace_sources`").WithArgs("org", "space", int64(200000000), int64(100000000), "owner", "product").WillReturnRows(sqlmock.NewRows([]string{"total"}).AddRow(count))
			if scenario == "revised-source" {
				mock.ExpectQuery("SELECT COUNT\\(\\*\\) FROM `test_trace_list_rows`").WillReturnRows(sqlmock.NewRows([]string{"changed"}).AddRow(1))
			}
			mock.ExpectRollback()
			result, err := s.traceListPage(context.Background(), "org", "space", strings.Repeat("b", 64), 1, 20)
			require.NoError(t, err)
			response := result.(map[string]any)
			require.Equal(t, "preparing", response["state"])
			require.Equal(t, "source_revision_changed", response["reason"])
			require.NotContains(t, response, "data")
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
func TestPreparedPageExpiredJobIsTerminalWithoutReadingRows(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, false)
	mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(validPreparedRequest(), "preparing", 100, 20, 1000, time.Now().Unix()-1))
	mock.ExpectRollback()
	result, err := s.traceListPage(context.Background(), "org", "space", strings.Repeat("b", 64), 1, 20)
	require.NoError(t, err)
	response := result.(map[string]any)
	require.Equal(t, "failed", response["state"])
	require.Equal(t, 3036, response["failureCode"])
	require.NoError(t, mock.ExpectationsWereMet())
}
func TestPreparedPublishSourceRevisionChangedCannotPublish(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(validPreparedRequest(), "preparing", 1, 0, 0, time.Now().Unix()+900))
	mock.ExpectQuery("SELECT r.source_revision,r.prepared,s.source_revision").WithArgs("org", "space", strings.Repeat("b", 64), "abc").WillReturnRows(sqlmock.NewRows([]string{"revision", "prepared", "current"}).AddRow(1, false, 2))
	mock.ExpectRollback()
	result, err := s.traceListPublish(context.Background(), "org", traceListPublishRequest{SpaceID: "space", QueryID: strings.Repeat("b", 64), LeaseToken: "token", MaintenanceGeneration: 1, Rows: []traceListPreparedRow{validPreparedRow()}})
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_revision_changed"), result)
	require.NoError(t, mock.ExpectationsWereMet())
}
func TestPreparedPublishCacheLimitPersistsTerminalState(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(validPreparedRequest(), "preparing", 2, 1, 256<<20, time.Now().Unix()+900))
	mock.ExpectQuery("SELECT r.source_revision,r.prepared,s.source_revision").WillReturnRows(sqlmock.NewRows([]string{"revision", "prepared", "current"}).AddRow(1, false, 1))
	mock.ExpectExec("UPDATE `test_trace_list_jobs` SET state").WithArgs("failed", "preparation_cache_limit", 3036, 1, int64(256<<20), sqlmock.AnyArg(), sqlmock.AnyArg(), "org", "space", strings.Repeat("b", 64)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	result, err := s.traceListPublish(context.Background(), "org", traceListPublishRequest{SpaceID: "space", QueryID: strings.Repeat("b", 64), LeaseToken: "token", MaintenanceGeneration: 1, Rows: []traceListPreparedRow{validPreparedRow()}})
	require.NoError(t, err)
	require.Equal(t, "failed", result.(map[string]any)["state"])
	require.Equal(t, 3036, result.(map[string]any)["failureCode"])
	require.NoError(t, mock.ExpectationsWereMet())
}
func TestPreparedPublishDuplicateCannotRenewIdleDeadline(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	expiry := time.Now().Unix() + 300
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(validPreparedRequest(), "preparing", 2, 1, 200, expiry))
	mock.ExpectQuery("SELECT r.source_revision,r.prepared,s.source_revision").WillReturnRows(sqlmock.NewRows([]string{"revision", "prepared", "current"}).AddRow(1, true, 1))
	mock.ExpectExec("UPDATE `test_trace_list_jobs` SET state").WithArgs("preparing", "", 0, 1, int64(200), expiry, sqlmock.AnyArg(), "org", "space", strings.Repeat("b", 64)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	result, err := s.traceListPublish(context.Background(), "org", traceListPublishRequest{SpaceID: "space", QueryID: strings.Repeat("b", 64), LeaseToken: "token", MaintenanceGeneration: 1, Rows: []traceListPreparedRow{validPreparedRow()}})
	require.NoError(t, err)
	require.Equal(t, true, result.(map[string]any)["published"])
	require.NoError(t, mock.ExpectationsWereMet())
}
func TestPreparedReuseRejectsLargeContentBeforeSelectingIt(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	p.QuerySpec["keyword"] = "needle"
	p.QuerySpec["searchType"] = "input"
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT OCTET_LENGTH").WithArgs("org", "space", "abc", int64(1), p.ProjectionContext, "owner", "product", int64(100000000), int64(200000000)).WillReturnRows(sqlmock.NewRows([]string{"size"}).AddRow(3 << 20))
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	row, _, _, err := s.traceListReusableProjection(context.Background(), tx, "org", p, map[string]any{"trace_id": "abc", "source_revision": int64(1)}, 16<<20)
	require.NoError(t, err)
	require.Nil(t, row)
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedBusinessSpaceOmitsPhysicalOwnerPredicate(t *testing.T) {
	p := validPreparedRequest()
	p.User = ""
	p.AgentProduct = ""
	require.NoError(t, validateTraceListPrepare(p))
	where, args := traceListCandidateWhere("org", p)
	require.NotContains(t, where, "s.user_id=")
	require.NotContains(t, where, "s.agent_product=")
	require.Equal(t, []any{"org", "space", int64(200000000), int64(100000000)}, args)
	p.AgentProduct = "product"
	where, args = traceListCandidateWhere("org", p)
	require.NotContains(t, where, "s.user_id=")
	require.Contains(t, where, "s.agent_product=")
	require.Equal(t, "product", args[len(args)-1])
}

func TestPreparedManifestRefreshRetainsUnchangedCompletedRows(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	j := traceListJob{Request: validPreparedRequest(), State: "failed", Reason: "old_source_failure", Generation: 1, Total: 3, Prepared: 3, Bytes: 600, Lease: "token", LeaseUntil: time.Now().Unix() + 120, Expires: time.Now().Unix() + 900}
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT COUNT\\(\\*\\) FROM `test_trace_sources`").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(3))
	mock.ExpectExec("DELETE r FROM `test_trace_list_rows` r LEFT JOIN `test_trace_sources` s.*source_revision<>r.source_revision").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT IGNORE INTO `test_trace_list_rows`").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT COUNT\\(\\*\\),COALESCE\\(SUM\\(prepared\\),0\\),COALESCE\\(SUM\\(encoded_bytes\\),0\\)").WillReturnRows(sqlmock.NewRows([]string{"total", "prepared", "bytes"}).AddRow(3, 2, 400))
	mock.ExpectExec("UPDATE `test_trace_list_jobs` SET state").WithArgs("preparing", "", 0, int64(1), 3, 2, int64(400), sqlmock.AnyArg(), "org", "space", strings.Repeat("b", 64)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	updated, err := s.refreshTraceListManifest(context.Background(), tx, "org", strings.Repeat("b", 64), j, 1, time.Now().Unix())
	require.NoError(t, err)
	require.Equal(t, 2, updated.Prepared)
	require.Equal(t, int64(400), updated.Bytes)
	require.Equal(t, "preparing", updated.State)
	require.Equal(t, "", updated.Reason)
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedTerminalFailureRequiresAndChecksCandidateRevision(t *testing.T) {
	var request traceListPublishRequest
	require.NoError(t, json.Unmarshal([]byte(`{"space_id":"space","query_id":"`+strings.Repeat("b", 64)+`","lease_token":"token","maintenance_generation":1,"rows":[],"failure":{"code":3035,"reason":"invalid_source"}}`), &request))
	_, err := (&oceanBaseStore{}).traceListPublish(context.Background(), "org", request)
	require.ErrorContains(t, err, "failure source")
	request.Failure.TraceID = "abc"
	request.Failure.SourceRevision = 1
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(validPreparedRequest(), "preparing", 1, 0, 0, time.Now().Unix()+900))
	mock.ExpectQuery("SELECT r.source_revision,s.source_revision").WithArgs("org", "space", request.QueryID, "abc").WillReturnRows(sqlmock.NewRows([]string{"manifest_revision", "current_revision"}).AddRow(2, 2))
	mock.ExpectRollback()
	response, err := s.traceListPublish(context.Background(), "org", request)
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_revision_changed"), response)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedNinthQueryEvictsCompletedCacheInsteadOfReportingBusy(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	id, _ := traceListQueryID(p)
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT complete FROM").WithArgs("org", "space").WillReturnRows(sqlmock.NewRows([]string{"complete"}).AddRow(true))
	mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(sqlmock.NewRows([]string{"request_json", "state", "reason", "failure_code", "generation", "total", "prepared", "bytes", "lease", "lease_until", "expires"}))
	mock.ExpectExec("DELETE r FROM `test_trace_list_rows` r JOIN").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DELETE FROM `test_trace_list_jobs` WHERE").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SELECT COUNT\\(\\*\\) FROM `test_trace_list_jobs`").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(8))
	mock.ExpectQuery("SELECT query_id FROM .*state<>'preparing' OR expires_at<=").WithArgs("org", "space", sqlmock.AnyArg()).WillReturnRows(sqlmock.NewRows([]string{"query_id"}).AddRow(strings.Repeat("c", 64)))
	mock.ExpectExec("DELETE FROM `test_trace_list_rows` WHERE").WithArgs("org", "space", strings.Repeat("c", 64)).WillReturnResult(sqlmock.NewResult(0, 20))
	mock.ExpectExec("DELETE FROM `test_trace_list_jobs` WHERE").WithArgs("org", "space", strings.Repeat("c", 64)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT COUNT\\(\\*\\) FROM `test_trace_sources`").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
	mock.ExpectExec("INSERT INTO `test_trace_list_jobs`").WithArgs("org", "space", id, p.ProjectionContext, sqlmock.AnyArg(), "ready", "", 0, int64(1), 0, sqlmock.AnyArg(), sqlmock.AnyArg()).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	result, err := s.traceListPrepare(context.Background(), "org", p)
	require.NoError(t, err)
	require.Equal(t, "ready", result.(map[string]any)["state"])
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedWholeSpaceQueryKeepsOptionalAgentScopeDistinct(t *testing.T) {
	scoped := validPreparedRequest()
	whole := validPreparedRequest()
	whole.AgentUUID = ""
	whole.User = ""
	require.NoError(t, validateTraceListPrepare(whole))
	scopedID, err := traceListQueryID(scoped)
	require.NoError(t, err)
	wholeID, err := traceListQueryID(whole)
	require.NoError(t, err)
	require.NotEqual(t, scopedID, wholeID)
	scope := traceListScope(whole)
	require.Equal(t, "", scope["agent_uuid"])
	require.Equal(t, "space", scope["space_id"])
	where, args := traceListCandidateWhere("org", whole)
	require.NotContains(t, where, "agent_uuid")
	require.NotContains(t, where, "s.user_id=")
	require.Equal(t, []any{"org", "space", int64(200000000), int64(100000000), "product"}, args)
	whole.AgentUUID = strings.Repeat("a", 256)
	require.Error(t, validateTraceListPrepare(whole))
	whole.AgentUUID = ""
	whole.SpaceID = ""
	require.Error(t, validateTraceListPrepare(whole))
}

func TestPreparedRoutesKeepInvalidInputHTTPClassification(t *testing.T) {
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "list-prepare", `{"space_id":"","from":100,"to":200,"query_spec":{}}`},
		{http.MethodGet, "list-page?space_id=space&query_id=invalid", ``},
		{http.MethodGet, "list-work?space_id=space&projection_context=invalid&worker_id=worker", ``},
		{http.MethodPost, "list-publish", `{"space_id":"space","query_id":"` + strings.Repeat("b", 64) + `","lease_token":"token","maintenance_generation":1,"rows":[],"failure":{"code":3035,"reason":"invalid_source"}}`},
	} {
		t.Run(tc.path, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			h := &handler{backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}, cfg: config{Enabled: true, QueryTimeout: time.Second}}
			request := httptest.NewRequest(tc.method, "/api/v1/ai-vision/traces/read-model/"+tc.path, strings.NewReader(tc.body))
			request = request.WithContext(authtypes.NewContextWithClaims(request.Context(), authtypes.Claims{OrgID: valuer.GenerateUUID().StringValue()}))
			response := httptest.NewRecorder()
			h.ReadModel(response, request)
			require.Equal(t, http.StatusBadRequest, response.Code)
			require.Contains(t, response.Body.String(), "invalid")
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPreparedContentClassificationUsesPredicateFields(t *testing.T) {
	for _, tc := range []struct {
		name, spec string
		content    bool
	}{
		{"input Tokens", `{"filters":[{"field":"input_tokens","op":">=","value":1}]}`, false},
		{"output Tokens", `{"filters":[{"field":"attributes.gen_ai.usage.output_tokens","op":">=","value":1}]}`, false},
		{"name value resembles content", `{"filters":[{"field":"name","op":"LIKE","value":"result input output arguments"}]}`, false},
		{"Trace ID search", `{"keyword":"input","searchType":"traceId"}`, false},
		{"default Trace ID search", `{"keyword":"result"}`, false},
		{"any observation metadata", `{"filters":[{"field":"attributes.gen_ai.request.model","op":"=","value":"input-model"}]}`, false},
		{"input search", `{"keyword":"needle","searchType":"input"}`, true},
		{"output search", `{"keyword":"needle","searchType":"output"}`, true},
		{"input search alias", `{"keyword":"needle","search_type":"input"}`, true},
		{"input keyword", `{"input_keyword":"needle"}`, true},
		{"empty keyword", `{"keyword":"","searchType":"input"}`, false},
		{"input field", `{"filters":[{"field":"attributes.gen_ai.input.messages","op":"LIKE","value":"needle"}]}`, true},
		{"output field", `{"filters":[{"field":"attributes.gen_ai.output.messages","op":"LIKE","value":"needle"}]}`, true},
		{"preview field", `{"filters":[{"field":"ioPreview","op":"IS_NOT_NULL"}]}`, true},
		{"tool arguments", `{"filters":[{"field":"attributes.gen_ai.tool.call.arguments","op":"LIKE","value":"needle"}]}`, true},
		{"tool result", `{"filters":[{"field":"attributes.gen_ai.tool.call.result","op":"LIKE","value":"needle"}]}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var spec map[string]any
			require.NoError(t, json.Unmarshal([]byte(tc.spec), &spec))
			require.Equal(t, tc.content, traceListQueryNeedsContent(spec))
		})
	}
}

func TestPreparedMetadataFilterReusesProjectionWithoutCompleteContent(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	require.NoError(t, json.Unmarshal([]byte(`{"filters":[{"field":"input_tokens","op":">=","value":1}]}`), &p.QuerySpec))
	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT OCTET_LENGTH\(p.metadata_json_v1\)`).
		WillReturnRows(sqlmock.NewRows([]string{"size"}).AddRow(512))
	mock.ExpectQuery(`SELECT p.metadata_json_v1,p.preview_json`).
		WillReturnRows(sqlmock.NewRows([]string{"row", "preview"}).AddRow(
			`{"trace_id":"abc","input_tokens":7,"_contentComplete":false}`,
			`{"version":"native-trace-preview-v1","complete":true,"input":"preview","output":null,"inputTruncated":true,"outputTruncated":false,"rootObservationId":"root"}`))
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	row, content, size, err := s.traceListReusableProjection(context.Background(), tx, "org", p,
		map[string]any{"trace_id": "abc", "source_revision": int64(1)}, 16<<20)
	require.NoError(t, err)
	require.False(t, content)
	require.NotNil(t, row)
	require.Equal(t, "7", row["input_tokens"].(json.Number).String())
	require.Equal(t, int64(1), row["sourceRevision"])
	require.NotContains(t, row, "attributes.gen_ai.input.messages")
	require.Positive(t, size)
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}
