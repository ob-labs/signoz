package aivision

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/SigNoz/signoz/pkg/valuer"
	"github.com/stretchr/testify/require"
)

func validPreparedRequest() traceListPrepareRequest {
	return traceListPrepareRequest{SpaceID: "space", User: "owner", AgentProduct: "product", AgentUUID: "agent", From: 100, To: 200, ProjectionContext: strings.Repeat("a", 64), QuerySpec: map[string]any{"orderBy": "total_tokens.desc", "fields": "metadata"}}
}
func TestPreparedQueryIdentityBindsScopeAndPredicatesButRejectsPagination(t *testing.T) {
	p := validPreparedRequest()
	require.NoError(t, validateTraceListPrepare(p))
	id, err := traceListQueryID(p)
	require.NoError(t, err)
	// A previously prepared exclusion for a missing Agent identity cannot be
	// reused, even when the request and all source revisions are unchanged.
	require.NotEqual(t, "a26d8c5c1392dbb430754d60c6bcac1feb502f4f2bbd682610d10e8c5e6e8ab4", id)
	// scoped-agent-v2 reused display metadata without checking typed scope.
	require.NotEqual(t, "75566013276dc7102bfbe39209768d46ae6c176b664c9ca6d1015b7315ee1fe6", id)
	require.Equal(t, "native-trace-list-prepared-v1", traceListPreparedContract)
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

func TestPreparedCompactNonmatchAcceptsOnlyAnEligibilityEnvelope(t *testing.T) {
	row := traceListPreparedRow{TraceID: "abc", SourceRevision: 4, Eligible: true}
	require.NoError(t, validateTraceListPreparedRow(row))
	for _, change := range []func(*traceListPreparedRow){
		func(p *traceListPreparedRow) { p.TraceID = "" },
		func(p *traceListPreparedRow) { p.SourceRevision = 0 },
		func(p *traceListPreparedRow) { p.SortKey = "ab" },
		func(p *traceListPreparedRow) { p.Facets = map[string][]string{"tags": {"tag"}} },
		func(p *traceListPreparedRow) { p.Row = json.RawMessage(`{"trace_id":"abc"}`) },
		func(p *traceListPreparedRow) { p.Matches, p.SortKey = true, "ab" },
	} {
		invalid := row
		change(&invalid)
		require.Error(t, validateTraceListPreparedRow(invalid))
	}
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
	mock.ExpectQuery("SELECT r.trace_id,r.source_revision,r.prepared,s.source_revision").WithArgs("org", "space", strings.Repeat("b", 64), "abc").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "revision", "prepared", "current"}).AddRow("abc", 1, false, 2))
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
	mock.ExpectQuery("SELECT r.trace_id,r.source_revision,r.prepared,s.source_revision").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "revision", "prepared", "current"}).AddRow("abc", 1, false, 1))
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM .*trace_sources`).WillReturnRows(sqlmock.NewRows([]string{"total"}).AddRow(2))
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM .*trace_list_rows`).WillReturnRows(sqlmock.NewRows([]string{"changed"}).AddRow(0))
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
	mock.ExpectQuery("SELECT r.trace_id,r.source_revision,r.prepared,s.source_revision").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "revision", "prepared", "current"}).AddRow("abc", 1, true, 1))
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
	expectProjectionSummaryCapability(mock)
	mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", ingest.TraceProjectionRowKeysColumn).
		WillReturnRows(sqlmock.NewRows([]string{"kind", "extra", "expression"}))
	mock.ExpectQuery("SELECT p.trace_id,OCTET_LENGTH.*p.content_json_v1").WithArgs("org", "space", p.ProjectionContext, "owner", "product", int64(100000000), int64(200000000), "abc", int64(1)).WillReturnRows(sqlmock.NewRows([]string{"trace_id", "size"}).AddRow("abc", 3<<20))
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	rows := []map[string]any{{"trace_id": "abc", "source_revision": int64(1)}}
	require.NoError(t, s.traceListReuseProjections(context.Background(), tx, "org", p, rows, 16<<20))
	require.NotContains(t, rows[0], "projection")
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
	updated, err := s.refreshTraceListManifest(context.Background(), tx, "org", strings.Repeat("b", 64), j, 1, j.Expires)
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
		name, spec            string
		needsMoreThanMetadata bool
	}{
		{"input Tokens", `{"filters":[{"field":"input_tokens","op":">=","value":1}]}`, false},
		{"output Tokens", `{"filters":[{"field":"attributes.gen_ai.usage.output_tokens","op":">=","value":1}]}`, false},
		{"name value resembles content", `{"filters":[{"field":"name","op":"LIKE","value":"result input output arguments"}]}`, false},
		{"Trace ID search", `{"keyword":"input","searchType":"traceId"}`, false},
		{"default Trace ID search", `{"keyword":"result"}`, false},
		{"single span model", `{"filters":[{"field":"attributes.gen_ai.request.model","op":"=","value":"input-model"}]}`, false},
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
			full, _, _, raw := traceListProjectionFilters(spec, false)
			keyword, _ := traceListKeywordPredicate(spec)
			require.Equal(t, tc.needsMoreThanMetadata, full || raw || keyword != "")
		})
	}
}

const preparedProjectionScope = `"resource.attributes.aivision.agent.id":"agent","resource.attributes.aivision.space.id":"space",`

func TestPreparedReuseRequiresConsistentProjectionScope(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	p.QuerySpec["content_types"] = "mcp"
	p.QuerySpec["_allow_sensitive_media"] = false
	cases := []struct {
		agent, space       string
		rowAgent, rowSpace any
		reusable           bool
	}{
		{"agent", "space", "agent", "space", true},
		{"other", "space", "other", "space", true},
		{"other", "space", "agent", "space", false},
		{"agent", "space", "other", "space", false},
		{"agent", "space", nil, "space", false},
		{"agent", "space", 1, "space", false},
		{"", "space", "", "space", false},
		{"agent", "space", "agent", nil, false},
		{"agent", "space", "agent", "another", false},
		{"agent", "space ", "agent", "space ", false},
	}
	sizes := sqlmock.NewRows([]string{"trace_id", "size"})
	data := sqlmock.NewRows([]string{"trace_id", "agent_uuid", "space_id", "summary", "preview", "root_evidence", "mask", "sources"})
	var candidates []map[string]any
	const sources = `[{"topic":"mcp","spanId":"ab","spanStartNs":"1","sourceRevision":"7"},{"topic":"pdf","direction":"output","spanId":"cd","spanStartNs":"2","sourceRevision":"7"}]`
	for i, tc := range cases {
		id := strconv.Itoa(i + 1)
		row := map[string]any{"trace_id": id}
		if tc.rowAgent != nil {
			row["resource.attributes.aivision.agent.id"] = tc.rowAgent
		}
		if tc.rowSpace != nil {
			row["resource.attributes.aivision.space.id"] = tc.rowSpace
		}
		doc, err := json.Marshal(row)
		require.NoError(t, err)
		sizes.AddRow(id, 512)
		data.AddRow(id, tc.agent, tc.space, string(doc), "{}", nil, 1<<1|1<<7|1<<21, sources)
		candidates = append(candidates, map[string]any{"trace_id": id, "source_revision": int64(7)})
	}
	mock.ExpectBegin()
	expectProjectionSummaryCapability(mock)
	mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", ingest.TraceProjectionTopicsMaskColumn).
		WillReturnRows(sqlmock.NewRows([]string{"kind", "extra", "expression"}).AddRow("bigint", "STORED GENERATED", ingest.TraceProjectionTopicsMaskExpression))
	mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", ingest.TraceProjectionTopicsSourcesColumn).
		WillReturnRows(sqlmock.NewRows([]string{"kind", "extra", "expression"}).AddRow("longtext", "STORED GENERATED", ingest.TraceProjectionTopicsSourcesExpression))
	mock.ExpectQuery(`SELECT p.trace_id,OCTET_LENGTH.*OCTET_LENGTH\(p.agent_uuid\).*OCTET_LENGTH\(p.space_id\).*p.topics_mask_v1>=0`).WillReturnRows(sizes)
	mock.ExpectQuery(`SELECT p.trace_id,p.agent_uuid,p.space_id,p.metadata_json_v1,p.preview_json,p.root_evidence_json_v1,p.topics_mask_v1,p.topics_sources_v1 FROM`).WillReturnRows(data)
	mock.ExpectRollback()
	tx, err := store.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	require.NoError(t, store.traceListReuseProjections(context.Background(), tx, "org", p, candidates, 16<<20))
	for i, candidate := range candidates {
		projection, ok := candidate["projection"].(map[string]any)
		require.Equal(t, cases[i].reusable, ok, "case %d", i)
		if ok {
			require.Equal(t, cases[i].agent, projection["resource.attributes.aivision.agent.id"])
			visible := projection["_visibleTopicsV1"].([]any)
			require.Len(t, visible, 1)
			require.Equal(t, "mcp", visible[0].(map[string]any)["topic"])
		}
	}
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedMetadataFilterReusesProjectionWithoutCompleteContent(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	require.NoError(t, json.Unmarshal([]byte(`{"filters":[{"field":"input_tokens","op":">=","value":1}]}`), &p.QuerySpec))
	mock.ExpectBegin()
	expectProjectionSummaryCapability(mock)
	mock.ExpectQuery(`SELECT p.trace_id,OCTET_LENGTH\(p.metadata_json_v1\).*OCTET_LENGTH\(p.root_evidence_json_v1\)`).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "size"}).AddRow("abc", 512))
	mock.ExpectQuery(`SELECT p.trace_id,p.agent_uuid,p.space_id,p.metadata_json_v1,p.preview_json,p.root_evidence_json_v1`).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "agent_uuid", "space_id", "row", "preview", "root_evidence"}).AddRow("abc", "agent", "space",
			`{`+preparedProjectionScope+`"trace_id":"abc","input_tokens":7,"status_code":0,"_contentComplete":false}`,
			`{"version":"native-trace-preview-v1","complete":true,"input":"preview","output":null,"inputTruncated":true,"outputTruncated":false,"rootObservationId":"root"}`,
			`{"root_status":"unset","root_end_time_unix_nano":null,"root_error_marked":false}`))
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	rows := []map[string]any{{"trace_id": "abc", "source_revision": int64(1)}}
	require.NoError(t, s.traceListReuseProjections(context.Background(), tx, "org", p, rows, 16<<20))
	require.Equal(t, false, rows[0]["projection_content_complete"])
	row := rows[0]["projection"].(map[string]any)
	require.Equal(t, "7", row["input_tokens"].(json.Number).String())
	require.Equal(t, int64(1), row["sourceRevision"])
	require.NotContains(t, row, "attributes.gen_ai.input.messages")
	require.Equal(t, "unset", row["root_status"])
	require.Contains(t, row, "root_end_time_unix_nano")
	require.Nil(t, row["root_end_time_unix_nano"])
	require.Equal(t, false, row["root_error_marked"])
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedWorkBatchReturnsOnlyProvenKeywordResults(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	p.QuerySpec["searchType"] = "output"
	p.QuerySpec["keyword"] = "ß_%'\\"
	p.QuerySpec["input_keyword"] = "other"
	id := strings.Repeat("b", 64)
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery(`SELECT query_id FROM .* ORDER BY CASE WHEN lease_until=0 THEN created_at\+\? ELSE lease_until END,lease_until,created_at,query_id LIMIT 1 FOR UPDATE`).
		WithArgs("org", "space", p.ProjectionContext, 1, sqlmock.AnyArg(), sqlmock.AnyArg(), "worker", traceListPreparedLeaseSeconds).
		WillReturnRows(sqlmock.NewRows([]string{"query_id"}).AddRow(id))
	mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(p, "preparing", 25, 0, 0, time.Now().Unix()+900))
	mock.ExpectExec("UPDATE .* SET lease_token").WillReturnResult(sqlmock.NewResult(0, 1))
	candidates := sqlmock.NewRows([]string{"trace_id", "source_revision", "reusable_id", "obsolete"})
	sizes := sqlmock.NewRows([]string{"trace_id", "size"})
	scope := []driver.Value{"org", "space", p.ProjectionContext, "owner", "product", int64(100000000), int64(200000000)}
	preflight := append([]driver.Value{}, scope...)
	fetch := append([]driver.Value{p.QuerySpec["keyword"], p.QuerySpec["input_keyword"]}, scope...)
	for i := 1; i <= 25; i++ {
		trace := strconv.Itoa(i)
		candidates.AddRow(trace, i, trace, nil)
		preflight = append(preflight, trace, int64(i))
		if i == 25 { // An out-of-window or stale projection is absent.
			continue
		}
		if i == 24 {
			sizes.AddRow(trace, 1<<20)
			continue
		}
		sizes.AddRow(trace, 512)
		fetch = append(fetch, trace, int64(i), int64(512))
	}
	mock.ExpectQuery("SELECT r.trace_id,r.source_revision,.*reusable_id,.*s.trace_id IS NULL .*AS obsolete FROM .*prepared=FALSE ORDER BY trace_id LIMIT .*LEFT JOIN .*trace_sources.*s.source_revision=r.source_revision").
		WithArgs("org", "space", id, 25, "org", "space", int64(200000000), int64(100000000), "owner", "product").WillReturnRows(candidates)
	expectProjectionSummaryCapability(mock)
	mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", ingest.TraceProjectionRowKeysColumn).
		WillReturnRows(sqlmock.NewRows([]string{"kind", "extra", "expression"}).AddRow("longtext", "STORED GENERATED", ingest.TraceProjectionRowKeysExpression))
	proof := `s.source_revision=p.source_revision AND s.dirty=FALSE AND s.scope_valid=TRUE.*BINARY s.user_id=BINARY \?.*BINARY s.agent_product=BINARY \?.*s.min_timestamp>=\? AND s.max_timestamp<\?.*\(p.trace_id,p.source_revision`
	mock.ExpectQuery(`SELECT p.trace_id,OCTET_LENGTH\(p.metadata_json_v1\).*OCTET_LENGTH\(p.row_keys_json_v1\).*` + proof + `\) IN`).WithArgs(preflight...).WillReturnRows(sizes)
	keys := `["attributes.gen_ai.input.messages","attributes.gen_ai.output.messages"]`
	flagged := strings.TrimSuffix(keys, "]") + `,"_contentComplete"]`
	data := sqlmock.NewRows([]string{"trace_id", "agent_uuid", "space_id", "summary", "preview", "root_evidence", "keys", "matched"}).
		AddRow("2", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"2","_contentComplete":true}`, `{}`, nil, flagged, 0).
		AddRow("1", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"1","_contentComplete":null}`, `{}`, nil, keys, 1).
		AddRow("3", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"3","_contentComplete":false}`, `{}`, nil, flagged, 0).
		AddRow("4", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"4","_contentComplete":null}`, `{}`, nil, flagged, 1).
		AddRow("5", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"5","_contentComplete":"true"}`, `{}`, nil, flagged, 1).
		AddRow("6", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"6"}`, `{}`, nil, `["attributes.gen_ai.input.messages"]`, 1).
		AddRow("7", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"other"}`, `{}`, nil, keys, 1).
		AddRow("8", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"8","name":"`+strings.Repeat("<", 12000)+`"}`, `{}`, nil, keys, 1)
	mock.ExpectQuery(`SELECT p.trace_id,p.agent_uuid,p.space_id,p.metadata_json_v1,p.preview_json,p.root_evidence_json_v1,p.row_keys_json_v1,.*LOCATE\(BINARY \?,BINARY p.output_text\)>0 AND LOCATE\(BINARY \?,BINARY p.input_text\)>0.*` + proof + `,OCTET_LENGTH.* IN`).
		WithArgs(fetch...).WillReturnRows(data)
	mock.ExpectCommit()
	got, err := s.traceListWork(context.Background(), "org", "space", p.ProjectionContext, "worker", 25)
	require.NoError(t, err)
	job := got.(map[string]any)["job"].(map[string]any)
	require.Equal(t, true, job["compact_nonmatch"])
	rows := job["candidates"].([]map[string]any)
	require.Len(t, rows, 25)
	for i, row := range rows {
		if i >= 2 {
			require.NotContains(t, row, "projection")
			require.NotContains(t, row, "projection_keyword_match")
			continue
		}
		require.Equal(t, i == 0, row["projection_keyword_match"])
		require.Equal(t, false, row["projection_content_complete"])
		summary := row["projection"].(map[string]any)
		require.Equal(t, true, summary["_contentComplete"])
		require.Equal(t, int64(i+1), summary["sourceRevision"])
		require.NotContains(t, summary, "attributes.gen_ai.input.messages")
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedWorkReconcilesADepartedSourceWithoutExtendingIdleDeadline(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	id := strings.Repeat("b", 64)
	expiry := time.Now().Unix() + 300
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT query_id FROM .* FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"query_id"}).AddRow(id))
	mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(p, "preparing", 1, 0, 0, expiry))
	mock.ExpectExec("UPDATE .* SET lease_token").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT r.trace_id,r.source_revision,.*s.trace_id IS NULL .*AS obsolete .*LEFT JOIN .*trace_sources").
		WithArgs("org", "space", id, 25, "org", "space", int64(200000000), int64(100000000), "owner", "product").
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "source_revision", "reusable_id", "obsolete"}).AddRow("abc", 3, nil, "abc"))
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM .*trace_sources`).WillReturnRows(sqlmock.NewRows([]string{"total"}).AddRow(0))
	mock.ExpectExec("DELETE r FROM .*trace_list_rows.* LEFT JOIN .*trace_sources.*BINARY s.user_id=BINARY .*BINARY s.agent_product=BINARY").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT IGNORE INTO .*trace_list_rows").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(`SELECT COUNT\(\*\),COALESCE\(SUM\(prepared\),0\),COALESCE\(SUM\(encoded_bytes\),0\)`).
		WillReturnRows(sqlmock.NewRows([]string{"total", "prepared", "bytes"}).AddRow(0, 0, 0))
	mock.ExpectExec("UPDATE .*trace_list_jobs.* SET state").
		WithArgs("ready", "", 0, int64(1), 0, 0, int64(0), expiry, "org", "space", id).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT query_id FROM .* FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"query_id"}))
	mock.ExpectCommit()
	result, err := s.traceListWork(context.Background(), "org", p.SpaceID, p.ProjectionContext, "worker", 25)
	require.NoError(t, err)
	require.Equal(t, map[string]any{"supported": true, "contract": traceListPreparedContract, "max_items": traceListPreparedBatchLimit, "job": nil}, result)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedPublishBatchChecksEveryRevisionBeforeWriting(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	id := strings.Repeat("b", 64)
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(validPreparedRequest(), "preparing", 2, 0, 0, time.Now().Unix()+900))
	mock.ExpectQuery(`SELECT r.trace_id,r.source_revision,r.prepared,s.source_revision.*r.trace_id IN \(\?,\?\)`).WithArgs("org", "space", id, "abc", "def").
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "revision", "prepared", "current"}).AddRow("abc", 1, false, 1).AddRow("def", 1, false, 2))
	mock.ExpectRollback()
	result, err := s.traceListPublish(context.Background(), "org", traceListPublishRequest{SpaceID: "space", QueryID: id, LeaseToken: "token", MaintenanceGeneration: 1, Rows: []traceListPreparedRow{validPreparedRow(), {TraceID: "def", SourceRevision: 1}}})
	require.NoError(t, err)
	require.Equal(t, readModelUnsupported("source_revision_changed"), result)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedContentFilterFallsBackForIncompleteProjections(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	p.QuerySpec["searchType"] = "output"
	p.QuerySpec["keyword"] = "needle"
	p.QuerySpec["filters"] = []any{map[string]any{"field": "attributes.gen_ai.input.messages", "op": "LIKE", "value": "%needle%"}}
	var candidates []map[string]any
	sizes := sqlmock.NewRows([]string{"trace_id", "size"})
	content := sqlmock.NewRows([]string{"trace_id", "agent_uuid", "space_id", "content", "preview"})
	for i, extra := range []string{
		`"attributes.gen_ai.output.messages":"needle"`,
		`"attributes.gen_ai.output.messages":"needle","_contentComplete":true`,
		`"attributes.gen_ai.output.messages":null,"_contentComplete":false`,
		`"attributes.gen_ai.output.messages":"needle","_contentComplete":null`,
		`"attributes.gen_ai.output.messages":"needle","_contentComplete":"true"`,
		`"_contentComplete":true`,
	} {
		id := strconv.Itoa(i + 1)
		candidates = append(candidates, map[string]any{"trace_id": id, "source_revision": int64(1)})
		sizes.AddRow(id, 512)
		content.AddRow(id, "agent", "space", `{`+preparedProjectionScope+`"trace_id":"`+id+`","attributes.gen_ai.input.messages":"needle",`+extra+`}`, `{}`)
	}
	mock.ExpectBegin()
	expectProjectionSummaryCapability(mock)
	mock.ExpectQuery(`SELECT p.trace_id,OCTET_LENGTH\(p.content_json_v1\)`).WillReturnRows(sizes)
	mock.ExpectQuery(`SELECT p.trace_id,p.agent_uuid,p.space_id,p.content_json_v1,p.preview_json FROM`).WillReturnRows(content)
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	require.NoError(t, s.traceListReuseProjections(context.Background(), tx, "org", p, candidates, 16<<20))
	for i, candidate := range candidates {
		require.NotContains(t, candidate, "projection_keyword_match")
		if i < 2 {
			require.Equal(t, true, candidate["projection_content_complete"])
			require.Equal(t, "needle", candidate["projection"].(map[string]any)["attributes.gen_ai.output.messages"])
		} else {
			require.NotContains(t, candidate, "projection")
		}
	}
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedProjectionBudgetChecksStoredAndEscapedBytes(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	candidates := []map[string]any{
		{"trace_id": "a", "source_revision": int64(1)},
		{"trace_id": "b", "source_revision": int64(2)},
		{"trace_id": "c", "source_revision": int64(3)},
	}
	mock.ExpectBegin()
	expectProjectionSummaryCapability(mock)
	mock.ExpectQuery(`SELECT p.trace_id,OCTET_LENGTH\(p.metadata_json_v1\)`).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "size"}).AddRow("b", 300).AddRow("c", 220).AddRow("a", 280))
	// Reserve a then c, even when the database returns b first. After JSON
	// escaping a is over budget, but c can still use its verified projection.
	mock.ExpectQuery(`SELECT p.trace_id,p.agent_uuid,p.space_id,p.metadata_json_v1,p.preview_json,p.root_evidence_json_v1 FROM`).
		WithArgs("org", "space", p.ProjectionContext, "owner", "product", int64(100000000), int64(200000000), "a", int64(1), int64(280), "c", int64(3), int64(220)).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "agent_uuid", "space_id", "summary", "preview", "root_evidence"}).
			AddRow("a", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"a","name":"`+strings.Repeat("<", 50)+`"}`, `{}`, nil).
			AddRow("c", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"c"}`, `{}`, nil))
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	require.NoError(t, s.traceListReuseProjections(context.Background(), tx, "org", p, candidates, 500))
	require.NotContains(t, candidates[0], "projection")
	require.NotContains(t, candidates[1], "projection")
	require.Equal(t, int64(3), candidates[2]["projection"].(map[string]any)["sourceRevision"])
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedObservationFilterSkipsProjectionReads(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	p.QuerySpec["input_keyword"] = "needle"
	candidates := []map[string]any{{"trace_id": "a", "source_revision": int64(1)}}
	mock.ExpectBegin()
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	for _, field := range []string{"attributes.gen_ai.operation.name", "attributes.gen_ai.tool.call.arguments", "attributes.gen_ai.tool.call.result"} {
		p.QuerySpec["filters"] = []any{map[string]any{"field": field}}
		require.NoError(t, s.traceListReuseProjections(context.Background(), tx, "org", p, candidates, 16<<20))
		require.NotContains(t, candidates[0], "projection")
	}
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedKeywordProofKeepsNonIOKeywordForCanonicalFiltering(t *testing.T) {
	for _, field := range []string{"traceId", "name", "sessionId"} {
		query, args := traceListKeywordPredicate(map[string]any{"searchType": field, "keyword": "other", "input_keyword": "α_%"})
		require.Equal(t, "LOCATE(BINARY ?,BINARY p.input_text)>0", query)
		require.Equal(t, []any{"α_%"}, args)
	}
}

func TestPreparedModelFilterWithoutGeneratedColumnReusesSingleSpan(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	p.QuerySpec["filters"] = []any{map[string]any{"field": "attributes.gen_ai.request.model", "op": "=", "value": "model"}}
	candidates := []map[string]any{{"trace_id": "a", "source_revision": int64(1)}, {"trace_id": "b", "source_revision": int64(2)}}
	mock.ExpectBegin()
	expectProjectionSummaryCapability(mock)
	mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", ingest.TraceProjectionModelsColumn).
		WillReturnRows(sqlmock.NewRows([]string{"kind", "extra", "expression"}))
	mock.ExpectQuery(`SELECT p.trace_id,OCTET_LENGTH\(p.metadata_json_v1\).*p.node_count=1`).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "size"}).AddRow("a", 512))
	mock.ExpectQuery(`SELECT p.trace_id,p.agent_uuid,p.space_id,p.metadata_json_v1,p.preview_json,p.root_evidence_json_v1 FROM.*p.node_count=1`).
		WithArgs("org", "space", p.ProjectionContext, "owner", "product", int64(100000000), int64(200000000), "a", int64(1), int64(512)).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "agent_uuid", "space_id", "summary", "preview", "root_evidence"}).
			AddRow("a", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"a","span_count":1,"attributes.gen_ai.request.model":"model"}`, `{}`, nil))
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	require.NoError(t, s.traceListReuseProjections(context.Background(), tx, "org", p, candidates, 16<<20))
	require.Contains(t, candidates[0], "projection")
	require.NotContains(t, candidates[1], "projection")
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedModelEqualityReusesCompleteSetsWithinTheManifest(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	filter := map[string]any{"field": "attributes.gen_ai.request.model", "op": "=", "value": "child"}
	p.QuerySpec["filters"] = []any{filter}
	candidates := []map[string]any{
		{"trace_id": "a", "source_revision": int64(1)}, {"trace_id": "b", "source_revision": int64(2)},
		{"trace_id": "c", "source_revision": int64(3)}, {"trace_id": "d", "source_revision": int64(4)},
	}
	mock.ExpectBegin()
	expectProjectionSummaryCapability(mock)
	mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", ingest.TraceProjectionModelsColumn).
		WillReturnRows(sqlmock.NewRows([]string{"kind", "extra", "expression"}).AddRow("longtext", "STORED GENERATED", ingest.TraceProjectionModelsExpression))
	mock.ExpectQuery(`SELECT p.trace_id,.*OCTET_LENGTH\(p.observation_models_v1\).*s.source_revision=p.source_revision AND s.dirty=FALSE.*s.min_timestamp>=.*s.max_timestamp<.*p.node_count=1 OR p.observation_models_v1 IS NOT NULL`).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "size"}).AddRow("a", 512).AddRow("b", 512).AddRow("c", 512).AddRow("d", 512))
	mock.ExpectQuery(`SELECT p.trace_id,p.agent_uuid,p.space_id,p.metadata_json_v1,p.preview_json,p.root_evidence_json_v1,p.observation_models_v1 FROM`).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "agent_uuid", "space_id", "summary", "preview", "root_evidence", "models"}).
			AddRow("a", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"a","span_count":2}`, `{}`, nil, `["root","child"]`).
			AddRow("b", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"b","span_count":2}`, `{}`, nil, `[]`).
			AddRow("c", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"c","span_count":2}`, `{}`, nil, `[null]`).
			AddRow("d", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"d","span_count":1}`, `{}`, nil, nil))
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	require.NoError(t, s.traceListReuseProjections(context.Background(), tx, "org", p, candidates, 16<<20))
	require.Equal(t, []string{"root", "child"}, candidates[0]["projection"].(map[string]any)["_observationModelsV1"])
	require.Equal(t, []string{}, candidates[1]["projection"].(map[string]any)["_observationModelsV1"])
	require.NotContains(t, candidates[2], "projection")
	require.NotContains(t, candidates[3]["projection"], "_observationModelsV1")
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
	for _, op := range []string{"!=", "LIKE", "IS_NULL", "in"} {
		filter["op"] = op
		_, hasModel, indexed, _ := traceListProjectionFilters(p.QuerySpec, false)
		require.True(t, hasModel)
		require.False(t, indexed)
	}
}

func TestPreparedUnmatchedPublishesOnlyValidatedEligibilityAndRevision(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	id := strings.Repeat("b", 64)
	row := validPreparedRow()
	row.Matches = false
	p := traceListPublishRequest{SpaceID: "space", QueryID: id, LeaseToken: "token", MaintenanceGeneration: 1, Rows: []traceListPreparedRow{row}}
	p.Rows[0].Row = json.RawMessage(`{"trace_id":"abc","spans":[]}`)
	_, err = s.traceListPublish(context.Background(), "org", p)
	require.ErrorContains(t, err, "invalid prepared list metadata field")
	p.Rows[0] = row
	// A compact miss of equal width shares the same write. An already
	// prepared retry must not be charged again or overwritten.
	p.Rows = append(p.Rows, traceListPreparedRow{TraceID: "def", SourceRevision: 1, Eligible: true}, traceListPreparedRow{TraceID: "f00", SourceRevision: 1, Eligible: true})
	// The validated summary would overflow the cache. The stored envelope
	// for each new miss fits exactly and contributes to the window count without any page data.
	size := len(`{"trace_id":"abc","source_revision":1,"eligible":true,"matches":false}`)
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectQuery("SELECT request_json,state,reason").
		WillReturnRows(preparedJobRows(validPreparedRequest(), "preparing", 4, 1, traceListPreparedCacheLimit-2*int64(size), time.Now().Unix()+900))
	mock.ExpectQuery("SELECT r.trace_id,r.source_revision,r.prepared,s.source_revision").
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "revision", "prepared", "current"}).AddRow("abc", 1, false, 1).AddRow("def", 1, false, 1).AddRow("f00", 1, true, 1))
	mock.ExpectExec("UPDATE .*trace_list_rows.*SET prepared=TRUE.*trace_id IN").WithArgs(size, "org", "space", id, "abc", "def").WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec("UPDATE .*trace_list_jobs.*SET state").WithArgs("preparing", "", 0, 3, int64(traceListPreparedCacheLimit), sqlmock.AnyArg(), sqlmock.AnyArg(), "org", "space", id).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	got, err := s.traceListPublish(context.Background(), "org", p)
	require.NoError(t, err)
	require.Equal(t, "preparing", got.(map[string]any)["state"])
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedManifestGenerationChangeClearsOldRowsEvenAboveLimit(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	ctx := context.Background()
	id := strings.Repeat("b", 64)
	now := time.Now().Unix()
	j := traceListJob{Request: validPreparedRequest(), State: "ready", Generation: 1, Total: 2, Prepared: 2, Bytes: 400, Lease: "previous", LeaseUntil: now + 120}
	over := traceListPreparedCandidateLimit + 1
	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM .*trace_sources`).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(over))
	mock.ExpectExec("DELETE FROM .*trace_list_rows.* WHERE org_id=.* AND space_id=.* AND query_id=").
		WithArgs("org", "space", id).WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec("UPDATE .*trace_list_jobs.* SET lease_token='',lease_until=0,worker_id=''").
		WithArgs("org", "space", id).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("UPDATE .*trace_list_jobs.* SET state").
		WithArgs("failed", "preparation_candidate_limit", 3036, int64(2), over, 0, int64(0), now+traceListPreparedIdleSeconds, "org", "space", id).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	tx, err := s.beginReadModel(ctx, false)
	require.NoError(t, err)
	failed, err := s.refreshTraceListManifest(ctx, tx, "org", id, j, 2, now+traceListPreparedIdleSeconds)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	require.Equal(t, "failed", failed.State)
	require.Equal(t, int64(2), failed.Generation)
	require.Zero(t, failed.Prepared)
	require.Zero(t, failed.Bytes)
	require.Empty(t, failed.Lease)
	require.Zero(t, failed.LeaseUntil)

	// The new generation can reuse a Trace ID and revision number. When it
	// drops under the cap, both results must be prepared from scratch.
	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM .*trace_sources`).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(2))
	mock.ExpectExec("DELETE r FROM .*trace_list_rows.* LEFT JOIN").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("INSERT IGNORE INTO .*trace_list_rows").WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectQuery(`SELECT COUNT\(\*\),COALESCE\(SUM\(prepared\),0\),COALESCE\(SUM\(encoded_bytes\),0\)`).
		WillReturnRows(sqlmock.NewRows([]string{"total", "prepared", "bytes"}).AddRow(2, 0, 0))
	mock.ExpectExec("UPDATE .*trace_list_jobs.* SET state").
		WithArgs("preparing", "", 0, int64(2), 2, 0, int64(0), now+1+traceListPreparedIdleSeconds, "org", "space", id).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	tx, err = s.beginReadModel(ctx, false)
	require.NoError(t, err)
	refreshed, err := s.refreshTraceListManifest(ctx, tx, "org", id, failed, 2, now+1+traceListPreparedIdleSeconds)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	require.Equal(t, "preparing", refreshed.State)
	require.Zero(t, refreshed.Prepared)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedContentSourceIdentityAndBounds(t *testing.T) {
	req := validPreparedRequest()
	req.QuerySpec["content_types"] = "pdf,mcp"
	req.QuerySpec["_allow_sensitive_media"] = false
	masked, err := traceListQueryID(req)
	require.NoError(t, err)
	req.QuerySpec["_allow_sensitive_media"] = true
	visible, err := traceListQueryID(req)
	require.NoError(t, err)
	require.NotEqual(t, masked, visible)
	_, _, _, raw := traceListProjectionFilters(req.QuerySpec, false)
	require.True(t, raw, "root IO and previews cannot prove child content")

	pdf := map[string]any{"topic": "pdf", "spanId": "ab1", "spanStartNs": "1780000000000123456", "direction": "output", "sourceRevision": "1780000000012345678"}
	mcp := map[string]any{"topic": "mcp", "spanId": "bc2", "spanStartNs": "1780000000000123456", "sourceRevision": "1780000000012345678"}
	check := func(value any) error {
		p := validPreparedRow()
		row, err := tracePageJSON(string(p.Row))
		require.NoError(t, err)
		row["_matchedContentSources"] = value
		p.Row, err = json.Marshal(row)
		require.NoError(t, err)
		return validateTraceListPreparedRow(p)
	}
	require.NoError(t, check([]any{pdf, mcp}))
	for _, invalid := range []any{nil, pdf, []any{}, []any{nil}, []any{pdf, pdf}, make([]any, 12)} {
		require.Error(t, check(invalid))
	}
	for field, value := range map[string]any{"topic": "unknown", "spanId": "invalid", "spanStartNs": "-1", "sourceRevision": true, "direction": "either", "body": "sensitive"} {
		copy := maps.Clone(pdf)
		copy[field] = value
		require.Error(t, check([]any{copy}), field)
	}
	delete(pdf, "direction")
	require.Error(t, check([]any{pdf}))
	mcp["direction"] = "output"
	require.Error(t, check([]any{mcp}))
}

func TestPreparedUnrepresentableSourceRequiresOptInAndCarriesNoEvidence(t *testing.T) {
	row := traceListPreparedRow{TraceID: "abc", SourceRevision: 2, Row: json.RawMessage(`{"_summaryUnavailable":true}`)}
	spec := map[string]any{}
	require.Error(t, validatePreparedRowPolicy(row, spec))
	spec["allow_partial_summaries"] = true
	require.NoError(t, validatePreparedRowPolicy(row, spec))
	spec["searchType"], spec["keyword"] = "input", "needle"
	require.Error(t, validatePreparedRowPolicy(row, spec))
	spec["allow_partial_content"] = true
	require.NoError(t, validatePreparedRowPolicy(row, spec))
	for _, mutate := range []func(*traceListPreparedRow){
		func(r *traceListPreparedRow) { r.Matches = true },
		func(r *traceListPreparedRow) { r.Eligible = true },
		func(r *traceListPreparedRow) { r.Facets = map[string][]string{"env": {"prod"}} },
		func(r *traceListPreparedRow) { r.SortKey = "aa" },
		func(r *traceListPreparedRow) {
			r.Row = json.RawMessage(`{"_summaryUnavailable":true,"name":"private"}`)
		},
		func(r *traceListPreparedRow) { r.Row = json.RawMessage(`{"_summaryUnavailable":"true"}`) },
	} {
		bad := row
		mutate(&bad)
		require.Error(t, validatePreparedRowPolicy(bad, spec))
	}
}

func TestPreparedCapacityRowsUseFrozenContentPolicy(t *testing.T) {
	strict := map[string]any{"searchType": "input", "keyword": "needle"}
	partial := map[string]any{"searchType": "input", "keyword": "needle", "allow_partial_content": true}
	p := validPreparedRequest()
	p.QuerySpec = strict
	strictID, err := traceListQueryID(p)
	require.NoError(t, err)
	p.QuerySpec = partial
	require.NoError(t, validateTraceListPrepare(p))
	partialID, err := traceListQueryID(p)
	require.NoError(t, err)
	require.NotEqual(t, strictID, partialID)
	p.QuerySpec = map[string]any{"allow_partial_content": "true"}
	require.Error(t, validateTraceListPrepare(p))

	prepared := validPreparedRow()
	row, err := tracePageJSON(string(prepared.Row))
	require.NoError(t, err)
	validate := func(spec map[string]any) error {
		prepared.Row, err = json.Marshal(row)
		require.NoError(t, err)
		return validatePreparedRowPolicy(prepared, spec)
	}
	row["summaryState"] = "capacity_limited"
	row["_contentComplete"] = false
	require.NoError(t, validate(nil))
	require.Error(t, validate(strict))
	require.Error(t, validate(partial))
	prepared.Matches = false
	require.NoError(t, validate(map[string]any{"input_keyword": "needle", "env": "stage"}))
	row["_contentUnsearched"] = true
	require.NoError(t, validate(partial))
	require.Error(t, validate(strict))
	require.Error(t, validate(map[string]any{"allow_partial_content": true}))
	prepared.Matches = true
	require.Error(t, validate(partial))
	prepared.Matches, prepared.Eligible = false, false
	require.Error(t, validate(partial))
	prepared.Eligible = true
	row["_contentComplete"] = true
	require.Error(t, validate(partial))
	delete(row, "_contentComplete")
	row["summaryState"] = "unknown"
	require.Error(t, validate(partial))
	delete(row, "summaryState")
	require.Error(t, validate(partial))
}

func TestPreparedPageReportsWindowSearchCoverageOnlyWhenRequested(t *testing.T) {
	for _, scenario := range []string{"strict", "partial", "complete"} {
		t.Run(scenario, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			p := validPreparedRequest()
			p.QuerySpec["input_keyword"] = "needle"
			if scenario != "strict" {
				p.QuerySpec["allow_partial_content"] = true
			}
			id, err := traceListQueryID(p)
			require.NoError(t, err)
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, false)
			mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(p, "ready", 4, 4, 1024, time.Now().Unix()+900))
			mock.ExpectQuery("SELECT COUNT.*test_trace_sources").WillReturnRows(sqlmock.NewRows([]string{"total"}).AddRow(4))
			mock.ExpectQuery("SELECT COUNT.*test_trace_list_rows").WillReturnRows(sqlmock.NewRows([]string{"changed"}).AddRow(0))
			mock.ExpectQuery("SELECT complete FROM .*trace_projection_coverage").WillReturnRows(sqlmock.NewRows([]string{"complete"}).AddRow(true))
			unsearched := 0
			if scenario == "partial" {
				unsearched = 1
			}
			if scenario == "strict" {
				mock.ExpectQuery("SELECT COALESCE.*SUM.*prepared.* FROM").WillReturnRows(sqlmock.NewRows([]string{"total", "eligible", "prepared", "facet_bytes", "partial", "unknown"}).AddRow(2, 3, 4, 0, 0, 0))
			} else {
				mock.ExpectQuery("SELECT COALESCE.*eligible=TRUE AND matches_query=FALSE.*_contentUnsearched").WillReturnRows(sqlmock.NewRows([]string{"total", "eligible", "prepared", "facet_bytes", "partial", "unknown", "unsearched"}).AddRow(2, 3, 4, 0, 0, 0, unsearched))
			}
			mock.ExpectQuery("SELECT row_json,source_revision.*matches_query=TRUE").WithArgs("org", "space", id, 1, 1).WillReturnRows(sqlmock.NewRows([]string{"row_json", "source_revision"}).AddRow(string(validPreparedRow().Row), 1))
			mock.ExpectQuery("SELECT facets_json .*matches_query=TRUE").WillReturnRows(sqlmock.NewRows([]string{"facets_json"}))
			mock.ExpectCommit()
			value, err := s.traceListPage(context.Background(), "org", "space", id, 2, 1)
			require.NoError(t, err)
			page := value.(map[string]any)
			meta := page["meta"].(map[string]any)
			require.Equal(t, 2, meta["totalItems"])
			require.Equal(t, 3, meta["windowTotalItems"])
			require.Equal(t, 2, meta["totalPages"])
			if scenario == "strict" {
				require.NotContains(t, meta, "contentSearchComplete")
				require.NotContains(t, meta, "unsearchedContentItems")
			} else {
				require.Equal(t, unsearched == 0, meta["contentSearchComplete"])
				require.Equal(t, unsearched, meta["unsearchedContentItems"])
			}
			require.Len(t, page["data"], 1)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPreparedReuseRequiresExplicitContentProof(t *testing.T) {
	for _, flag := range []string{"true", "false", "null"} {
		t.Run(flag, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			p := validPreparedRequest()
			p.QuerySpec["input_keyword"] = "needle"
			p.QuerySpec["allow_partial_content"] = true
			mock.ExpectBegin()
			expectProjectionSummaryCapability(mock)
			mock.ExpectQuery("SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION").WithArgs("test_trace_projections", ingest.TraceProjectionRowKeysColumn).WillReturnRows(sqlmock.NewRows([]string{"kind", "extra", "expression"}))
			mock.ExpectQuery("SELECT p.trace_id,OCTET_LENGTH.*p.content_json_v1").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "size"}).AddRow("abc", 512))
			mock.ExpectQuery("SELECT p.trace_id,p.agent_uuid,p.space_id,p.content_json_v1,p.preview_json").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "agent_uuid", "space_id", "row", "preview"}).AddRow("abc", "agent", "space",
				`{`+preparedProjectionScope+`"trace_id":"abc","attributes.gen_ai.input.messages":"needle","attributes.gen_ai.output.messages":null,"_contentComplete":`+flag+`}`, `{}`))
			mock.ExpectRollback()
			tx, err := s.beginReadModel(context.Background(), false)
			require.NoError(t, err)
			candidates := []map[string]any{{"trace_id": "abc", "source_revision": int64(1)}}
			require.NoError(t, s.traceListReuseProjections(context.Background(), tx, "org", p, candidates, 16<<20))
			if flag == "true" {
				require.Equal(t, true, candidates[0]["projection_content_complete"])
				require.Equal(t, "needle", candidates[0]["projection"].(map[string]any)["attributes.gen_ai.input.messages"])
			} else {
				require.NotContains(t, candidates[0], "projection")
			}
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPreparedBatchReuseBindsSizesToRevisionAndKeepsOtherCandidates(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	p := validPreparedRequest()
	candidates := []map[string]any{
		{"trace_id": "a", "source_revision": 1}, // absent projection
		{"trace_id": "b", "source_revision": 2}, // too large even before escaping
		{"trace_id": "c", "source_revision": 3}, // fits on disk, not on wire
		{"trace_id": "d", "source_revision": 4}, // healthy
		{"trace_id": "e", "source_revision": 5}, // cumulative preflight limit
		{"trace_id": "f", "source_revision": 6}, // healthy
	}
	mock.ExpectBegin()
	expectProjectionSummaryCapability(mock)
	mock.ExpectQuery(`SELECT p.trace_id,OCTET_LENGTH.*s.dirty=FALSE AND s.scope_valid=TRUE.*\(p.trace_id,p.source_revision\) IN`).
		WithArgs("org", "space", p.ProjectionContext, "owner", "product", 100000000, 200000000, "a", 1, "b", 2, "c", 3, "d", 4, "e", 5, "f", 6).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "size"}).
			AddRow("f", 500).AddRow("e", 3000).AddRow("d", 400).AddRow("c", 16000).AddRow("b", 70000))
	mock.ExpectQuery(`SELECT p.trace_id,p.agent_uuid,p.space_id,p.metadata_json_v1,p.preview_json.*s.dirty=FALSE AND s.scope_valid=TRUE.*\(p.trace_id,p.source_revision,OCTET_LENGTH.* IN`).
		WithArgs("org", "space", p.ProjectionContext, "owner", "product", 100000000, 200000000, "c", 3, 16000, "d", 4, 400, "f", 6, 500).
		WillReturnRows(sqlmock.NewRows([]string{"trace_id", "agent_uuid", "space_id", "row", "preview", "root_evidence"}).
			AddRow("c", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"c","name":"`+strings.Repeat("<", 15000)+`"}`, `{}`, nil).
			AddRow("d", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"d","_contentComplete":false}`, `{}`, nil).
			AddRow("f", "agent", "space", `{`+preparedProjectionScope+`"trace_id":"f"}`, `{}`, nil))
	mock.ExpectRollback()
	tx, err := s.beginReadModel(context.Background(), false)
	require.NoError(t, err)
	require.NoError(t, s.traceListReuseProjections(context.Background(), tx, "org", p, candidates, 17000))
	for i, candidate := range candidates {
		if i == 3 || i == 5 {
			value := candidate["projection"].(map[string]any)
			require.Equal(t, candidate["trace_id"], value["trace_id"])
			require.Equal(t, candidate["source_revision"], value["sourceRevision"])
			require.Equal(t, false, candidate["projection_content_complete"])
		} else {
			require.NotContains(t, candidate, "projection")
		}
	}
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedBatchPublishChecksWholeManifestBeforeFirstWrite(t *testing.T) {
	for _, reason := range []string{"missing", "revised", "wrong_manifest_revision"} {
		t.Run(reason, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			id := strings.Repeat("b", 64)
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, true)
			mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(validPreparedRequest(), "preparing", 2, 0, 0, time.Now().Unix()+900))
			revisions := sqlmock.NewRows([]string{"trace_id", "revision", "prepared", "current"}).AddRow("abc", 1, false, 1)
			switch reason {
			case "revised":
				revisions.AddRow("def", 2, false, 3)
			case "wrong_manifest_revision":
				revisions.AddRow("def", 3, false, 3)
			}
			mock.ExpectQuery(`SELECT r.trace_id,r.source_revision,r.prepared,s.source_revision.*r.trace_id IN \(\?,\?\)`).
				WithArgs("org", "space", id, "abc", "def").WillReturnRows(revisions)
			mock.ExpectRollback()
			request := traceListPublishRequest{SpaceID: "space", QueryID: id, LeaseToken: "token", MaintenanceGeneration: 1,
				Rows: []traceListPreparedRow{validPreparedRow(), {TraceID: "def", SourceRevision: 2}}}
			got, err := s.traceListPublish(context.Background(), "org", request)
			require.NoError(t, err)
			require.Equal(t, readModelUnsupported("source_revision_changed"), got)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
