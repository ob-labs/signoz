package aivision

import (
	"bytes"
	"context"
	"database/sql"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func expectProjectionDeletionGate(mock sqlmock.Sqlmock, agent, gate string) {
	mock.ExpectExec("INSERT INTO .*trace_delete_agents").WithArgs("org", "space", agent).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT gate_request FROM .*trace_delete_agents.*FOR UPDATE").
		WithArgs("org", "space", agent).WillReturnRows(sqlmock.NewRows([]string{"gate_request"}).AddRow(gate))
}

func expectProjectionCommand(mock sqlmock.Sqlmock, org, agent, id string) {
	mock.ExpectQuery("SELECT phase,.*trace_ids.* FROM .*trace_delete_commands.*FOR UPDATE").
		WithArgs(org, "space", agent, "deletion-request").
		WillReturnRows(sqlmock.NewRows([]string{"phase", "trace_ids"}).AddRow("prepared", `["`+id+`"]`))
}

func expectProjectionDeletionTraceCheck(mock sqlmock.Sqlmock, p traceProjection, marked bool, floor int64) {
	mock.ExpectExec("INSERT INTO .*trace_delete_ownership").WithArgs("org", "space", p.TraceID).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT provenance FROM .*trace_delete_ownership.*FOR UPDATE").
		WithArgs("org", "space", p.TraceID).WillReturnRows(sqlmock.NewRows([]string{"provenance"}).AddRow(""))
	marker := mock.ExpectQuery("SELECT 1 FROM .*trace_delete_markers.*FOR UPDATE").WithArgs("org", "space", p.TraceID, p.AgentUUID)
	if marked {
		marker.WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(1))
		return
	}
	marker.WillReturnError(sql.ErrNoRows)
	mock.ExpectQuery("SELECT revision_floor FROM .*trace_delete_ownership").
		WithArgs("org", "space", p.TraceID).WillReturnRows(sqlmock.NewRows([]string{"revision_floor"}).AddRow(floor))
}

func TestSingleProjectionKeepsDeletionChecks(t *testing.T) {
	for _, marked := range []bool{true, false} {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}, traceDeletionEnabled: true}
		item := publicationItems(1)[0]
		item.SpaceID = "space"
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, true, true)
		expectProjectionDeletionGate(mock, item.AgentUUID, "")
		expectProjectionDeletionTraceCheck(mock, item, marked, 2)
		mock.ExpectRollback()
		result, err := store.publishTraceProjection(t.Context(), "org", item)
		require.NoError(t, err)
		require.Equal(t, readModelUnsupported("trace_deletion_fence_changed"), result)
		require.NoError(t, mock.ExpectationsWereMet())
	}
}

func TestPublicationBatchLocksAllAgentGatesBeforeSortedTraceKeys(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}, traceDeletionEnabled: true}
	t.Setenv("SIGNOZ_AIVISION_PUBLISH_CHUNK_SIZE", "25")
	items := publicationItems(5)
	items[0], items[1] = items[1], items[0]
	for i, agent := range []string{"busy", "a", "busy", "wrong-generation", "z"} {
		items[i].SpaceID, items[i].AgentUUID = "space", agent
	}
	items[3].MaintenanceGeneration = 2

	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	expectProjectionDeletionGate(mock, "a", "")
	expectProjectionDeletionGate(mock, "busy", "deletion-request")
	expectProjectionCommand(mock, "org", "busy", items[2].TraceID)
	expectProjectionDeletionGate(mock, "z", "")
	mock.ExpectExec("INSERT INTO .*trace_delete_ownership").
		WithArgs("org", "space", items[1].TraceID, "org", "space", items[0].TraceID, "org", "space", items[4].TraceID).
		WillReturnResult(sqlmock.NewResult(0, 3))
	provenance := sqlmock.NewRows([]string{"org_id", "space_id", "trace_id", "provenance", "revision_floor"})
	provenance.AddRow("org", "space", items[1].TraceID, "", 0)
	provenance.AddRow("org", "space", items[0].TraceID, "", 0)
	provenance.AddRow("org", "space", items[4].TraceID, "", 3)
	mock.ExpectQuery("SELECT org_id,space_id,trace_id,provenance.*ORDER BY org_id,space_id,trace_id FOR UPDATE").
		WithArgs("org", "space", items[1].TraceID, "org", "space", items[0].TraceID, "org", "space", items[4].TraceID).
		WillReturnRows(provenance)

		// Row 1 has a marker, row 2 is prepared, row 3 changed generation
	// and row 4 has a higher revision floor. Only the sibling of row 2
	// may access its source. Do not reacquire any Agent or Trace locks.
	mock.ExpectQuery("SELECT .* FROM .*trace_delete_markers.*FOR UPDATE").
		WithArgs("org", "space", items[0].TraceID, "busy", "org", "space", items[1].TraceID, "a", "org", "space", items[4].TraceID, "z",
			"org", "space", items[0].TraceID, "busy", "org", "space", items[1].TraceID, "a", "org", "space", items[4].TraceID, "z").
		WillReturnRows(sqlmock.NewRows([]string{"m0", "m1", "m2"}).AddRow(false, true, false))
	expectPublicationSource(mock, items[0], 1)
	expectPublicationWrite(mock, items[0], nil)
	mock.ExpectCommit()

	value, err := s.publishTraceBatch(context.Background(), "org", items)
	require.NoError(t, err)
	receipts := value.(map[string]any)["data"].([]any)
	require.Len(t, receipts, len(items))
	require.Equal(t, true, receipts[0].(map[string]any)["published"])
	require.Equal(t, items[0].TraceID, receipts[0].(map[string]any)["trace_id"])
	for i, reason := range []string{"trace_deletion_fence_changed", "trace_deletion_fence_changed", "maintenance_generation_changed", "trace_deletion_fence_changed"} {
		require.Equal(t, map[string]any{"supported": false, "reason": reason, "trace_id": items[i+1].TraceID}, receipts[i+1])
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestTraceMediaUploadLockFailureIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name       string
		failCode   uint16
		wantStatus int
	}{
		{"live deletion gate", 0, http.StatusServiceUnavailable},
		{"lock wait timeout", 1205, http.StatusServiceUnavailable},
		{"deadlock", 1213, http.StatusServiceUnavailable},
		{"other database error", 1064, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			gate := mock.ExpectExec("INSERT INTO .*trace_delete_agents").
				WithArgs(supplementTestOrg, "space", "agent")
			if tc.failCode == 0 {
				gate.WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("SELECT gate_request FROM .*trace_delete_agents.*FOR UPDATE").
					WithArgs(supplementTestOrg, "space", "agent").
					WillReturnRows(sqlmock.NewRows([]string{"gate_request"}).AddRow("deletion-request"))
				expectProjectionCommand(mock, supplementTestOrg, "agent", strings.Repeat("a", 32))
			} else {
				gate.WillReturnError(errors.WrapInternalf(&mysql.MySQLError{Number: tc.failCode}, errors.CodeInternal, "write gate"))
			}
			mock.ExpectRollback()
			var body bytes.Buffer
			form := multipart.NewWriter(&body)
			require.NoError(t, form.WriteField("trace_id", strings.Repeat("a", 32)))
			require.NoError(t, form.WriteField("span_id", strings.Repeat("b", 16)))
			require.NoError(t, form.WriteField("direction", "input"))
			file, err := form.CreateFormFile("file", "fixture.txt")
			require.NoError(t, err)
			_, err = file.Write([]byte("fixture"))
			require.NoError(t, err)
			require.NoError(t, form.Close())
			r := httptest.NewRequest(http.MethodPost, "/media?space_id=space&agent_uuid=agent", &body)
			r.Header.Set("Content-Type", form.FormDataContentType())
			r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: supplementTestOrg}))
			w := httptest.NewRecorder()
			cfg := config{TablePrefix: "test", Enabled: true, QueryTimeout: time.Second}
			h := &handler{cfg: cfg, backend: &oceanBaseStore{db: db, cfg: cfg}}
			h.TraceMediaWrite(w, r)
			require.Equal(t, tc.wantStatus, w.Code)
			if tc.wantStatus == http.StatusServiceUnavailable {
				require.Equal(t, "1", w.Header().Get("Retry-After"))
			} else {
				require.Empty(t, w.Header().Get("Retry-After"))
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
