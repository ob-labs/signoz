package aivision

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/stretchr/testify/require"
)

func TestProjectionSemanticsPolicyRejectsLegacyAndMismatchedWritersBeforeSQL(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_PROJECTION_SEMANTICS", "summary-v2")
	h := &handler{cfg: config{Enabled: true}}
	for _, action := range []string{"dirty", "publish", "batch-publish"} {
		for _, versions := range [][]string{nil, {"summary-v1"}, {"summary-v2", "summary-v1"}} {
			method := http.MethodPost
			if action == "dirty" {
				method = http.MethodGet
			}
			r := httptest.NewRequest(method, "/api/v1/ai-vision/traces/read-model/"+action, nil)
			for _, version := range versions {
				r.Header.Add("X-AIVision-Projection-Semantics", version)
			}
			r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: supplementTestOrg}))
			w := httptest.NewRecorder()
			h.ReadModel(w, r)
			require.Equal(t, http.StatusOK, w.Code)
			require.Contains(t, w.Body.String(), "projection_semantics_mismatch")
		}
	}
}

func TestPendingPublicationRechecksDirtyUnderSourceLockAndAllowsRepair(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_PROJECTION_SEMANTICS", "summary-v2")
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	cfg := config{Enabled: true, QueryTimeout: 30 * time.Second, TablePrefix: "test"}
	h := &handler{backend: &oceanBaseStore{db: db, cfg: cfg}, cfg: cfg}
	for _, action := range []string{"publish", "batch-publish"} {
		for _, step := range []string{"winner", "peer", "repair"} {
			p := publicationItems(1)[0]
			if step == "repair" {
				// Same semantics and revision with a new pricing context.
				p.ProjectionContext = strings.Repeat("b", 64)
			}
			var payload any = p
			if action == "batch-publish" {
				payload = map[string]any{"projections": []traceProjection{p}}
			}
			raw, err := json.Marshal(payload)
			require.NoError(t, err)
			r := httptest.NewRequest(http.MethodPost, "/api/v1/ai-vision/traces/read-model/"+action, bytes.NewReader(raw))
			r.Header.Set("X-AIVision-Projection-Semantics", "summary-v2")
			r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: supplementTestOrg}))
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, true)
			columns := []string{"revision", "user", "product", "valid"}
			query := "SELECT source_revision,user_id,agent_product,scope_valid"
			source := sqlmock.NewRows(columns).AddRow(p.SourceRevision, p.UserID, p.AgentProduct, true)
			if step != "repair" {
				r.Header.Set("X-AIVision-Require-Dirty", "1")
				query += ",dirty"
				source = sqlmock.NewRows(append(columns, "dirty")).AddRow(p.SourceRevision, p.UserID, p.AgentProduct, true, step == "winner")
			}
			mock.ExpectQuery(query+" FROM .*trace_sources.* FOR UPDATE").WithArgs(supplementTestOrg, p.SpaceID, p.TraceID).WillReturnRows(source)
			if step != "peer" {
				mock.ExpectExec("INSERT INTO .*trace_projections").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("UPDATE .*trace_sources.* SET dirty=FALSE").WithArgs(supplementTestOrg, p.SpaceID, p.TraceID, p.SourceRevision).WillReturnResult(sqlmock.NewResult(0, 1))
			}
			if step == "peer" && action == "publish" {
				mock.ExpectRollback()
			} else {
				mock.ExpectCommit()
			}
			w := httptest.NewRecorder()
			h.ReadModel(w, r)
			require.NoError(t, mock.ExpectationsWereMet())
			require.Equal(t, http.StatusOK, w.Code)
			if step == "peer" {
				require.Contains(t, w.Body.String(), "source_already_projected")
				require.NotContains(t, w.Body.String(), `"published":true`)
			} else {
				require.Contains(t, w.Body.String(), `"published":true`)
			}
		}
	}
}

func TestPublicationRejectsAmbiguousDirtyHeaderBeforeSQL(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_PROJECTION_SEMANTICS", "")
	h := &handler{cfg: config{Enabled: true}}
	for _, action := range []string{"publish", "batch-publish"} {
		for _, values := range [][]string{{"1, 1"}, {"1", "1"}, {"0", "1"}, {"1", "0"}, {"0"}, {""}} {
			r := httptest.NewRequest(http.MethodPost, "/api/v1/ai-vision/traces/read-model/"+action, nil)
			for _, value := range values {
				r.Header.Add("X-AIVision-Require-Dirty", value)
			}
			r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: supplementTestOrg}))
			w := httptest.NewRecorder()
			h.ReadModel(w, r)
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.Contains(t, w.Body.String(), "X-AIVision-Require-Dirty")
		}
	}
}

func TestPendingBatchChecksEachLockedSourceBeforeWriting(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_PROJECTION_SEMANTICS", "summary-v2")
	t.Setenv("SIGNOZ_AIVISION_PUBLISH_CHUNK_SIZE", "25")
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	cfg := config{Enabled: true, QueryTimeout: 30 * time.Second, TablePrefix: "test"}
	h := &handler{backend: &oceanBaseStore{db: db, cfg: cfg}, cfg: cfg}
	items := publicationItems(3)
	body, err := json.Marshal(map[string]any{"projections": items})
	require.NoError(t, err)
	for _, step := range []string{"pending", "replay", "repair"} {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/ai-vision/traces/read-model/batch-publish", bytes.NewReader(body))
		r.Header.Set("X-AIVision-Projection-Semantics", "summary-v2")
		if step != "repair" {
			r.Header.Set("X-AIVision-Require-Dirty", "1")
		}
		r = r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: supplementTestOrg}))
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, true, true)
		rows := sqlmock.NewRows([]string{"space_id", "trace_id", "revision", "user", "product", "valid", "dirty"})
		// Return the sources out of request order. The third revision changed
		// and must be rejected even when its dirty bit is already clear.
		for _, i := range []int{2, 0, 1} {
			p := items[i]
			revision := p.SourceRevision
			if i == 2 {
				revision++
			}
			rows.AddRow(p.SpaceID, p.TraceID, revision, p.UserID, p.AgentProduct, true, i == 1 && step == "pending")
		}
		mock.ExpectQuery("SELECT space_id,trace_id,source_revision,user_id,agent_product,scope_valid,dirty FROM .*trace_sources.* FOR UPDATE").WillReturnRows(rows)
		switch step {
		case "pending":
			mock.ExpectExec("INSERT INTO .*trace_projections").WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec("UPDATE .*trace_sources.* SET dirty=FALSE").WithArgs(supplementTestOrg, items[1].SpaceID, items[1].TraceID, items[1].SourceRevision).WillReturnResult(sqlmock.NewResult(0, 1))
		case "repair":
			mock.ExpectExec("INSERT INTO .*trace_projections").WillReturnResult(sqlmock.NewResult(0, 2))
			mock.ExpectExec("UPDATE .*trace_sources.* SET dirty=FALSE").WithArgs(supplementTestOrg, items[0].SpaceID, items[0].TraceID, items[0].SourceRevision, items[1].SpaceID, items[1].TraceID, items[1].SourceRevision).WillReturnResult(sqlmock.NewResult(0, 0))
		}
		mock.ExpectCommit()
		w := httptest.NewRecorder()
		h.ReadModel(w, r)
		require.NoError(t, mock.ExpectationsWereMet())
		require.Equal(t, http.StatusOK, w.Code)
		var result struct {
			Data struct {
				Receipts []struct {
					TraceID   string `json:"trace_id"`
					Published bool   `json:"published"`
					Reason    string `json:"reason"`
				} `json:"data"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		require.Len(t, result.Data.Receipts, len(items))
		for i, receipt := range result.Data.Receipts {
			require.Equal(t, items[i].TraceID, receipt.TraceID)
			switch {
			case i == 2:
				require.Equal(t, "source_revision_changed", receipt.Reason)
			case step == "repair" || (step == "pending" && i == 1):
				require.True(t, receipt.Published)
			default:
				require.Equal(t, "source_already_projected", receipt.Reason)
			}
		}
	}
}
