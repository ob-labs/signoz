package aivision

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestPendingCursorSelectsOneScopedPageOrResumesRepair(t *testing.T) {
	for _, pending := range []bool{true, false} {
		after := "ab"
		if !pending {
			after = ""
		}
		response := runDirtySupplementRequest(t, "&after_trace_id=ef&pending_after_trace_id="+after, func(mock sqlmock.Sqlmock) {
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, false)
			rows := sqlmock.NewRows([]string{"trace_id", "source_revision"})
			if pending {
				rows.AddRow("ac", 3).AddRow("ad", 2)
			}
			mock.ExpectQuery(regexp.QuoteMeta("SELECT trace_id,source_revision FROM `test_trace_sources` WHERE org_id=? AND space_id=? AND dirty=TRUE AND scope_valid=TRUE AND trace_id>? ORDER BY trace_id LIMIT ?")).
				WithArgs(supplementTestOrg, "space", after, 2).WillReturnRows(rows)
			if !pending {
				mock.ExpectQuery("SELECT s.trace_id,s.source_revision .*LEFT JOIN .*projection_context.*ORDER BY BINARY s.trace_id").
					WithArgs(supplementTestOrg, "space", strings.Repeat("a", 64), "ef", 2).
					WillReturnRows(sqlmock.NewRows([]string{"trace_id", "source_revision"}).AddRow("ff", 1))
			}
			mock.ExpectCommit()
		})
		require.Equal(t, http.StatusOK, response.Code)
		var body struct {
			Data map[string]any `json:"data"`
		}
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
		require.Equal(t, pending, body.Data["has_more"])
		require.Len(t, body.Data["data"], 1)
		if pending {
			require.Equal(t, true, body.Data["pending_only"])
			require.Equal(t, "ac", body.Data["next_cursor"])
		} else {
			require.NotContains(t, body.Data, "pending_only")
			require.Equal(t, "ff", body.Data["next_cursor"])
		}
	}
}

func TestPendingCursorRejectsInvalidInputAndRespectsSuspension(t *testing.T) {
	for _, suffix := range []string{"&pending_after_trace_id=xyz", "&pending_after_trace_id=&pending_after_trace_id=1"} {
		response := runDirtySupplementRequest(t, suffix, func(sqlmock.Sqlmock) {})
		require.Equal(t, http.StatusBadRequest, response.Code)
	}
	response := runDirtySupplementRequest(t, "&pending_after_trace_id=", func(mock sqlmock.Sqlmock) {
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, false, false)
		mock.ExpectRollback()
	})
	require.Equal(t, http.StatusOK, response.Code)
	require.Contains(t, response.Body.String(), `"supported":false`)
}
