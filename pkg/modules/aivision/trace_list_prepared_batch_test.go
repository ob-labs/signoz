package aivision

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestPreparedLeaseUsesOnlyCleanCurrentProjections(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		mixed bool
	}{
		{"old_worker", 25, false},
		{"all_dirty", 100, false},
		{"one_reusable", 100, true},
		{"idle_worker", 0, false},
		{"over_limit", 101, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			h := &handler{backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}}
			p := validPreparedRequest()
			id := strings.Repeat("b", 64)
			if tc.limit <= 100 {
				mock.ExpectBegin()
				expectProjectionMaintenance(mock, true, true)
				jobs := sqlmock.NewRows([]string{"query_id"})
				if tc.limit > 0 {
					jobs.AddRow(id)
				}
				mock.ExpectQuery("SELECT query_id FROM .* FOR UPDATE").WillReturnRows(jobs)
				if tc.limit == 0 {
					mock.ExpectRollback()
				} else {
					mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(p, "preparing", 500, 0, 0, time.Now().Unix()+900))
					mock.ExpectExec("UPDATE .*trace_list_jobs.* SET lease_token").WillReturnResult(sqlmock.NewResult(0, 1))
					rows := sqlmock.NewRows([]string{"trace_id", "source_revision", "reusable_id"})
					for i := 0; i < tc.limit; i++ {
						key := fmt.Sprintf("%032x", i)
						if tc.mixed && i == 1 {
							rows.AddRow(key, 2, key)
						} else {
							rows.AddRow(key, 2, nil)
						}
					}
					mock.ExpectQuery("SELECT r.trace_id,r.source_revision,CASE WHEN s.dirty=FALSE AND s.scope_valid=TRUE THEN s.trace_id END AS reusable_id,.*AS obsolete .*prepared=FALSE.*LIMIT .*LEFT JOIN .*s.source_revision=r.source_revision AND s.org_id=.*BINARY s.user_id=.*BINARY s.agent_product=.*ORDER").
						WithArgs("org", "space", id, tc.limit, "org", "space", int64(200000000), int64(100000000), "owner", "product").WillReturnRows(rows)
					if tc.mixed {
						expectProjectionSummaryCapability(mock)
						mock.ExpectQuery("SELECT p.trace_id,OCTET_LENGTH.*s.dirty=FALSE").
							WithArgs("org", "space", p.ProjectionContext, "owner", "product", int64(100000000), int64(200000000), fmt.Sprintf("%032x", 1), int64(2)).
							WillReturnRows(sqlmock.NewRows([]string{"trace_id", "size"}))
					}
					mock.ExpectCommit()
				}
			}
			req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/list-work?space_id=space&worker_id=worker&projection_context=%s&limit=%d", p.ProjectionContext, max(1, tc.limit)), nil)
			got, err := h.traceListPreparedAction(req, context.Background(), "org", "list-work")
			if tc.limit > 100 {
				require.ErrorContains(t, err, "invalid prepared worker request")
			} else {
				require.NoError(t, err)
				envelope := got.(map[string]any)
				require.Equal(t, 100, envelope["max_items"])
				if tc.limit == 0 {
					require.Nil(t, envelope["job"])
				} else {
					rows := envelope["job"].(map[string]any)["candidates"].([]map[string]any)
					require.Len(t, rows, tc.limit)
					for i, candidate := range rows {
						require.Equal(t, map[string]any{"trace_id": fmt.Sprintf("%032x", i), "source_revision": int64(2)}, candidate)
					}
				}
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPreparedBatchPublishUpdatesPendingRowsAtomically(t *testing.T) {
	for _, updated := range []int64{99, 98} {
		t.Run(fmt.Sprintf("updated_%d", updated), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			id := strings.Repeat("b", 64)
			req := traceListPublishRequest{SpaceID: "space", QueryID: id, LeaseToken: "token", MaintenanceGeneration: 1}
			revisions := sqlmock.NewRows([]string{"trace_id", "revision", "prepared", "current"})
			totalBytes := int64(500)
			var values []driver.Value
			for i := 0; i < 100; i++ {
				row := traceListPreparedRow{TraceID: fmt.Sprintf("%032x", i), SourceRevision: int64(i + 1)}
				if i == 1 {
					row = validPreparedRow()
					row.SortKey = "00ff8000"
				}
				req.Rows = append(req.Rows, row)
				revisions.AddRow(row.TraceID, row.SourceRevision, i == 0, row.SourceRevision)
				if i == 0 {
					continue // replayed row must not consume bytes twice
				}
				raw, err := json.Marshal(row)
				require.NoError(t, err)
				facets, err := json.Marshal(row.Facets)
				require.NoError(t, err)
				canonical := string(row.Row)
				if canonical == "" {
					canonical = "{}"
				}
				totalBytes += int64(len(raw))
				values = append(values, row.TraceID, row.SourceRevision, row.Eligible, row.Matches, row.SortKey, canonical, string(facets), len(raw))
			}
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, true)
			mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(preparedJobRows(validPreparedRequest(), "preparing", 101, 1, 500, time.Now().Unix()+900))
			mock.ExpectQuery("SELECT r.trace_id,r.source_revision,r.prepared,s.source_revision").WillReturnRows(revisions)
			mock.ExpectExec("UPDATE .*trace_list_rows.* r JOIN .* UNION ALL SELECT .*v.source_revision=r.source_revision.*r.sort_key=UNHEX.*WHERE r.org_id=.*AND r.space_id=.*AND r.query_id=.*AND r.prepared=FALSE").
				WithArgs(append(values, "org", "space", id)...).WillReturnResult(sqlmock.NewResult(0, updated))
			if updated == 99 {
				mock.ExpectExec("UPDATE .*trace_list_jobs.* SET state").WithArgs("preparing", "", 0, 100, totalBytes, sqlmock.AnyArg(), sqlmock.AnyArg(), "org", "space", id).WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			got, err := s.traceListPublish(context.Background(), "org", req)
			require.NoError(t, err)
			if updated == 99 {
				require.Equal(t, true, got.(map[string]any)["published"])
			} else {
				require.Equal(t, readModelUnsupported("source_revision_changed"), got)
			}
			req.Rows = append(req.Rows, traceListPreparedRow{TraceID: "def", SourceRevision: 1})
			_, err = s.traceListPublish(context.Background(), "org", req)
			require.ErrorContains(t, err, "invalid prepared publication")
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
