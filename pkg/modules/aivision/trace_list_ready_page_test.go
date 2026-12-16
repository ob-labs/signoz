package aivision

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestPreparedRequestReadsCurrentPageWithoutWriteAdmission(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	h := &handler{backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}}
	p := validPreparedRequest()
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	id, err := traceListQueryID(p)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, "/list-prepare", bytes.NewReader(raw))
	req.Header.Set("X-AIVision-Prepared-Page", "2")
	req.Header.Set("X-AIVision-Prepared-Limit", "2")
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, false)
	mock.ExpectQuery("SELECT request_json,state,reason").WithArgs("org", "space", id).WillReturnRows(preparedJobRows(p, "ready", 4, 4, 1000, time.Now().Unix()+900))
	mock.ExpectQuery("SELECT COUNT.*trace_sources").WillReturnRows(sqlmock.NewRows([]string{"total"}).AddRow(4))
	mock.ExpectQuery("SELECT COUNT.*trace_list_rows").WillReturnRows(sqlmock.NewRows([]string{"changed"}).AddRow(0))
	mock.ExpectQuery("SELECT complete FROM .*trace_projection_coverage").WithArgs("org", "space").WillReturnRows(sqlmock.NewRows([]string{"complete"}).AddRow(true))
	mock.ExpectQuery("SELECT COALESCE.*SUM.*matches_query").WithArgs("org", "space", id).WillReturnRows(sqlmock.NewRows([]string{"total", "eligible", "prepared", "bytes", "partial", "unknown"}).AddRow(3, 4, 4, 100, 0, 0))
	mock.ExpectQuery("SELECT row_json,source_revision.*LIMIT .* OFFSET").WithArgs("org", "space", id, 2, 2).WillReturnRows(sqlmock.NewRows([]string{"row_json", "source_revision"}).AddRow(string(validPreparedRow().Row), 1))
	mock.ExpectQuery("SELECT facets_json FROM .*trace_list_rows.*matches_query=TRUE").WithArgs("org", "space", id).WillReturnRows(sqlmock.NewRows([]string{"facets_json"}).AddRow(`{"env":["dev"],"tags":["z","a"]}`).AddRow(`{"env":["Dev"],"tags":["a"]}`).AddRow(`{"env":["dev"],"scene":["scene"]}`))
	mock.ExpectCommit()

	result, err := h.traceListPreparedAction(req, context.Background(), "org", "list-prepare")
	require.NoError(t, err)
	page := result.(map[string]any)
	require.Equal(t, id, page["query_id"])
	require.Len(t, page["data"], 1)
	require.Equal(t, 2, page["meta"].(map[string]any)["page"])
	require.Equal(t, nativeFacets{
		"env":      {{Value: "Dev", Count: 1}, {Value: "dev", Count: 2}},
		"scene":    {{Value: "scene", Count: 1}},
		"username": {},
		"tags":     {{Value: "a", Count: 2}, {Value: "z", Count: 1}},
	}, page["facets"])
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPreparedPagePreferenceNeverServesStaleData(t *testing.T) {
	for _, reason := range []string{"expired", "incomplete_coverage", "revised", "missing"} {
		t.Run(reason, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			h := &handler{backend: &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}}
			p := validPreparedRequest()
			raw, err := json.Marshal(p)
			require.NoError(t, err)
			req := httptest.NewRequest(http.MethodPost, "/list-prepare", bytes.NewReader(raw))
			req.Header.Set("X-AIVision-Prepared-Page", "1")
			req.Header.Set("X-AIVision-Prepared-Limit", "10")
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, true, false)
			expiry := time.Now().Unix() + 900
			if reason == "expired" {
				expiry -= 1000
			}
			jobs := preparedJobRows(p, "ready", 1, 1, 1000, expiry)
			if reason == "missing" {
				jobs = sqlmock.NewRows([]string{"request_json"})
			}
			mock.ExpectQuery("SELECT request_json,state,reason").WillReturnRows(jobs)
			if reason == "incomplete_coverage" || reason == "revised" {
				mock.ExpectQuery("SELECT COUNT.*trace_sources").WillReturnRows(sqlmock.NewRows([]string{"total"}).AddRow(1))
				changed := 0
				if reason == "revised" {
					changed = 1
				}
				mock.ExpectQuery("SELECT COUNT.*trace_list_rows").WillReturnRows(sqlmock.NewRows([]string{"changed"}).AddRow(changed))
				if reason == "incomplete_coverage" {
					mock.ExpectQuery("SELECT complete FROM .*trace_projection_coverage").WillReturnRows(sqlmock.NewRows([]string{"complete"}).AddRow(false))
				}
			}
			mock.ExpectRollback()
			// The regular, fenced preparation must run on a miss. Simulate a
			// maintenance pause before it can refresh the job.
			mock.ExpectBegin()
			expectProjectionMaintenance(mock, false, true)
			mock.ExpectRollback()
			result, err := h.traceListPreparedAction(req, context.Background(), "org", "list-prepare")
			require.NoError(t, err)
			require.Equal(t, "projection_maintenance_unavailable", result.(map[string]any)["reason"])
			require.NotContains(t, result.(map[string]any), "data")
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPreparedFacetAggregationHonorsBothBounds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		matches int
		bytes   int64
		values  int
		stream  bool
	}{
		{"stream", 1024, 512 << 10, 499, true},
		{"stream-limit", 1024, 512 << 10, 500, true},
		{"sql-rows", 1025, 512 << 10, 499, false},
		{"sql-size", 1024, (512 << 10) + 1, 500, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			tags := make([]string, tc.values)
			for i := range tags {
				tags[i] = strconv.Itoa(i)
			}
			if tc.stream {
				raw, err := json.Marshal(map[string][]string{"tags": tags, "env": {"prod"}})
				require.NoError(t, err)
				mock.ExpectQuery("SELECT facets_json FROM prepared").WillReturnRows(sqlmock.NewRows([]string{"facets_json"}).AddRow(raw))
			} else {
				for _, key := range []string{"env", "scene", "username", "tags"} {
					rows := sqlmock.NewRows([]string{"value", "count"})
					if key == "env" {
						rows.AddRow("prod", int64(1))
					}
					if key == "tags" {
						slices.Sort(tags)
						for _, value := range tags {
							rows.AddRow(value, int64(1))
						}
					}
					mock.ExpectQuery("SELECT j.value.*JSON_TABLE.*" + key).WillReturnRows(rows)
				}
			}
			mock.ExpectRollback()
			result, unavailable, err := traceListPageFacets(context.Background(), tx, "prepared", []any{"org", "space", "id"}, tc.matches, tc.bytes)
			require.NoError(t, tx.Rollback())
			require.NoError(t, err)
			require.Equal(t, []nativeFacetValue{{Value: "prod", Count: 1}}, result["env"])
			if tc.values == 500 {
				require.Equal(t, []string{"tags"}, unavailable)
				require.Empty(t, result["tags"])
			} else {
				require.Empty(t, unavailable)
				require.Len(t, result["tags"], 499)
				require.Equal(t, nativeFacetValue{Value: "10", Count: 1}, result["tags"][2])
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
