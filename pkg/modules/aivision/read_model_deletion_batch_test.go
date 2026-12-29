package aivision

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func expectDeletionBatch(mock sqlmock.Sqlmock, items []traceProjection, floors []int64, markers ...driver.Value) {
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	mock.ExpectExec("INSERT INTO .*trace_delete_agents").WithArgs("org", "s", "a").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT gate_request FROM .*trace_delete_agents.*FOR UPDATE").WithArgs("org", "s", "a").WillReturnRows(sqlmock.NewRows([]string{"gate"}).AddRow(""))
	rows := sqlmock.NewRows([]string{"org", "space", "trace", "provenance", "revision_floor"})
	var keys []driver.Value
	var names []string
	for i, p := range items {
		rows.AddRow("org", p.SpaceID, p.TraceID, "{}", floors[i])
		keys = append(keys, "org", p.SpaceID, p.TraceID)
		names = append(names, fmt.Sprintf("m%d", i))
	}
	mock.ExpectExec("INSERT INTO .*trace_delete_ownership").WithArgs(keys...).WillReturnResult(sqlmock.NewResult(0, int64(len(items))))
	mock.ExpectQuery("SELECT .*revision_floor FROM .* FOR UPDATE").WithArgs(keys...).WillReturnRows(rows)
	marked := sqlmock.NewRows(names)
	if len(markers) > 0 {
		marked.AddRow(markers...)
	}
	mock.ExpectQuery("SELECT .* FROM .*trace_delete_markers.* FOR UPDATE").WillReturnRows(marked)
}

func TestPublicationBatchDeletionChecksKeepPerTraceReceiptsAndCAS(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_PUBLISH_CHUNK_SIZE", "25")
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}, traceDeletionEnabled: true}
	items := publicationItems(6)
	items[0].MaintenanceGeneration = 2
	items[0].AgentUUID = "other" // stale generation must not reserve this Agent
	items[4].UserID = "unexpected"
	expectDeletionBatch(mock, items[1:], []int64{0, 2, 0, 0, 1}, true, false, false, false, false)
	// Neither the marker nor the stale floor may access the source. The
	// remaining targets still require an independent locked scope/revision CAS.
	expectPublicationSource(mock, items[3], 2)
	expectPublicationSource(mock, items[4], 1)
	expectPublicationSource(mock, items[5], 1)
	expectPublicationWrite(mock, items[5], nil)
	mock.ExpectCommit()
	result, err := s.publishTraceBatch(t.Context(), "org", items)
	require.NoError(t, err)
	data := result.(map[string]any)["data"].([]any)
	require.Len(t, data, len(items))
	for i, reason := range []string{"maintenance_generation_changed", "trace_deletion_fence_changed", "trace_deletion_fence_changed", "source_revision_changed", "source_scope_unprojectable"} {
		require.Equal(t, map[string]any{"supported": false, "reason": reason, "trace_id": items[i].TraceID}, data[i])
	}
	require.True(t, data[5].(map[string]any)["published"].(bool))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPublicationBatchDeletionLocksReacquiredAfterCommit(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_PUBLISH_CHUNK_SIZE", "1")
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}, traceDeletionEnabled: true}
	items := publicationItems(2)
	expectDeletionBatch(mock, items[:1], []int64{0})
	expectPublicationSource(mock, items[0], 1)
	expectPublicationWrite(mock, items[0], nil)
	mock.ExpectCommit()
	expectDeletionBatch(mock, items[1:], []int64{0})
	expectPublicationSource(mock, items[1], 1)
	failure := errors.New("second chunk failed")
	expectPublicationWrite(mock, items[1], failure)
	mock.ExpectRollback()
	result, err := s.publishTraceBatch(t.Context(), "org", items)
	require.ErrorIs(t, err, failure)
	require.Nil(t, result)
	require.NoError(t, mock.ExpectationsWereMet())
}
