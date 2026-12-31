package aivision

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func publicationItems(count int) []traceProjection {
	result := make([]traceProjection, 0, count)
	for i := 1; i <= count; i++ {
		p := validProjection()
		p.TraceID = fmt.Sprintf("%032x", i)
		p.UserID = "owner"
		p.AgentProduct = "product"
		p.Row = json.RawMessage(fmt.Sprintf(`{"trace_id":%q,"start_time_unix_nano":"100000000"}`, p.TraceID))
		result = append(result, p)
	}
	return result
}

func expectPublicationSource(mock sqlmock.Sqlmock, p traceProjection, revision int64) {
	mock.ExpectQuery("SELECT source_revision,user_id,agent_product,scope_valid").WithArgs("org", p.SpaceID, p.TraceID).WillReturnRows(sqlmock.NewRows([]string{"revision", "user", "product", "valid"}).AddRow(revision, "owner", "product", true))
}
func expectPublicationWrite(mock sqlmock.Sqlmock, p traceProjection, failure error) {
	write := mock.ExpectExec("INSERT INTO .*trace_projections")
	if failure != nil {
		write.WillReturnError(failure)
		return
	}
	write.WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("UPDATE .*trace_sources.* SET dirty=FALSE").WithArgs("org", p.SpaceID, p.TraceID, p.SourceRevision).WillReturnResult(sqlmock.NewResult(0, 1))
}
func expectPublicationChunk(mock sqlmock.Sqlmock, items []traceProjection) {
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	if len(items) == 1 {
		expectPublicationSource(mock, items[0], items[0].SourceRevision)
		expectPublicationWrite(mock, items[0], nil)
	} else {
		rows := sqlmock.NewRows([]string{"space_id", "trace_id", "revision", "user", "product", "valid", "dirty"})
		insertArgs := make([]driver.Value, 0, len(items)*28)
		updateArgs := make([]driver.Value, 0, 1+len(items)*3)
		updateArgs = append(updateArgs, "org")
		for _, p := range items {
			rows.AddRow(p.SpaceID, p.TraceID, p.SourceRevision, "owner", "product", true, true)
			insertArgs = append(insertArgs,
				"org", p.SpaceID, p.TraceID, p.SourceRevision, p.SemanticsVersion, p.ProjectionContext,
				sqlmock.AnyArg(), sqlmock.AnyArg(), p.AgentUUID, p.AgentProduct, p.UserID, p.Period,
				p.Duration, p.Status, p.NodeCount, p.Environment, p.Scene, sqlmock.AnyArg(),
				p.Username, p.SessionID, p.Name, p.Model, p.SearchText, p.InputText,
				p.OutputText, sqlmock.AnyArg(), string(p.Row), string(p.Preview),
			)
			updateArgs = append(updateArgs, p.SpaceID, p.TraceID, p.SourceRevision)
		}
		mock.ExpectQuery("SELECT space_id,trace_id,source_revision,user_id,agent_product,scope_valid,dirty").WillReturnRows(rows)
		mock.ExpectExec("INSERT INTO .*trace_projections").WithArgs(insertArgs...).WillReturnResult(sqlmock.NewResult(0, int64(len(items))))
		mock.ExpectExec("UPDATE .*trace_sources.* SET dirty=FALSE").WithArgs(updateArgs...).WillReturnResult(sqlmock.NewResult(0, int64(len(items))))
	}
	mock.ExpectCommit()
}

func TestPublicationBatchCommitsAtMost25AndReturnsOrderedReceipts(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	items := publicationItems(26)
	expectPublicationChunk(mock, items[:25])
	expectPublicationChunk(mock, items[25:])
	value, err := s.publishTraceBatch(context.Background(), "org", items)
	require.NoError(t, err)
	data := value.(map[string]any)["data"].([]any)
	require.Len(t, data, 26)
	for i, p := range items {
		r := data[i].(map[string]any)
		require.Equal(t, p.TraceID, r["trace_id"])
		require.Equal(t, true, r["published"])
		require.EqualValues(t, 1, r["source_revision"])
		require.EqualValues(t, 1, r["maintenance_generation"])
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPublicationBatchObservesEmergencyOffBetweenChunks(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	items := publicationItems(26)
	expectPublicationChunk(mock, items[:25])
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, false, true)
	mock.ExpectRollback()
	value, err := s.publishTraceBatch(context.Background(), "org", items)
	require.NoError(t, err)
	data := value.(map[string]any)["data"].([]any)
	require.Len(t, data, 26)
	require.Equal(t, true, data[24].(map[string]any)["published"])
	require.Equal(t, map[string]any{"supported": false, "reason": "projection_maintenance_unavailable", "trace_id": items[25].TraceID}, data[25])
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPublicationBatchFailureRollsBackCurrentChunkAndKeepsEarlierCommit(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	items := publicationItems(27)
	expectPublicationChunk(mock, items[:25])
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	rows := sqlmock.NewRows([]string{"space_id", "trace_id", "revision", "user", "product", "valid", "dirty"}).
		AddRow(items[25].SpaceID, items[25].TraceID, 1, "owner", "product", true, true).
		AddRow(items[26].SpaceID, items[26].TraceID, 1, "owner", "product", true, true)
	mock.ExpectQuery("SELECT space_id,trace_id,source_revision,user_id,agent_product,scope_valid,dirty").WillReturnRows(rows)
	failure := errors.New("publication row write failed")
	mock.ExpectExec("INSERT INTO .*trace_projections").WillReturnError(failure)
	mock.ExpectRollback()
	value, err := s.publishTraceBatch(context.Background(), "org", items)
	require.ErrorIs(t, err, failure)
	require.Nil(t, value, "rolled-back chunk must not return tentative successes")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPublicationBatchKeepsMixedPerTraceCASAndScopeReceipts(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	items := publicationItems(5)
	items[1].MaintenanceGeneration = 2
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	// Item1's old generation is rejected before source access; item2 is stale; item3 is missing; item4 has wrong owner.
	rows := sqlmock.NewRows([]string{"space_id", "trace_id", "revision", "user", "product", "valid", "dirty"}).
		AddRow(items[0].SpaceID, items[0].TraceID, 1, "owner", "product", true, true).
		AddRow(items[2].SpaceID, items[2].TraceID, 2, "owner", "product", true, true).
		AddRow(items[4].SpaceID, items[4].TraceID, 1, "other-owner", "product", true, true)
	mock.ExpectQuery("SELECT space_id,trace_id,source_revision,user_id,agent_product,scope_valid,dirty").WillReturnRows(rows)
	mock.ExpectExec("INSERT INTO .*trace_projections").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("UPDATE .*trace_sources.* SET dirty=FALSE").WithArgs("org", items[0].SpaceID, items[0].TraceID, items[0].SourceRevision).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	value, err := s.publishTraceBatch(context.Background(), "org", items)
	require.NoError(t, err)
	data := value.(map[string]any)["data"].([]any)
	require.Len(t, data, 5)
	require.Equal(t, true, data[0].(map[string]any)["published"])
	for i, reason := range []string{"maintenance_generation_changed", "source_revision_changed", "source_not_enrolled", "source_scope_unprojectable"} {
		require.Equal(t, map[string]any{"supported": false, "reason": reason, "trace_id": items[i+1].TraceID}, data[i+1])
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPublicationBatchCommitFailureNeverReturnsTentativeSuccess(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	items := publicationItems(2)
	mock.ExpectBegin()
	expectProjectionMaintenance(mock, true, true)
	rows := sqlmock.NewRows([]string{"space_id", "trace_id", "revision", "user", "product", "valid", "dirty"}).
		AddRow(items[0].SpaceID, items[0].TraceID, 1, "owner", "product", true, true).
		AddRow(items[1].SpaceID, items[1].TraceID, 1, "owner", "product", true, true)
	mock.ExpectQuery("SELECT space_id,trace_id,source_revision,user_id,agent_product,scope_valid,dirty").WillReturnRows(rows)
	mock.ExpectExec("INSERT INTO .*trace_projections").WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec("UPDATE .*trace_sources.* SET dirty=FALSE").WillReturnResult(sqlmock.NewResult(0, 2))
	failure := errors.New("publication commit failed")
	mock.ExpectCommit().WillReturnError(failure)
	value, err := s.publishTraceBatch(context.Background(), "org", items)
	require.ErrorIs(t, err, failure)
	require.Nil(t, value)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPublicationBatchRemoteChunkReacquiresFence(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_PUBLISH_CHUNK_SIZE", "4")
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
	items := publicationItems(9)
	expectPublicationChunk(mock, items[:4])
	expectPublicationChunk(mock, items[4:8])
	expectPublicationChunk(mock, items[8:])
	value, err := s.publishTraceBatch(context.Background(), "org", items)
	require.NoError(t, err)
	require.Len(t, value.(map[string]any)["data"], 9)
	require.NoError(t, mock.ExpectationsWereMet())
}
