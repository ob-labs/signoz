package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestBodyPairMissingLedgerStillRequiresDeletionAndSourceProof(t *testing.T) {
	s := BodySpan{Prefix: "trial", Org: "org", Space: "trusted-space", Agent: "agent-a", User: "user-1", Product: "prod-a", Trace: w1TestTraceID('A'), Span: "0102030405060708"}
	const stamp = `{"aivision.org.id":"org","aivision.space.id":"trusted-space","aivision.agent.id":"agent-a","aivision.agent.product":"prod-a","aivision.user.id":"user-1"}`
	for _, test := range []struct {
		name string
		want error
	}{
		{"not prepared", ErrBodyNotPrepared}, {"timeout", context.DeadlineExceeded}, {"missing gate table", ErrBodyUnavailable}, {"blocked", ErrBodyUnavailable}, {"foreign owner", ErrBodyUnavailable}, {"deleted", ErrBodyUnavailable}, {"different stamp", ErrBodyUnavailable},
		{"dated orphan", ErrBodyUnavailable}, {"partial layout", ErrBodyUnavailable}, {"lookup interrupted", context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT write_revision").WillReturnError(sql.ErrNoRows)
			gate := mock.ExpectQuery("SELECT gate_request")
			switch test.name {
			case "timeout":
				gate.WillReturnError(context.DeadlineExceeded)
			case "missing gate table":
				gate.WillReturnError(&mysql.MySQLError{Number: 1146})
			case "blocked":
				gate.WillReturnRows(sqlmock.NewRows([]string{"gate_request"}).AddRow("deleting"))
				mock.ExpectQuery("SELECT phase,LEFT").WillReturnError(sql.ErrNoRows)
			default:
				gate.WillReturnRows(sqlmock.NewRows([]string{"gate_request"}).AddRow(""))
				owner := mock.ExpectQuery("SELECT provenance")
				if test.name == "foreign owner" {
					owner.WillReturnRows(sqlmock.NewRows([]string{"provenance"}).AddRow(`{"source_id":"source","native":true,"owners":["other"]}`))
				} else {
					owner.WillReturnError(sql.ErrNoRows)
					row := mock.ExpectQuery("SELECT CASE WHEN OCTET_LENGTH.*NOT EXISTS.*trace_delete_markers")
					switch test.name {
					case "deleted":
						row.WillReturnError(sql.ErrNoRows)
					case "different stamp":
						row.WillReturnRows(sqlmock.NewRows([]string{"resource"}).AddRow(strings.Replace(stamp, "user-1", "user-2", 1)))
					default:
						row.WillReturnRows(sqlmock.NewRows([]string{"resource"}).AddRow(stamp))
						for _, suffix := range []string{"views", "blocks", "views_day", "blocks_day"} {
							probe := mock.ExpectQuery("SELECT 1 FROM .*trial_trace_body_"+suffix+"` WHERE").
								WithArgs(s.Org, s.Space, s.Trace, s.Span)
							if suffix != "blocks_day" {
								probe.WillReturnError(sql.ErrNoRows)
								continue
							}
							switch test.name {
							case "dated orphan":
								probe.WillReturnRows(sqlmock.NewRows([]string{"one"}).AddRow(1))
							case "partial layout":
								probe.WillReturnError(&mysql.MySQLError{Number: 1146})
							case "lookup interrupted":
								probe.WillReturnError(context.DeadlineExceeded)
							default:
								probe.WillReturnError(sql.ErrNoRows)
							}
						}
					}
				}
			}
			mock.ExpectRollback()
			tx, err := db.Begin()
			require.NoError(t, err)
			a, p, err := ReadBodyPair(context.Background(), tx, s)
			require.ErrorIs(t, err, test.want)
			if test.name == "timeout" {
				require.NotErrorIs(t, err, ErrBodyUnavailable)
				require.NotErrorIs(t, err, ErrBodyNotPrepared)
			}
			require.Empty(t, a)
			require.Empty(t, p)
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBodyPairMeasurementStopsOnDeniedScope(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	s := BodySpan{Prefix: "trial", Org: "org", Space: "trusted-space", Agent: "agent-a", User: "user-1", Product: "prod-a", Trace: w1TestTraceID('A'), Span: "0102030405060708"}
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT write_revision").WillReturnRows(
		sqlmock.NewRows([]string{"write_revision", "agent_uuid", "user_id", "agent_product"}).
			AddRow(1, s.Agent, "other", s.Product))
	mock.ExpectRollback()
	tx, err := db.Begin()
	require.NoError(t, err)
	// Reuse a sample from a previous request. A refused read must not
	// report stale timings for work it was never authorized to perform.
	times := BodyReadTimings{Scope: -1, Source: 1, Hash: 1, Views: 1, Blocks: 1, Extract: 1}
	a, p, err := ReadBodyPairMeasured(context.Background(), tx, s, &times)
	require.ErrorIs(t, err, ErrBodyUnavailable)
	require.Empty(t, a)
	require.Empty(t, p)
	require.Positive(t, times.Scope)
	require.Equal(t, BodyReadTimings{Scope: times.Scope}, times)
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBodyObjectRequiresCompleteVerifiedSequence(t *testing.T) {
	first := bytes.Repeat([]byte("q"), shadowChunkBytes)
	last := []byte("tail")
	digest := sha256.Sum256(append(bytes.Clone(first), last...))
	startSum, endSum := sha256.Sum256(first), sha256.Sum256(last)
	for _, name := range []string{"valid", "missing table", "gap", "partial", "extra", "corrupt", "rehashed corruption"} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			q := mock.ExpectQuery("SELECT ordinal,LEFT.*trace_body_blocks.*ORDER BY ordinal")
			rows := sqlmock.NewRows([]string{"ordinal", "data", "digest"}).AddRow(0, first, startSum[:])
			switch name {
			case "missing table":
				q.WillReturnError(&mysql.MySQLError{Number: 1146})
			case "gap":
				q.WillReturnRows(rows.AddRow(2, last, endSum[:]))
			case "partial":
				q.WillReturnRows(rows)
			case "extra":
				q.WillReturnRows(rows.AddRow(1, last, endSum[:]).AddRow(2, last, endSum[:]))
			case "corrupt":
				q.WillReturnRows(rows.AddRow(1, []byte("xxxx"), endSum[:]))
			case "rehashed corruption":
				changed := sha256.Sum256([]byte("xxxx"))
				q.WillReturnRows(rows.AddRow(1, []byte("xxxx"), changed[:]))
			default:
				q.WillReturnRows(rows.AddRow(1, last, endSum[:]))
			}
			mock.ExpectRollback()
			tx, err := db.Begin()
			require.NoError(t, err)
			data, err := readBodyObject(context.Background(), tx, "trial", "", [32]byte{}, int64(len(first)+len(last)), digest[:])
			if name == "valid" {
				require.NoError(t, err)
				require.Equal(t, string(first)+string(last), data)
			} else {
				require.ErrorIs(t, err, ErrBodyUnavailable)
				require.Empty(t, data)
			}
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOceanBaseBodyPairService(t *testing.T) {
	db, router, cfg := w1IntegrationRouter(t, true)
	ctx := context.Background()
	in := w1Fixture("AB")
	in.ResourceSpans().At(0).Resource().Attributes().PutStr(trustedOrgIDKey, "org")
	in.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().PutStr("text", strings.Repeat("测试😀", 20000))
	require.Zero(t, postW1Fixture(t, router, in, true).PartialSuccess().RejectedSpans())
	a := BodySpan{Prefix: cfg.TablePrefix, Org: "org", Space: "trusted-space", Agent: "agent-a", User: "user-1", Product: "prod-a", Trace: w1TestTraceID('A'), Span: "0102030405060708"}
	b := a
	b.Trace = w1TestTraceID('B')
	raw := spansTable(a.Prefix)
	read := func(s BodySpan, want error) {
		t.Helper()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		require.NoError(t, err)
		defer tx.Rollback()
		var times BodyReadTimings
		attrs, payload, err := ReadBodyPairMeasured(ctx, tx, s, &times)
		if want != nil {
			require.ErrorIs(t, err, want)
			require.Empty(t, attrs)
			require.Empty(t, payload)
			require.Zero(t, times.Blocks)
			require.Zero(t, times.Extract)
			return
		}
		require.NoError(t, err)
		require.Positive(t, times.Scope)
		require.Positive(t, times.Source)
		require.Positive(t, times.Hash)
		require.Positive(t, times.Views)
		require.Positive(t, times.Blocks)
		if s.Trace == a.Trace {
			require.Positive(t, times.Extract)
		} else {
			require.Zero(t, times.Extract)
		}
		var x, y string
		require.NoError(t, tx.QueryRow("SELECT attributes,payload FROM "+raw+" WHERE trace_id=? AND span_id=?", s.Trace, s.Span).Scan(&x, &y))
		require.Equal(t, x, attrs)
		require.Equal(t, y, payload)
	}
	read(a, ErrBodyNotPrepared)
	require.NoError(t, CreateBodyTrial(ctx, db, a.Prefix))
	read(a, ErrBodyNotPrepared)
	// Change the embedded field key without changing the charged byte count.
	// A resource-only edit would leave the shared attributes window intact.
	_, err := db.Exec("UPDATE "+raw+" SET payload=REPLACE(payload,?,?) WHERE trace_id=?", attrPrefix, `{"Attributes":`, b.Trace)
	require.NoError(t, err)
	require.NoError(t, PublishBodyTrial(ctx, db, a))
	require.NoError(t, PublishBodyTrial(ctx, db, b))
	read(a, nil)
	read(b, nil)
	wrong := a
	wrong.User = "USER-1"
	read(wrong, ErrBodyUnavailable)
	_, err = db.Exec("UPDATE "+raw+" SET payload=REPLACE(payload,'测试','试测') WHERE trace_id=?", a.Trace)
	require.NoError(t, err)
	read(a, ErrBodyUnavailable)
	read(b, nil)
	_, err = db.Exec("INSERT INTO "+tableName(a.Prefix, markerDeletionTable)+" (org_id,space_id,trace_id,agent_id) VALUES('org','trusted-space',?,'agent-a')", b.Trace)
	require.NoError(t, err)
	read(b, ErrBodyUnavailable)
}
