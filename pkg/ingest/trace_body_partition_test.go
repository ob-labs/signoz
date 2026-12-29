package ingest

import (
	"context"
	"crypto/sha256"
	"math"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestBodyTrialUTC(t *testing.T) {
	midnight := uint64(time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC).UnixNano())
	require.Equal(t, "1970-01-01", spanDay(0))
	require.Equal(t, "2026-12-12", spanDay(midnight-1))
	require.Equal(t, "2026-12-13", spanDay(midnight))
	require.Equal(t, "2554-07-21", spanDay(math.MaxUint64))
	db, m, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	first := time.Date(2026, 12, 13, 7, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))
	last := first.Add(24 * time.Hour)
	for _, tc := range []struct {
		prefix string
		a, b   time.Time
	}{
		{"trial", first, first.Add(time.Minute)}, {"trial", last, first}, {"bad-prefix", first, last}, {"trial", time.Time{}, last}, {"trial", first, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
	} {
		require.ErrorIs(t, CreateDatedBodyTrial(ctx, db, tc.prefix, tc.a, tc.b, true), ErrBodyUnavailable)
	}
	m.ExpectExec("CREATE TABLE .*trial_trace_body_blocks_day.*span_day DATE NOT NULL.*PARTITION BY RANGE COLUMNS.*2026-12-12.*'cold'.*2026-12-13.*'auto'.*MAXVALUE.*'hot'").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec("CREATE TABLE .*trial_trace_body_views_day").WillReturnResult(sqlmock.NewResult(0, 0))
	require.NoError(t, CreateDatedBodyTrial(ctx, db, "trial", first, last, true))
	require.NoError(t, m.ExpectationsWereMet())
}

func TestBodyDatedBlockCannotFallBackOnWrongDay(t *testing.T) {
	for _, present := range []bool{true, false} {
		db, m, err := sqlmock.New()
		require.NoError(t, err)
		m.ExpectBegin()
		key := sha256.Sum256([]byte("object"))
		data := []byte("block")
		digest := sha256.Sum256(data)
		rows := sqlmock.NewRows([]string{"ordinal", "data", "digest"})
		if present {
			rows.AddRow(0, data, digest[:])
		}
		m.ExpectQuery("SELECT ordinal,LEFT.*trial_trace_body_blocks_day.*WHERE object_id=\\? AND span_day=\\? ORDER BY ordinal LIMIT \\?").WithArgs(shadowChunkBytes+1, key[:], "2026-12-12", 2).WillReturnRows(rows)
		m.ExpectRollback()
		tx, err := db.Begin()
		require.NoError(t, err)
		body, err := readBodyObject(context.Background(), tx, "trial", "2026-12-12", key, int64(len(data)), digest[:])
		if present {
			require.NoError(t, err)
			require.Equal(t, string(data), body)
		} else {
			require.ErrorIs(t, err, ErrBodyUnavailable)
			require.Empty(t, body)
		}
		require.NoError(t, tx.Rollback())
		m.ExpectClose()
		require.NoError(t, db.Close())
		require.NoError(t, m.ExpectationsWereMet())
	}
}
