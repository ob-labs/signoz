package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Three reader slots in every mode. One additional connection publishes
// distinct historical Spans to the trial tables. Source rows stay frozen.
func compareReaderPools(ctx context.Context, t *testing.T, scope BodyCheck, writer, ordinary, large *sql.DB) {
	t.Helper()
	require.Len(t, scope.Items, 5)
	writer.SetMaxOpenConns(1)
	large.SetMaxOpenConns(1)
	chunks, views := newBodyTables(t, writer)
	setup := bodyTrial{writer, scope, chunks, views}
	var readers [4]bodyTrial
	var targets [4]bodyTarget
	for index, pin := range []BodyCheckItem{scope.Items[0], scope.Items[4], scope.Items[1], scope.Items[3]} {
		item := pin
		item.Field, item.SHA256 = "attributes", ""
		pair, err := commitPair(ctx, writer, scope, item, chunks, views, trialPivot)
		require.NoError(t, err)
		v := pair[0]
		if pin.Field == "payload" {
			v = pair[1]
		}
		require.Equal(t, pin, v.item)
		require.Equal(t, index < 2, v.direct)
		targets[index], _, err = setup.verify(ctx, v)
		require.NoError(t, err)
		if index >= 2 {
			targets[index].scratch = new([6]shadowChunk)
		}
		readers[index] = bodyTrial{ordinary, scope, chunks, views}
	}
	type wave struct {
		Start   int64
		Elapsed [4]int64
	}
	type sample struct {
		Round                 int
		Split, Writing        bool
		Commit                int64
		WaitCount, WaitMicros int64
		Waves                 []wave
	}
	type publication struct {
		pair    [2]packedBody
		elapsed int64
		err     error
	}
	var samples []sample
	var published []packedBody
	// Rotate each combination through every position. Each block gets
	// three unmeasured warmups. The clock includes pool wait and rollback.
	for round := 0; round < 4; round++ {
		for pos := 0; pos < 4; pos++ {
			mode := (pos + round) % 4
			row := sample{Round: round, Split: mode&1 != 0, Writing: mode&2 != 0}
			ordinary.SetMaxOpenConns(3)
			// The split mode also lowered the idle limit. Restore it to avoid
			// measuring a new connection in every subsequent shared wave.
			ordinary.SetMaxIdleConns(3)
			heavy := ordinary
			if row.Split {
				ordinary.SetMaxOpenConns(2)
				heavy = large
			}
			readers[2].db, readers[3].db = heavy, heavy
			one := func() (wave, error) {
				var w wave
				var ready, done sync.WaitGroup
				var errs [4]error
				var start time.Time
				ready.Add(4)
				done.Add(4)
				gate := make(chan struct{})
				for i := range readers {
					go func() {
						defer done.Done()
						ready.Done()
						<-gate
						_, _, errs[i] = readers[i].readFirst(ctx, targets[i], true)
						w.Elapsed[i] = time.Since(start).Microseconds()
					}()
				}
				ready.Wait()
				start = time.Now()
				close(gate)
				done.Wait()
				for _, err := range errs {
					if err != nil {
						return w, err
					}
				}
				return w, nil
			}
			for j := 0; j < 3; j++ {
				_, err := one()
				require.NoError(t, err)
			}
			before := ordinary.Stats()
			var start time.Time
			result := make(chan publication, 1)
			if row.Writing {
				item := scope.Items[1]
				item.Span = fmt.Sprintf("%016x", 2+len(published)/2)
				item.SHA256 = ""
				work, stop := context.WithTimeout(ctx, 20*time.Second)
				tx, err := writer.BeginTx(work, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
				if err != nil {
					stop()
					t.Fatal(err)
				}
				start = time.Now()
				go func() {
					defer stop()
					pair, e := publishBodyPair(work, tx, scope, item, chunks, views, trialPivot)
					if e == nil {
						e = tx.Commit()
					} else {
						_ = tx.Rollback()
					}
					result <- publication{pair, time.Since(start).Microseconds(), e}
				}()
			} else {
				start = time.Now()
			}
			var readErr error
			for j := 0; j < 32; j++ {
				since := time.Since(start).Microseconds()
				w, err := one()
				if err != nil {
					readErr = err
					break
				}
				w.Start = since
				row.Waves = append(row.Waves, w)
			}
			after := ordinary.Stats()
			row.WaitCount = after.WaitCount - before.WaitCount
			row.WaitMicros = (after.WaitDuration - before.WaitDuration).Microseconds()
			if row.Writing {
				written := <-result
				require.NoError(t, written.err)
				require.False(t, written.pair[0].direct)
				row.Commit = written.elapsed
				published = append(published, written.pair[:]...)
			}
			require.NoError(t, readErr)
			samples = append(samples, row)
		}
	}
	require.Len(t, published, 16)
	for _, v := range published {
		_, _, err := setup.verify(ctx, v)
		require.NoError(t, err)
	}
	raw, err := json.Marshal(samples)
	require.NoError(t, err)
	t.Logf("verified %d newly published fields, POOL_RESULT %s", len(published), raw)
}
