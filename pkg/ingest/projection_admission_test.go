package ingest

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProjectionWriterQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release, err := AdmitProjectionWriter(t.Context(), testLogger(), "publish")
		require.NoError(t, err)
		order := make(chan string, 3)
		enqueue := func(ctx context.Context, name string) {
			go func() {
				done, err := AdmitProjectionWriter(ctx, testLogger(), name)
				if err != nil {
					order <- err.Error()
					return
				}
				defer done()
				order <- name
			}()
			synctest.Wait()
		}
		enqueue(t.Context(), "ingest")
		ctx, cancel := context.WithCancel(t.Context())
		enqueue(ctx, "canceled")
		enqueue(t.Context(), "next chunk")
		cancel()
		synctest.Wait()
		require.Equal(t, context.Canceled.Error(), <-order)
		time.Sleep(18 * time.Second)
		require.Empty(t, order)
		release()
		require.Equal(t, "ingest", <-order)
		require.Equal(t, "next chunk", <-order)
	})
}
