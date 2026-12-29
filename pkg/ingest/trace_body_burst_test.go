package ingest

import (
	"context"
	"encoding/json"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Every wave has the same two ordinary operations. Launch the two large
// reads on the same barrier, and wait for all operations before continuing.
// The gated experiment includes queuing time and holds no SQL connection
// while waiting. No server scheduler or production limit is changed.
func (b bodyTrial) bursts(ctx context.Context, t *testing.T, selected []bodyTarget) {
	type wave struct{ SmallA, SmallB, Attr, Payload, Wall int64 }
	output := map[string][]wave{}
	type counters struct {
		Allocated uint64
		GC        uint32
	}
	work := map[string][]counters{}
	modes := []string{"control", "source", "packed", "gated", "reuse"}
	for round := 0; round < len(modes); round++ {
		for j := range modes {
			mode := modes[(round+j)%len(modes)]
			targets := []int{0, 4, 1, 3}
			if mode == "control" {
				targets = targets[:2]
			}
			// Only consecutive reads of the same field by one worker
			// may reuse chunk storage. Output pages remain caller-owned.
			stable := append([]bodyTarget(nil), selected...)
			if mode == "reuse" {
				for _, index := range targets[2:] {
					stable[index].scratch = new([6]shadowChunk)
				}
			}
			var before, after runtime.MemStats
			for k := -3; k < 75; k++ {
				if k == 0 {
					runtime.ReadMemStats(&before)
				}
				gate := make(chan struct{}, 1)
				start := make(chan struct{})
				var ready, done sync.WaitGroup
				ready.Add(len(targets))
				done.Add(len(targets))
				var elapsed [4]int64
				var errs [4]error
				var launched time.Time
				for worker, index := range targets {
					go func() {
						defer done.Done()
						ready.Done()
						<-start
						if mode == "gated" && worker >= 2 {
							gate <- struct{}{}
							defer func() { <-gate }()
						}
						_, _, errs[worker] = b.readFirst(ctx, stable[index], mode != "source" && mode != "control")
						elapsed[worker] = time.Since(launched).Microseconds()
					}()
				}
				ready.Wait()
				launched = time.Now()
				close(start)
				done.Wait()
				wall := time.Since(launched).Microseconds()
				for _, err := range errs {
					require.NoError(t, err)
				}
				if k >= 0 {
					output[mode] = append(output[mode], wave{elapsed[0], elapsed[1], elapsed[2], elapsed[3], wall})
				}
			}
			runtime.ReadMemStats(&after)
			work[mode] = append(work[mode], counters{after.TotalAlloc - before.TotalAlloc, after.NumGC - before.NumGC})
		}
	}
	memory, err := json.Marshal(work)
	require.NoError(t, err)
	t.Logf("BURST_MEMORY %s", memory)
	data, err := json.Marshal(output)
	require.NoError(t, err)
	t.Logf("BURST_RESULT %s", data)
}
