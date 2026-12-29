package aivision

import (
	"context"
	"net/http"
	"os"
	"time"
)

// Process-local trial. All reads still take one of the two shared query
// slots. Queue before acquiring a connection or opening a read snapshot.
const (
	traceAdmissionWait      = 150 * time.Millisecond
	traceSmallResponseBytes = 256 << 10
)

func traceAdmissionModes(native bool) (enabled, scheduled bool) {
	mode := os.Getenv("SIGNOZ_AIVISION_TRACE_ADMISSION_TRIAL")
	scheduled = native && (mode == "2" || mode == "3" || mode == "4")
	return scheduled || native && mode == "1", scheduled
}

type traceClass struct {
	pending chan struct{}
	active  chan struct{}
}

var (
	interactiveReads = traceClass{pending: make(chan struct{}, 4)}
	literalReads     = traceClass{pending: make(chan struct{}, 2), active: make(chan struct{}, 1)}
	bulkReads        = traceClass{pending: make(chan struct{}, 1), active: make(chan struct{}, 1)}
	// A single heavy reader leaves one shared slot available for other
	// work. Slow raw writers retain the bulk class but yield this permit.
	heavyTraceReads  = make(chan struct{}, 1)
	rawReads         = traceClass{pending: bulkReads.pending, active: bulkReads.active}
	pointReads       = traceClass{pending: interactiveReads.pending}
	projectionReads  = traceClass{pending: make(chan struct{}, 2), active: make(chan struct{}, 1)}
	projectionWrites = traceClass{pending: make(chan struct{}, 1), active: make(chan struct{}, 1)}
	smallTraceWrites = make(chan struct{}, 2)
)

func pageClass(p nativeListParams) *traceClass {
	if hasLiteralContentPredicate(p) {
		return &literalReads
	}
	if !p.MetadataOnly {
		return &bulkReads
	}
	return &interactiveReads
}

func (c *traceClass) heavy() bool {
	return c == &bulkReads || c == &rawReads || c == &projectionReads
}

// A scan arriving while a heavy read is running can occupy the last slot
// for tens of milliseconds. Give simultaneous point lookups one scheduling
// turn. Writes can yield longer, but cannot be starved by continuous reads.
func (c *traceClass) yieldToReaders(ctx context.Context) {
	if c == &projectionWrites {
		for d := time.Millisecond; d <= 16*time.Millisecond && len(traceQuerySlots) > 0; d *= 2 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return
			}
		}
	} else if (c == &interactiveReads || c == &literalReads) && len(heavyTraceReads) != 0 {
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
		}
	}
}

// Give queued foreground work a bounded head start before the next
// projector operation. Do not delay a transaction that already owns locks.
// The caller's existing admission deadline includes this handoff.
func yieldToForeground(wait context.Context) {
	for d := time.Millisecond; d <= 4*time.Millisecond; d *= 2 {
		if len(interactiveReads.pending)+len(literalReads.pending)+len(bulkReads.pending) == 0 {
			return
		}
		select {
		case <-wait.Done():
			return
		case <-time.After(d):
		}
	}
}

func (c *traceClass) acquire(ctx context.Context, scheduled, isolated bool) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case c.pending <- struct{}{}:
		defer func() { <-c.pending }()
	default:
		return false
	}
	budget := traceAdmissionWait
	if c == &projectionReads || c == &projectionWrites {
		budget = 500 * time.Millisecond
	}
	wait, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if c.active != nil {
		select {
		case c.active <- struct{}{}:
		case <-wait.Done():
			return false
		}
	}
	if scheduled {
		// We already own the bulk class. Only a projector can now hold the
		// heavy permit. Give full raw downloads one extra interval in this
		// case only, never extending the caller deadline or the class queue.
		if c == &rawReads && len(heavyTraceReads) > 0 {
			deadline, _ := wait.Deadline()
			extended, stop := context.WithDeadline(ctx, deadline.Add(traceAdmissionWait))
			defer stop()
			wait = extended
		}
		if isolated && (c == &projectionReads || c == &projectionWrites) {
			yieldToForeground(wait)
		}
		c.yieldToReaders(wait)
	}
	if c == &projectionWrites {
		// Writers use their own one-at-a-time lane. No reader permit is
		// held across row locks or a potentially slow transaction commit.
		if wait.Err() == nil {
			return true
		}
	} else if acquireScheduledRead(wait, scheduled && c.heavy()) {
		return true
	}
	if c.active != nil {
		<-c.active
	}
	return false
}

func acquireScheduledRead(wait context.Context, heavy bool) bool {
	if heavy {
		select {
		case heavyTraceReads <- struct{}{}:
		case <-wait.Done():
			return false
		}
	}
	select {
	case traceQuerySlots <- struct{}{}:
		if wait.Err() == nil {
			return true
		}
		releaseTraceQuery()
	case <-wait.Done():
	}
	if heavy {
		<-heavyTraceReads
	}
	return false
}

func (h *handler) admitTrace(ctx context.Context, w *spanQueryResponse, class *traceClass) bool {
	if !h.trialAdmission {
		return acquireTraceQuery(w.ResponseWriter)
	}
	if !class.acquire(ctx, h.scheduled, h.isolated) {
		writeTraceCapacityError(w.ResponseWriter, http.StatusTooManyRequests, "Trace query capacity is busy; retry shortly")
		return false
	}
	w.classSlots = class.active
	w.heavy = h.scheduled && class.heavy()
	w.queryReleased = class == &projectionWrites
	return true
}

// render.Success marshals once, then writes a status and one complete body.
// Delay the status so a slow transport cannot block before we know the size.
// Full writers and large replies retain their original permits. No queue,
// extra marshal or copy is needed at this boundary.
type smallTraceResponse struct {
	slot   *spanQueryResponse
	status int
}

func (w *smallTraceResponse) Header() http.Header { return w.slot.Header() }
func (w *smallTraceResponse) WriteHeader(status int) {
	if status != http.StatusOK {
		w.slot.ResponseWriter.WriteHeader(status)
		return
	}
	w.status = status
}
func (w *smallTraceResponse) Write(b []byte) (int, error) {
	if w.status == http.StatusOK && len(b) <= traceSmallResponseBytes {
		select {
		case smallTraceWrites <- struct{}{}:
			defer func() { <-smallTraceWrites }()
			w.slot.release()
		default:
		}
	}
	out := w.slot.ResponseWriter
	if w.status != 0 {
		out.WriteHeader(w.status)
	}
	return out.Write(b)
}
