package ingest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"
)

// The trial adds one bounded bulk slot. The two existing slots now only
// carry small single-Span requests through to storage. The classifier is
// local to the receiver and does not trust a sender's priority or size hint.
const w1SmallLimit = 64 << 10

var (
	w1BulkAdmissions = make(chan struct{}, 1)
	// A chunked request can stall indefinitely before its first complete
	// Span. Bound lookahead separately from both database classes.
	w1UnknownBodies = make(chan struct{}, 2)
	errW1BulkBusy   = errors.New("W1 bulk admission exhausted")
)

type w1Admission struct {
	slots chan struct{}
	split bool
}

func (a *w1Admission) acquire(r *http.Request) bool {
	a.split = traceConcurrencyTrial()
	if a.split && (r.ContentLength < 0 || r.ContentLength > w1SmallLimit) {
		slots := w1BulkAdmissions
		if r.ContentLength < 0 {
			slots = w1UnknownBodies
		}
		if !acquireW1Slot(r.Context(), slots) {
			return false
		}
		bodyTrialWriters.Add(1)
		a.slots = slots
		return true
	}
	if !acquireW1Admission(r.Context()) {
		return false
	}
	a.slots = w1Admissions
	return true
}

func acquireW1Slot(ctx context.Context, slots chan struct{}) bool {
	timer := time.NewTimer(w1AdmissionWait)
	defer timer.Stop()
	select {
	case slots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
}

func (a *w1Admission) release() {
	if a.slots == nil {
		return
	}
	if a.slots != w1Admissions {
		bodyTrialWriters.Add(-1)
	}
	<-a.slots
	a.slots = nil
}

// Once fully classified, unknown-size inputs must own a database slot.
// A handoff never consumes a second wait budget.
func (a *w1Admission) ready() bool {
	if a.slots != w1UnknownBodies {
		return true
	}
	select {
	case w1Admissions <- struct{}{}:
		a.release()
		a.slots = w1Admissions
		return true
	default:
		a.release()
		return false
	}
}

// Never park a small slot waiting on bulk work. A busy handoff happens
// before any version claims or mutations and retains the same retry signal.
func (a *w1Admission) bulk() bool {
	if !a.split || a.slots == w1BulkAdmissions {
		return true
	}
	select {
	case w1BulkAdmissions <- struct{}{}:
		bodyTrialWriters.Add(1)
		a.release()
		a.slots = w1BulkAdmissions
		return true
	default:
		a.release()
		return false
	}
}

func (a *w1Admission) read(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	if !a.split || a.slots == w1BulkAdmissions || limit <= w1SmallLimit {
		return readBody(w, r, limit)
	}
	// Bound unknown-length and understated envelopes before allocating
	// the rest. Retain a single MaxBytesReader across the handoff.
	body := http.MaxBytesReader(w, r.Body, limit)
	first, err := io.ReadAll(io.LimitReader(body, w1SmallLimit+1))
	if err != nil || len(first) <= w1SmallLimit {
		return first, err
	}
	if !a.bulk() {
		return nil, errW1BulkBusy
	}
	rest, err := io.ReadAll(body)
	return append(first, rest...), err
}

func (p *w1TracePlan) needsBulk() bool {
	for _, group := range p.groups {
		for _, item := range group.items {
			if item.isolated || item.bytes > w1SmallLimit {
				return true
			}
		}
	}
	return false
}

func writeW1Busy(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	http.Error(w, "native trace ingestion is busy", http.StatusTooManyRequests)
}
