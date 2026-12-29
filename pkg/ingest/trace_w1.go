package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

const (
	w1PolicyVersion = "trace-capacity-policy-v1"
	w1AdmissionWait = 100 * time.Millisecond
	w1WorkBudget    = 30 * time.Second
)

var w1Admissions = make(chan struct{}, 2)

// The legacy gateway acknowledgement has its own lifecycle. An invalid
// setting must not silently downgrade a deployment to the legacy receiver.
func traceWriteIsolationEnabled() (bool, error) {
	value := strings.TrimSpace(os.Getenv("SIGNOZ_AIVISION_TRACE_W1_ENABLED"))
	if value == "" {
		return false, nil
	}
	enabled, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("invalid SIGNOZ_AIVISION_TRACE_W1_ENABLED")
	}
	return enabled, nil
}

// This handler is the only request body reader on the W1 route. The server's
// Recovery middleware respects this marker on the matched route.
type w1OwnedBodyHandler struct{ http.HandlerFunc }

func (w1OwnedBodyHandler) RequestBodyOwnedByHandler() bool { return true }

func acquireW1Admission(ctx context.Context) bool {
	return acquireW1Slot(ctx, w1Admissions)
}

func (ep *endpoint) handleW1Traces(w http.ResponseWriter, r *http.Request) {
	if !ep.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	w.Header().Set("X-Signoz-Trace-Capacity-Policy", w1PolicyVersion)
	encoding := strings.TrimSpace(strings.Join(r.Header.Values("Content-Encoding"), ","))
	if encoding != "" && !strings.EqualFold(encoding, "identity") {
		http.Error(w, "native trace ingestion requires identity encoding", http.StatusUnsupportedMediaType)
		return
	}
	isJSON := false

	if contentType := r.Header.Get("Content-Type"); contentType != "" {
		mediaType, _, err := mime.ParseMediaType(contentType)
		if err != nil || (mediaType != "application/json" && mediaType != "application/x-protobuf" && mediaType != "application/protobuf") {
			http.Error(w, "unsupported native trace media type", http.StatusUnsupportedMediaType)
			return
		}
		isJSON = mediaType == "application/json"
	}
	limit := int64(w1EnvelopeByteLimit)
	if ep.cfg.MaxBodyBytes > 0 {
		limit = min(limit, ep.cfg.MaxBodyBytes)
	}
	if r.ContentLength > limit {
		http.Error(w, "trace envelope exceeds its capacity", http.StatusRequestEntityTooLarge)
		return
	}
	// Measure the receiver's entire budget, including admission. A sender
	// can request timing but cannot select its own admission class.
	var feedbackStart time.Time
	if values := r.Header.Values("X-Signoz-W1-Feedback"); len(values) == 1 && values[0] == "1" &&
		r.ContentLength > 0 && r.ContentLength <= w1SmallLimit {
		feedbackStart = time.Now()
	}
	var admission w1Admission
	if !admission.acquire(r) {
		writeW1Busy(w)
		return
	}
	defer admission.release()

	ctx, cancel := context.WithTimeout(r.Context(), w1WorkBudget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(deadline)
	body, err := admission.read(w, r, limit)
	if err != nil {
		w.Header().Set("Connection", "close")
		var tooLarge *http.MaxBytesError
		var networkError net.Error
		switch {
		case errors.Is(err, errW1BulkBusy):
			writeW1Busy(w)
		case errors.As(err, &tooLarge):
			http.Error(w, "trace envelope exceeds its capacity", http.StatusRequestEntityTooLarge)
		case errors.Is(ctx.Err(), context.DeadlineExceeded) || (errors.As(err, &networkError) && networkError.Timeout()):
			w.Header().Set("Retry-After", "1")
			http.Error(w, "read native trace envelope timed out", http.StatusServiceUnavailable)
		default:
			http.Error(w, "read native trace envelope failed", http.StatusBadRequest)
		}
		return
	}
	_ = controller.SetReadDeadline(time.Time{})
	err = preflightW1TraceEnvelope(body, isJSON)
	if err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, errW1EnvelopeCapacity) {
			code = http.StatusRequestEntityTooLarge
		}
		http.Error(w, err.Error(), code)
		return
	}
	var traces ptrace.Traces
	if isJSON {
		traces, err = (&ptrace.JSONUnmarshaler{}).UnmarshalTraces(body)
	} else {
		traces, err = (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(body)
	}
	if err != nil {
		http.Error(w, "invalid native trace envelope", http.StatusBadRequest)
		return
	}
	// Classify before deduplication so repeats cannot bypass the bulk bound.
	if admission.split && traces.SpanCount() > 1 && !admission.bulk() {
		writeW1Busy(w)
		return
	}
	plan, err := planW1TraceInput(ctx, traces, ep.cfg.OrgID)
	if err != nil {
		ep.logger.Error("plan native W1 trace writes", slog.String("error_type", fmt.Sprintf("%T", err)))
		writeW1Failure(w)
		return
	}
	if admission.split && plan.needsBulk() && !admission.bulk() {
		writeW1Busy(w)
		return
	}
	if !admission.ready() {
		writeW1Busy(w)
		return
	}
	feedback := !feedbackStart.IsZero() && admission.split && admission.slots == w1Admissions &&
		int64(len(body)) == r.ContentLength && traces.SpanCount() == 1
	err = ep.writeW1Plan(ctx, &plan)
	if admission.split {
		// A slow acknowledgement reader does not consume a write slot.
		admission.release()
	}
	if err != nil {
		// Some earlier chunks may already be durable. A successful partial
		// receipt would incorrectly mark unresolved delivery as terminal.
		ep.logger.Error("write native W1 traces", slog.String("error_type", fmt.Sprintf("%T", err)))
		writeW1Failure(w)
		return
	}
	if feedback && plan.receipt.rejected == 0 {
		us := max(1, time.Since(feedbackStart).Microseconds())
		w.Header().Set("X-Signoz-W1-Service-Us", strconv.FormatInt(us, 10))
	}
	writeW1Receipt(w, isJSON, plan.receipt)
}

// OTLP exporters retry 503, not a generic 500. Earlier chunks may have
// committed. Never include database values, IDs, or a terminal receipt here.
func writeW1Failure(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	http.Error(w, "native trace delivery incomplete", http.StatusServiceUnavailable)
}

func writeW1Receipt(w http.ResponseWriter, isJSON bool, receipt w1Receipt) {
	if receipt.rejected == 0 {
		writeOTLPResponse(w, isJSON)
		return
	}
	counts := make([]string, 0, len(receipt.reasons))
	for reason, count := range receipt.reasons {
		counts = append(counts, fmt.Sprintf("%s=%d", reason, count))
	}
	sort.Strings(counts)
	response := ptraceotlp.NewExportResponse()
	partial := response.PartialSuccess()
	partial.SetRejectedSpans(int64(receipt.rejected))
	partial.SetErrorMessage(w1PolicyVersion + " " + strings.Join(counts, ", "))
	var encoded []byte
	var err error
	contentType := "application/x-protobuf"
	if isJSON {
		contentType = "application/json"
		encoded, err = response.MarshalJSON()
	} else {
		encoded, err = response.MarshalProto()
	}
	if err != nil {
		http.Error(w, "native trace receipt unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", contentType)
	_, _ = w.Write(encoded)
}
