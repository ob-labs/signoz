package aivision

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/SigNoz/signoz/pkg/errors"
)

const sessionRecoveryContract = "native-session-recovery-v1"
const traceRecoveryContract = "native-trace-recovery-v1"
const sessionRecoveryRecordLimit = 16 << 20
const sessionRecoveryWireLimit = 64 << 20
const sessionRecoveryIDLimit = 100
const sessionRecoveryIDBytes = 4 * 255

// Reserve space for the bounded terminal error even after several Trace records.
const sessionRecoveryCapacityError = "{\"kind\":\"error\",\"code\":\"capacity\"}\n"

func (h *handler) sessionRecoveryParams(r *http.Request) (nativeListParams, error) {
	q := r.URL.Query()
	for key, values := range q {
		switch key {
		case "from", "to", "space_id", "user", "agent_product", "agent_uuid":
			if len(values) == 1 {
				continue
			}
		case "session_id":
			continue
		}
		return nativeListParams{}, errors.NewInvalidInputf(errors.CodeInvalidInput, "unsupported or repeated session recovery parameter: %s", key)
	}
	if q.Get("from") == "" || q.Get("to") == "" {
		return nativeListParams{}, errors.NewInvalidInputf(errors.CodeInvalidInput, "session recovery requires explicit time bounds")
	}
	p, err := h.nativeParams(r)
	if err != nil {
		return nativeListParams{}, err
	}
	p.SpaceID, p.User, p.AgentProduct, p.AgentUUID = q.Get("space_id"), q.Get("user"), q.Get("agent_product"), q.Get("agent_uuid")
	p.SessionID = ""
	p.SessionIDs = q["session_id"]
	if p.To > math.MaxInt64/1_000_000 || len(p.AgentUUID) > 255 {
		return nativeListParams{}, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid session recovery bounds or Agent identity")
	}
	if len(p.SessionIDs) > sessionRecoveryIDLimit {
		return nativeListParams{}, errors.NewInvalidInputf(errors.CodeInvalidInput, "session recovery requires at most %d IDs", sessionRecoveryIDLimit)
	}
	seen := make(map[string]bool, len(p.SessionIDs))
	for _, id := range p.SessionIDs {
		if id == "" || len(id) > sessionRecoveryIDBytes || !utf8.ValidString(id) || seen[id] {
			return nativeListParams{}, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid or duplicate session recovery ID")
		}
		seen[id] = true
	}
	return p, nil
}

type sessionRecoveryResponse struct {
	w         http.ResponseWriter
	remaining int
	started   bool
}

func (s *sessionRecoveryResponse) write(frame []byte) error {
	if len(frame) > sessionRecoveryRecordLimit || len(frame) > s.remaining {
		return errTraceWindowPayloadBudget
	}
	if !s.started {
		s.w.Header().Set("Content-Type", "application/x-ndjson")
		s.w.Header().Set("Cache-Control", "no-store")
		s.started = true
	}
	_, err := s.w.Write(frame)
	s.remaining -= len(frame)
	return err
}

func (h *handler) serveSessionRecovery(ctx context.Context, w http.ResponseWriter, r *http.Request, org string) {
	h.serveRecovery(ctx, w, r, org, false)
}

func (h *handler) serveRecovery(ctx context.Context, w http.ResponseWriter, r *http.Request, org string, spanFrames bool) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	p, err := h.sessionRecoveryParams(r)
	if err != nil {
		h.writeBackendError(w, err)
		return
	}
	p.RecoverySpans = spanFrames
	// A slow reader must release both its read transaction and admission slot
	// at the request deadline, even when the handler is blocked writing bytes.
	controller := http.NewResponseController(w)
	if deadline, ok := ctx.Deadline(); ok {
		if err := controller.SetWriteDeadline(deadline); err == nil {
			defer func() { _ = controller.SetWriteDeadline(time.Time{}) }()
		} else if !errors.Is(err, http.ErrNotSupported) {
			h.writeBackendError(w, err)
			return
		}
	}
	response := &sessionRecoveryResponse{w: w, remaining: sessionRecoveryWireLimit - len(sessionRecoveryCapacityError)}
	err = h.backend.streamSessionRecovery(ctx, org, p, response.write)
	if err == nil {
		return
	}
	if !response.started {
		h.writeBackendError(w, err)
		return
	}
	if errors.Is(err, errTraceWindowPayloadBudget) {
		_, _ = w.Write([]byte(sessionRecoveryCapacityError))
		return
	}
	// The consumer discards any stream that ended without a completion record.
	if !errors.Is(err, context.Canceled) && h.logger != nil {
		h.logger.ErrorContext(ctx, "AI Vision Session recovery stream interrupted", errors.Attr(err))
	}
}

// A candidate can advertise a Session on any span or under any supported
// alias. Use this only to choose complete Trace groups. Applying it to the
// outer span rows would discard parents or siblings and change canonical
// Session selection and call attribution. Django validates exact membership.
func sessionRecoverySelection(table, scope string, scopeArgs []any, ids []string) (string, []any) {
	if len(ids) == 0 {
		return scope, scopeArgs
	}
	marks := strings.TrimSuffix(strings.Repeat("BINARY ?,", len(ids)), ",")
	expressions := []string{"session_id"}
	legacyAttributes := "JSON_EXTRACT(" + nativeSpanPayloadObjectSQL("payload") + ", '$.attributes')"
	for _, column := range []string{"attributes", legacyAttributes} {
		for _, key := range []string{"gen_ai.conversation.id", "langfuse.session.id", "session.id"} {
			expressions = append(expressions, "JSON_UNQUOTE("+pageJSONKey(column, key)+")")
		}
	}
	args := make([]any, 0, 2*len(scopeArgs)+len(expressions)*len(ids))
	args = append(args, scopeArgs...)
	args = append(args, scopeArgs...)
	clauses := make([]string, 0, len(expressions))
	for _, expr := range expressions {
		clauses = append(clauses, "BINARY "+expr+" IN ("+marks+")")
		for _, id := range ids {
			args = append(args, id)
		}
	}
	return scope + " AND BINARY trace_id IN (SELECT BINARY trace_id FROM " + table + " WHERE " + scope + " AND (" + strings.Join(clauses, " OR ") + "))", args
}

// Keep the ordinary window scope and canonical raw representation. The only
// Trace filters choose possible members. Delivery of each complete Trace lets
// the caller release its raw I/O after deriving the Session facts.
// The physical scope deliberately includes all Agents of the selected product;
// Django checks the canonical Agent identity and authorization on each Trace.
func (s *oceanBaseStore) streamSessionRecovery(ctx context.Context, org string, p nativeListParams, write func([]byte) error) error {
	scope, args, err := traceWindowScope(org, p, "")
	if err != nil {
		return err
	}
	table := s.tracesTable()
	scope, args = sessionRecoverySelection(table, scope, args, p.SessionIDs)
	tx, err := s.beginReadModel(ctx, true)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	sourceBytes := nativeSpanSourceBytesSQL()
	var traceCount, spanCount, totalBytes, largestSpan int64
	preflight := "SELECT COUNT(DISTINCT BINARY trace_id),COUNT(*),COALESCE(SUM(" + sourceBytes + "),0),COALESCE(MAX(" + sourceBytes + "),0) FROM " + table + " WHERE " + scope
	if err := tx.QueryRowContext(ctx, preflight, args...).Scan(&traceCount, &spanCount, &totalBytes, &largestSpan); err != nil {
		return err
	}
	if traceCount < 0 || spanCount < traceCount || totalBytes < 0 || largestSpan < 0 {
		return errors.NewInternalf(errors.CodeInternal, "invalid Session recovery source counts")
	}
	if traceCount > traceWindowTraceLimit || spanCount > traceWindowSpanLimit || totalBytes > traceWindowSourceByteLimit || largestSpan > traceSpanSourceByteLimit {
		return errTraceWindowResourceBudget
	}

	var frame bytes.Buffer
	var readTraces, readSpans int64
	var lastID string
	spanIDs := map[string]struct{}{}
	finishTrace := func() error {
		if lastID == "" || p.RecoverySpans {
			return nil
		}
		frame.WriteString("]}\n")
		if err := write(frame.Bytes()); err != nil {
			return err
		}
		frame = bytes.Buffer{}
		return nil
	}
	query := "SELECT " + nativeSpanProjection + " FROM " + table + " WHERE " + scope + " ORDER BY BINARY trace_id,timestamp,BINARY span_id"
	err = scanReadModelRowsEach(ctx, tx, query, args, func(row map[string]any) error {
		id, _ := row["trace_id"].(string)
		sid, _ := row["span_id"].(string)
		if id == "" || sid == "" || id < lastID || readSpans == spanCount {
			return errors.NewInternalf(errors.CodeInternal, "invalid Session recovery Trace or Span identity")
		}
		if id != lastID {
			if err := finishTrace(); err != nil {
				return err
			}
			lastID = id
			readTraces++
			if readTraces > traceCount {
				return errors.NewInternalf(errors.CodeInternal, "invalid Session recovery Trace count")
			}
			clear(spanIDs)
			if !p.RecoverySpans {
				encodedID, err := json.Marshal(id)
				if err != nil {
					return err
				}
				frame.WriteString(`{"kind":"trace","traceId":`)
				frame.Write(encodedID)
				frame.WriteString(`,"spans":[`)
			}
		}
		if _, exists := spanIDs[sid]; exists {
			return errors.NewInternalf(errors.CodeInternal, "duplicate Session recovery Span")
		}
		if err := decodeWindowSpan(row); err != nil {
			return err
		}
		if err := compactNativeSpan(row); err != nil {
			return err
		}
		if p.RecoverySpans {
			// Retain the same snapshot, source limits and stream budget, while
			// allowing many individually bounded spans in one large Trace.
			encoded, err := json.Marshal(map[string]any{"kind": "span", "traceId": id, "span": row})
			if err != nil {
				return err
			}
			if err := write(append(encoded, '\n')); err != nil {
				return err
			}
			spanIDs[sid] = struct{}{}
			readSpans++
			return nil
		}
		encoded, err := json.Marshal(row)
		if err != nil {
			return err
		}
		if frame.Len()+len(encoded)+4 > sessionRecoveryRecordLimit {
			return errTraceWindowPayloadBudget
		}
		if len(spanIDs) != 0 {
			frame.WriteByte(',')
		}
		frame.Write(encoded)
		spanIDs[sid] = struct{}{}
		readSpans++
		return nil
	})
	if err != nil {
		return err
	}
	if readTraces != traceCount || readSpans != spanCount {
		return errors.NewInternalf(errors.CodeInternal, "incomplete Session recovery window")
	}
	if err := finishTrace(); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	footer := map[string]any{
		"kind": "complete", "contract": sessionRecoveryContract,
		"from": p.From, "to": p.To, "space_id": p.SpaceID, "user": p.User, "agent_product": p.AgentProduct, "agent_uuid": p.AgentUUID,
		"traceCount": readTraces, "spanCount": readSpans,
	}
	if p.RecoverySpans {
		footer["contract"] = traceRecoveryContract
	}
	if len(p.SessionIDs) > 0 {
		footer["sessionIds"] = p.SessionIDs
	}
	complete, err := json.Marshal(footer)
	if err != nil {
		return err
	}
	return write(append(complete, '\n'))
}
