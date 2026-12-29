package aivision

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"net/http"
	"os"
	"strings"
	"sync/atomic"

	"github.com/SigNoz/signoz/pkg/ingest"
)

const (
	bodyTrialThreshold  = 1 << 20
	bodyTrialFieldLimit = 8 << 20
)

var errBodyReadBusy = errors.New("large Span read busy")
var errSpanBodyLimit = errors.New("selected Span exceeds body read budget")

// The trial uses the existing DB and handler slots. Never hold a SQL connection
// while waiting for an application permit. A rejected request can retry later.
type bodyAdmission struct {
	dated   bool
	active  atomic.Int32
	writing func() bool
}
type bodyLease struct {
	gate    *bodyAdmission
	path    string
	measure *ingest.BodyReadTimings
}

func configuredBodyAdmission(db *sql.DB) *bodyAdmission {
	mode := os.Getenv("SIGNOZ_AIVISION_TRACE_BODY_TRIAL")
	if db == nil || (mode != "1" && mode != "dated") {
		return nil
	}
	return &bodyAdmission{writing: ingest.BodyWriteActive, dated: mode == "dated"}
}

func (a *bodyAdmission) try(l *bodyLease) bool {
	limit := int32(cap(traceQuerySlots))
	if a.writing() {
		limit = 1
	}
	for {
		current := a.active.Load()
		if current >= limit {
			return false
		}
		if a.active.CompareAndSwap(current, current+1) {
			l.gate = a
			return true
		}
	}
}

func (l *bodyLease) release() {
	if l.gate != nil {
		l.gate.active.Add(-1)
		l.gate = nil
	}
}

// A serialized large response retains its body lease until Write returns.
// Release the global query slot before the client can stall either write.
// Early failures and panics use the same idempotent release in the handler.
type spanQueryResponse struct {
	http.ResponseWriter
	queryReleased bool
	heavy         bool
	classSlots    chan struct{}
}

func (w *spanQueryResponse) releaseQuery() {
	if !w.queryReleased {
		w.queryReleased = true
		releaseTraceQuery()
		if w.heavy {
			<-heavyTraceReads
		}
	}
}

func (w *spanQueryResponse) release() {
	w.releaseQuery()
	if w.classSlots != nil {
		<-w.classSlots
		w.classSlots = nil
	}
}

func (w *spanQueryResponse) WriteHeader(code int) {
	w.release()
	w.ResponseWriter.WriteHeader(code)
}

func (w *spanQueryResponse) Write(data []byte) (int, error) {
	w.release()
	return w.ResponseWriter.Write(data)
}

// Django direct lookups carry the agent as an equality predicate. A summary,
// multi-Span request or a looser filter never enters this path.
func scopedSpanAgent(p nativeListParams) string {
	if len(p.SpanIDs) != 1 || p.TraceID == "" || p.SpaceID == "" {
		return ""
	}
	for _, f := range p.Filters {
		if strings.TrimSpace(f.Field) != "resource.attributes.aivision.agent.id" {
			continue
		}
		switch strings.ToUpper(strings.TrimSpace(f.Op)) {
		case "", "=", "EQ":
			s, _ := f.Value.(string)
			if s != "" && s == strings.TrimSpace(s) {
				return s
			}
		}
	}
	return ""
}

// A common small click stays on the original one-statement path. The
// predicate protects the DB-to-service transfer. A miss must repeat every
// filter inside the new snapshot, including after a concurrent resize.
func (s *oceanBaseStore) singleSpan(ctx context.Context, org, agent string, p nativeListParams, where string, args []any, lease *bodyLease) ([]map[string]any, error) {
	where += " AND BINARY org_id=BINARY ? AND BINARY space_id=BINARY ? AND BINARY trace_id=BINARY ? AND BINARY span_id=BINARY ?"
	args = append(args, org, p.SpaceID, p.TraceID, p.SpanIDs[0])
	if s.isolatedSQL {
		return s.guardedSpan(ctx, org, agent, p, where, args, lease)
	}
	query := "SELECT " + s.pilotStatusProjection("trace_span") + ", " + nativeSpanRevision + " FROM " + s.tracesTable() + " AS trace_span WHERE " + where +
		" AND OCTET_LENGTH(attributes) < ? AND OCTET_LENGTH(payload) < ? AND " + nativeSpanSourceBytesSQL() + " <= ? LIMIT 1"
	rows, err := s.queryRows(ctx, query, append(args, bodyTrialThreshold, bodyTrialThreshold, traceSpanSourceByteLimit)...)
	if err != nil || len(rows) != 0 {
		lease.path = "direct"
		return rows, err
	}
	return s.readScopedSpan(ctx, org, agent, p, where, args, lease)
}

// Keep the original filters, source revision, timestamps and all non-body
// columns. Preflight sizes before transferring a single selected row.
func (s *oceanBaseStore) readScopedSpan(ctx context.Context, org, agent string, p nativeListParams, where string, args []any, lease *bodyLease) ([]map[string]any, error) {
	tx, err := s.beginReadModel(ctx, true)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	width := nativeSpanSourceBytesSQL()
	query := "SELECT OCTET_LENGTH(attributes) AS attr_size,OCTET_LENGTH(payload) AS payload_size," + width + " AS source_size FROM " + s.tracesTable() + " WHERE " + where + " LIMIT 2"
	var attrSize, payloadSize, total int64
	err = tx.QueryRowContext(ctx, query, args...).Scan(&attrSize, &payloadSize, &total)
	if errors.Is(err, sql.ErrNoRows) {
		return []map[string]any{}, nil
	}
	if err != nil {
		return nil, err
	}
	if total < 0 || total > traceSpanSourceByteLimit || attrSize > bodyTrialFieldLimit || payloadSize > bodyTrialFieldLimit {
		return nil, errSpanBodyLimit
	}
	large := max(attrSize, payloadSize) >= bodyTrialThreshold
	projection := s.pilotStatusProjection("trace_span")
	if large {
		if !s.bodyReads.try(lease) {
			return nil, errBodyReadBusy
		}
		projection = strings.Replace(nativeSpanProjectionCore, "status_code,", s.pilotStatusSQL("trace_span")+" AS status_code,", 1) + ", events, links"
	}
	rows, err := scanReadModelRows(ctx, tx, "SELECT "+projection+", "+nativeSpanRevision+" FROM "+s.tracesTable()+" AS trace_span WHERE "+where+" LIMIT 2", args...)
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, errNotFound
	}
	row := rows[0]
	lease.path = "direct"
	if large {
		user, _ := row["user_id"].(string)
		product, _ := row["agent_product"].(string)
		id := ingest.BodySpan{Prefix: s.cfg.TablePrefix, Org: org, Space: p.SpaceID, Trace: p.TraceID, Span: p.SpanIDs[0], Agent: agent, User: user, Product: product}
		readPair, path := ingest.ReadBodyPairMeasured, "blocks"
		if s.bodyReads.dated {
			readPair, path = ingest.ReadDatedBodyPairMeasured, "dated"
		}
		attrs, body, e := readPair(ctx, tx, id, lease.measure)
		switch {
		case errors.Is(e, ingest.ErrBodyNotPrepared):
			// Only an explicit miss permits reading the already authorized source.
			// Never retry an invalid object, deletion fence or a SQL error as raw.
			if e = tx.QueryRowContext(ctx, "SELECT attributes,payload FROM "+s.tracesTable()+" WHERE "+where, args...).Scan(&attrs, &body); e != nil {
				return nil, e
			}
			lease.path = "fallback"
		case errors.Is(e, ingest.ErrBodyUnavailable):
			return nil, errNotFound
		case e != nil:
			return nil, e
		default:
			lease.path = path
		}
		if int64(len(attrs)) != attrSize || int64(len(body)) != payloadSize {
			return nil, errNotFound
		}
		row["attributes"], row["payload"] = attrs, body
	}
	if err = tx.Rollback(); err != nil {
		return nil, err
	}
	if lease.path == "dated" {
		// The shared case has already passed the complete object, attributes
		// and source digest checks. Keep all other paths on the standard decoder.
		decodeDatedSpan(row)
	} else {
		decodeNativeColumns(row)
	}
	return rows, nil
}

// Avoid decoding the same large JSON object twice. Match a complete object
// followed by the canonical next key, never a textual search for a delimiter.
// Decode each half strictly. Cloning scalar-only maps keeps scope changes and
// media enrichment on the outer attributes independent of the raw payload.
func decodeDatedSpan(row map[string]any) {
	text, _ := row["attributes"].(string)
	body, ok := row["payload"].(string)
	const prefix = `{"attributes":`
	const next = `,"end_time_unix_nano":`
	end := len(prefix) + len(text)
	if !ok || len(text) < bodyTrialThreshold || !strings.HasPrefix(body, prefix) ||
		len(body) <= end || !strings.HasPrefix(body[end:], next) || body[len(prefix):end] != text ||
		// Splitting removes a level of nesting. Preserve the decoder's depth
		// limit even for duplicate keys hidden by a later scalar value.
		strings.Count(text, "{")+strings.Count(text, "[") >= 10000 {
		decodeNativeColumns(row)
		return
	}
	delete(row, "payload")
	decodeNativeColumns(row)
	attrs, ok := row["attributes"].(map[string]any)
	if ok {
		for _, v := range attrs {
			switch v.(type) {
			case map[string]any, []any:
				ok = false
			}
			if !ok {
				break
			}
		}
	}
	if ok {
		tail, valid := decodeNativeJSON("{" + body[end+1:])
		remainder, object := tail.(map[string]any)
		_, duplicate := remainder["attributes"]
		if valid && object && !duplicate {
			remainder["attributes"] = maps.Clone(attrs)
			row["payload"] = remainder
			return
		}
	}
	// Preserve the original decoder's handling of invalid input, nested
	// attributes and duplicate (including escaped) top-level keys.
	row["payload"] = body
	if decoded, valid := decodeNativeJSON(body); valid {
		row["payload"] = decoded
	}
}
