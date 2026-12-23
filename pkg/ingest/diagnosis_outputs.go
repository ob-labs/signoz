package ingest

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

const diagnosisKeyID = "aivision.ingest.key_id"

var (
	errInvalidDiagnosis  = errors.New("invalid diagnosis publisher or span")
	errDiagnosisConflict = errors.New("conflicting diagnosis event")
	diagnosisRejected    atomic.Uint64
	diagnosisFailed      atomic.Uint64
)

type writeBatch struct {
	rows    [][]any
	outputs [][]any
}

func diagnosisString(attrs pcommon.Map, key string) string {
	v, ok := attrs.Get(key)
	if !ok || v.Type() != pcommon.ValueTypeStr || strings.TrimSpace(v.Str()) == "" {
		return ""
	}
	return v.Str()
}

// Map.Get returns the first occurrence while AsRaw keeps the last. Reject
// conflicting keys before classifying a resource or flattening a publisher.
func uniqueDiagnosisKeys(attrs pcommon.Map) bool {
	seen := make(map[string]bool, attrs.Len())
	attrs.Range(func(k string, _ pcommon.Value) bool {
		if seen[k] {
			return false
		}
		seen[k] = true
		return true
	})
	return len(seen) == attrs.Len()
}

func diagnosisPublisher(resource pcommon.Map, configuredOrg string) (bool, error) {
	marker, present := resource.Get(traceDeletionEvidencePublisher)
	if present && marker.Type() != pcommon.ValueTypeBool {
		return false, errInvalidDiagnosis
	}
	publisher := present && marker.Bool()
	if publisher != (diagnosisString(resource, diagnosisKeyID) == "agentlens") {
		return false, errInvalidDiagnosis
	}
	if !publisher {
		// Ignore duplicate application attributes on ordinary traffic, just
		// as the gateway does. The reserved marker and key must be unique.
		markers, keys := 0, 0
		resource.Range(func(key string, _ pcommon.Value) bool {
			switch key {
			case traceDeletionEvidencePublisher:
				markers++
			case diagnosisKeyID:
				keys++
			}
			return true
		})
		if markers > 1 || keys > 1 {
			return false, errInvalidDiagnosis
		}
		return false, nil
	}
	org := diagnosisString(resource, trustedOrgIDKey)
	identity := deletionAgent{org, diagnosisString(resource, trustedSpaceIDKey), diagnosisString(resource, trustedDeletionAgent)}
	if !uniqueDiagnosisKeys(resource) || !identity.valid() || (configuredOrg != "" && configuredOrg != org) || diagnosisString(resource, "service.name") != "agentlens" {
		return false, errInvalidDiagnosis
	}
	return true, nil
}

func validDiagnosisSpan(span ptrace.Span, resource pcommon.Map) bool {
	a := span.Attributes()
	if span.TraceID().IsEmpty() || span.SpanID().IsEmpty() || !span.ParentSpanID().IsEmpty() || !uniqueDiagnosisKeys(a) {
		return false
	}
	if _, ok := a.Get("service.name"); ok && diagnosisString(a, "service.name") != "agentlens" {
		return false
	}
	for _, key := range []string{"job_uuid", "task_uuid", "record.body"} {
		if diagnosisString(a, key) == "" {
			return false
		}
	}
	attempt, ok := a.Get("attempt")
	if !ok || attempt.Type() != pcommon.ValueTypeInt || attempt.Int() < 0 {
		return false
	}
	if _, ok := a.Get(traceDeletionSourceRefs); ok {
		refs, err := decodeDeletionSourceRefs(diagnosisString(a, traceDeletionSourceRefs))
		if err != nil || refs == nil {
			return false
		}
		if span.Name() == "diagnosis_record" && len(refs) > 0 && (len(refs) != 1 || refs[0].Trace != diagnosisString(a, "target_id")) {
			return false
		}
		for _, ref := range refs {
			if strings.TrimSpace(ref.Agent) == "" || ref.Org != diagnosisString(resource, trustedOrgIDKey) || ref.Space != diagnosisString(resource, trustedSpaceIDKey) {
				return false
			}
		}
	}
	switch span.Name() {
	case "diagnosis_record":
		return diagnosisString(a, "uuid") != "" && diagnosisString(a, "target_type") == "trace" && diagnosisString(a, "target_id") != ""
	case "task_stats":
		switch diagnosisString(a, "status") {
		case "succeeded", "failed", "canceled":
		default:
			return false
		}
		owner, ok := a.Get("owner_id")
		if !ok || owner.Type() != pcommon.ValueTypeStr {
			return false
		}
		switch diagnosisString(a, "stats_scope") {
		case "global":
			return owner.Str() == ""
		case "owner":
			return strings.TrimSpace(owner.Str()) != ""
		}
	}
	return false
}

// A gateway batch may contain many tenants. Validate typed envelopes before
// flattening and route each group solely by its verified resource identity.
// Avoid copying the common homogeneous batch, especially large business spans.
func (ep *endpoint) traceBatch(traces ptrace.Traces) (writeBatch, error) {
	resources := traces.ResourceSpans()
	publishers := make([]bool, resources.Len())
	count := 0
	for i := 0; i < resources.Len(); i++ {
		rs := resources.At(i)
		res := rs.Resource().Attributes()
		publisher, err := diagnosisPublisher(res, ep.cfg.OrgID)
		if err != nil {
			return writeBatch{}, err
		}
		if !publisher {
			continue
		}
		publishers[i] = true
		count++
		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			spans := rs.ScopeSpans().At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				if !validDiagnosisSpan(spans.At(k), res) {
					return writeBatch{}, errInvalidDiagnosis
				}
			}
		}
	}
	if count == 0 || count == resources.Len() {
		rows, err := buildSpanRows(traces, ep.cfg.OrgID)
		if count == 0 {
			return writeBatch{rows: rows}, err
		}
		return writeBatch{outputs: rows}, err
	}
	business, outputs := ptrace.NewTraces(), ptrace.NewTraces()
	for i, publisher := range publishers {
		target := business
		if publisher {
			target = outputs
		}
		resources.At(i).CopyTo(target.ResourceSpans().AppendEmpty())
	}
	rows, err := buildSpanRows(business, ep.cfg.OrgID)
	if err != nil {
		return writeBatch{}, err
	}
	results, err := buildSpanRows(outputs, ep.cfg.OrgID)
	return writeBatch{rows: rows, outputs: results}, err
}

// Only exact redelivery is idempotent. Payload includes typed resource,
// attributes, status, parent, timing, events and links. Check scope and wire
// metadata omitted from payload separately. Never overwrite an existing result.
func insertDiagnosisOutputs(ctx context.Context, tx *sql.Tx, prefix string, outputs [][]any) error {
	if len(outputs) == 0 {
		return nil
	}
	table := diagnosisOutputsTable(prefix)
	stmt, err := tx.PrepareContext(ctx, "INSERT INTO "+table+spanInsertColumns)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, row := range outputs {
		_, err := stmt.ExecContext(ctx, row...)
		if err == nil {
			continue
		}
		var dbErr *mysql.MySQLError
		if !errors.As(err, &dbErr) || dbErr.Number != 1062 {
			return err
		}
		var found int
		err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+table+" WHERE "+storedEvidenceSpanWhere+`
 AND BINARY payload=BINARY ? AND BINARY trace_state=BINARY ? AND flags=?
 AND BINARY resource_schema_url=BINARY ? AND BINARY scope_schema_url=BINARY ?
 AND BINARY scope_name=BINARY ? AND BINARY scope_version=BINARY ? AND BINARY scope_attributes=BINARY ? FOR UPDATE`,
			row[0], row[1], row[3], row[0], row[1], row[3], row[4], row[25], row[6], row[7], row[16], row[17], row[18], row[19], row[20]).Scan(&found)
		if errors.Is(err, sql.ErrNoRows) {
			return errDiagnosisConflict
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (ep *endpoint) acceptsDiagnosisMode(r *http.Request) bool {
	headers := r.Header.Values(diagnosisModeHeader)
	return len(headers) == 1 && headers[0] == diagnosisSplit
}

func (ep *endpoint) writeTraces(ctx context.Context, batch writeBatch) error {
	for attempt := 0; ; attempt++ {
		err := ep.insertBatch(ctx, ep.tracesTable, spanInsertColumns, spanUpsert, batch)
		if err == nil || attempt >= 2 || !retryableStorageError(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 50 * time.Millisecond):
		}
	}
}

func (ep *endpoint) reportTraceFailure(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	if errors.Is(err, errInvalidDiagnosis) || errors.Is(err, errTraceDeletionInvalid) {
		status = http.StatusBadRequest
	} else if errors.Is(err, errDiagnosisConflict) {
		status = http.StatusConflict
	} else if retryableStorageError(err) || IsTraceDeletionBusy(err) {
		status = http.StatusServiceUnavailable
		w.Header().Set("Retry-After", "1")
	}
	if status < 500 {
		ep.logger.Warn("rejected trace batch", "status", status, "rejected_total", diagnosisRejected.Add(1))
	} else {
		ep.logger.Error("failed trace batch", "status", status, "failed_total", diagnosisFailed.Add(1))
	}
	http.Error(w, http.StatusText(status), status)
}
