package aivision

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/SigNoz/signoz/pkg/ingest"
)

const traceStatisticsVersion = "native-trace-statistics-v1"
const traceStatisticsAggregateContract = "native-trace-metrics-aggregate-v1"

type statisticsCall struct {
	ID         string          `json:"id"`
	Kind       string          `json:"type"`
	StartNS    string          `json:"start_ns"`
	Model      any             `json:"model"`
	Provider   any             `json:"provider"`
	Ambiguous  bool            `json:"ambiguous"`
	Input      json.RawMessage `json:"input"`
	Output     json.RawMessage `json:"output"`
	Total      json.RawMessage `json:"total"`
	CacheRead  json.RawMessage `json:"cacheReadInput"`
	CacheWrite json.RawMessage `json:"cacheWriteInput"`
	Reasoning  json.RawMessage `json:"reasoning"`
	Cost       struct {
		Total    any `json:"total"`
		Input    any `json:"input"`
		Output   any `json:"output"`
		Currency any `json:"currency"`
	} `json:"cost"`
}
type statisticsFacts struct {
	Version  string `json:"version"`
	Receipt  string `json:"receipt"`
	Declined string `json:"declined,omitempty"`
	Trace    struct {
		SpanCount       int64    `json:"span_count"`
		GenerationCount int64    `json:"generation_count"`
		ToolCount       int64    `json:"tool_count"`
		Latency         *float64 `json:"latency_ms"`
		ErrorCount      int      `json:"error_count"`
	} `json:"trace"`
	Calls []statisticsCall `json:"calls"`
}

var statisticsInteger = regexp.MustCompile(`^(0|[1-9][0-9]{0,64})$`)
var statisticsCost = regexp.MustCompile(`^(0|[1-9][0-9]*)(\.[0-9]+)?$`)

func statisticsToken(value json.RawMessage) (any, bool) {
	if string(value) == "null" {
		return nil, true
	}
	// The complete window permits at most 500000 calls. Leaving six digits
	// below DECIMAL(65,0) prevents an otherwise valid SQL SUM from overflowing.
	if len(value) > 59 || !statisticsInteger.Match(value) {
		return nil, false
	}
	return string(value), true
}
func statisticsCostValue(value any) (any, bool) {
	if value == nil {
		return nil, true
	}
	text, ok := value.(string)
	if !ok || !statisticsCost.MatchString(text) {
		return nil, false
	}
	parts := strings.SplitN(text, ".", 2)
	if len(parts[0]) > 10 {
		return nil, false
	}
	if len(parts) > 1 && len(strings.TrimRight(parts[1], "0")) > 18 {
		return nil, false
	}
	parsed, ok := new(big.Rat).SetString(text)
	if !ok || parsed.Sign() < 0 || parsed.Cmp(new(big.Rat).SetInt64(10000000000)) >= 0 {
		return nil, false
	}
	return text, true
}

func parseTraceStatistics(p traceProjection) (*statisticsFacts, error) {
	var row struct {
		Statistics json.RawMessage `json:"_statistics"`
	}
	if e := json.Unmarshal(p.Row, &row); e != nil {
		return nil, e
	}
	if len(row.Statistics) == 0 || string(row.Statistics) == "null" {
		return nil, nil
	}
	// The publisher hashes the canonical statistics fields before attaching
	// optional private pricing groups for storage. Read the typed fields and
	// preserve their receipt when rebuilding the statistics tables.
	var facts statisticsFacts
	decoder := json.NewDecoder(strings.NewReader(string(row.Statistics)))
	decoder.UseNumber()
	if e := decoder.Decode(&facts); e != nil {
		return nil, fmt.Errorf("invalid optional statistics: %w", e)
	}
	if facts.Version != traceStatisticsVersion {
		return nil, nil
	}
	if !projectionContextPattern.MatchString(facts.Receipt) {
		return nil, fmt.Errorf("invalid statistics receipt")
	}
	trace := facts.Trace
	if trace.SpanCount != p.NodeCount || trace.GenerationCount < 0 || trace.ToolCount < 0 || trace.GenerationCount+trace.ToolCount > trace.SpanCount || trace.ErrorCount < 0 || trace.ErrorCount > 1 || trace.ErrorCount != boolInt(p.Status == 2) {
		return nil, fmt.Errorf("statistics summary differs from canonical projection")
	}
	if (trace.Latency == nil) != (p.Duration == nil) || trace.Latency != nil && (*trace.Latency != *p.Duration || math.IsInf(*trace.Latency, 0) || math.IsNaN(*trace.Latency)) {
		return nil, fmt.Errorf("statistics latency differs from canonical projection")
	}
	if facts.Declined != "" {
		if facts.Declined != "document_outside_typed_bounds" || len(facts.Calls) != 0 {
			return nil, fmt.Errorf("invalid declined statistics envelope")
		}
		return nil, nil
	}
	if len(facts.Calls) > int(trace.SpanCount) {
		return nil, fmt.Errorf("statistics operation count exceeds spans")
	}
	seen := map[string]bool{}
	var generations, tools int64
	for _, call := range facts.Calls {
		if call.ID == "" || len(call.ID) > 255 || seen[call.ID] {
			return nil, fmt.Errorf("invalid statistics operation identity")
		}
		seen[call.ID] = true
		if call.Kind != "GENERATION" && call.Kind != "EMBEDDING" && call.Kind != "TOOL" {
			return nil, fmt.Errorf("invalid statistics operation type")
		}
		if call.Kind == "GENERATION" {
			generations++
		}
		if call.Kind == "TOOL" {
			tools++
			if call.Ambiguous {
				return nil, fmt.Errorf("tool cannot carry billing ambiguity")
			}
		}
		if _, e := strconv.ParseUint(call.StartNS, 10, 63); e != nil {
			return nil, fmt.Errorf("invalid statistics operation time")
		}
		for _, dimension := range []struct {
			value any
			bound int
		}{{call.Model, 255}, {call.Provider, 255}, {call.Cost.Currency, 16}} {
			if dimension.value != nil {
				text, ok := dimension.value.(string)
				if !ok || len(text) > dimension.bound {
					return nil, nil
				}
			}
		}
		for _, value := range []json.RawMessage{call.Input, call.Output, call.Total, call.CacheRead, call.CacheWrite, call.Reasoning} {
			if _, ok := statisticsToken(value); !ok {
				return nil, nil
			}
		}
		for _, value := range []any{call.Cost.Total, call.Cost.Input, call.Cost.Output} {
			if _, ok := statisticsCostValue(value); !ok {
				return nil, nil
			}
		}
	}
	if generations != trace.GenerationCount || tools != trace.ToolCount {
		return nil, fmt.Errorf("statistics operation count differs from canonical projection")
	}
	return &facts, nil
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func (s *oceanBaseStore) publishStatistics(ctx context.Context, tx *sql.Tx, org string, p traceProjection, capability ...bool) error {
	facts, eligible, e := publicationFacts(p)
	if e != nil || facts == nil {
		return e
	}
	ready := false
	if len(capability) > 0 {
		ready = capability[0]
	} else {
		ready, e = ingest.PublicationStatisticsReady(ctx, tx, s.cfg.TablePrefix)
		if e != nil {
			return e
		}
	}
	if !ready {
		return nil
	}
	// Source CAS and the maintenance fence are already held by the caller. A
	// reprojected Trace replaces its entire contribution, including removed calls.
	for _, suffix := range []string{"call_statistics", "trace_statistics"} {
		if _, e = tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable(suffix)+" WHERE org_id=? AND space_id=? AND trace_id=?", org, p.SpaceID, p.TraceID); e != nil {
			return e
		}
	}
	if e = insertTraceStatistics(ctx, tx, s.readModelTable("trace_statistics"), 1, statisticsArgs(org, p, facts, eligible)); e != nil || !eligible {
		return e
	}
	return insertCallStatisticsRows(ctx, tx, s.readModelTable("call_statistics"), appendStatisticsCalls(nil, org, p, facts))
}

func publicationFacts(p traceProjection) (*statisticsFacts, bool, error) {
	facts, e := parseTraceStatistics(p)
	if e != nil {
		return nil, false, e
	}
	eligible := facts != nil
	if facts == nil {
		var row struct {
			Statistics *statisticsFacts `json:"_statistics"`
		}
		decoder := json.NewDecoder(strings.NewReader(string(p.Row)))
		decoder.UseNumber()
		if e = decoder.Decode(&row); e != nil {
			return nil, false, e
		}
		if row.Statistics == nil || row.Statistics.Version != traceStatisticsVersion {
			return nil, false, nil
		}
		facts = row.Statistics
	}
	return facts, eligible, nil
}

func statisticsArgs(org string, p traceProjection, facts *statisticsFacts, eligible bool) []any {
	trace := facts.Trace
	return []any{org, p.SpaceID, p.TraceID, p.SourceRevision, p.ProjectionContext, facts.Receipt, eligible, trace.SpanCount, trace.GenerationCount, trace.ToolCount, trace.Latency, trace.ErrorCount}
}

func insertTraceStatistics(ctx context.Context, tx *sql.Tx, table string, n int, args []any) error {
	const tuple = "(?,?,?,?,?,?,?,?,?,?,?,?)"
	_, err := tx.ExecContext(ctx, "INSERT INTO "+table+" (org_id,space_id,trace_id,source_revision,projection_context,receipt,eligible,span_count,generation_count,tool_count,latency_ms,error_count) VALUES "+tuple+strings.Repeat(","+tuple, n-1), args...)
	return err
}

func appendStatisticsCalls(rows [][]any, org string, p traceProjection, facts *statisticsFacts) [][]any {
	for _, call := range facts.Calls {
		values := []any{org, p.SpaceID, p.TraceID, call.ID, call.Kind, call.StartNS, call.Model, call.Provider, call.Ambiguous}
		for _, value := range []json.RawMessage{call.Input, call.Output, call.Total, call.CacheRead, call.CacheWrite, call.Reasoning} {
			v, _ := statisticsToken(value)
			values = append(values, v)
		}
		for _, value := range []any{call.Cost.Total, call.Cost.Input, call.Cost.Output} {
			v, _ := statisticsCostValue(value)
			values = append(values, v)
		}
		values = append(values, call.Cost.Currency)
		rows = append(rows, values)
	}
	return rows
}

// The caller holds the maintenance fence and source locks for at most 25
// projections. Only CAS winners with a current envelope replace contributions.
func (s *oceanBaseStore) publishStatisticsBatch(ctx context.Context, tx *sql.Tx, org string, items []traceProjection, indices []int, capability ...bool) error {
	if len(indices) < 2 || len(capability) == 0 {
		for _, i := range indices {
			if err := s.publishStatistics(ctx, tx, org, items[i], capability...); err != nil {
				return err
			}
		}
		return nil
	}
	keys := []any{org}
	var traces []any
	type contribution struct {
		p     traceProjection
		facts *statisticsFacts
	}
	var eligibleCalls []contribution
	for _, i := range indices {
		p := items[i]
		facts, eligible, err := publicationFacts(p)
		if err != nil {
			return err
		}
		if facts == nil || !capability[0] {
			continue
		}
		keys = append(keys, p.SpaceID, p.TraceID)
		traces = append(traces, statisticsArgs(org, p, facts, eligible)...)
		if eligible {
			eligibleCalls = append(eligibleCalls, contribution{p, facts})
		}
	}
	n := (len(keys) - 1) / 2
	if n == 0 {
		return nil
	}
	where := " WHERE org_id=? AND (space_id,trace_id) IN ((?,?)" + strings.Repeat(",(?,?)", n-1) + ")"
	for _, suffix := range []string{"call_statistics", "trace_statistics"} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.readModelTable(suffix)+where, keys...); err != nil {
			return err
		}
	}
	if err := insertTraceStatistics(ctx, tx, s.readModelTable("trace_statistics"), n, traces); err != nil {
		return err
	}
	var rows [][]any
	for _, c := range eligibleCalls {
		rows = appendStatisticsCalls(rows, org, c.p, c.facts)
		if len(rows) >= maxCallStatisticsRows {
			if err := insertCallStatisticsRows(ctx, tx, s.readModelTable("call_statistics"), rows); err != nil {
				return err
			}
			rows = nil
		}
	}
	return insertCallStatisticsRows(ctx, tx, s.readModelTable("call_statistics"), rows)
}

const maxCallStatisticsRows = 256

// insertCallStatisticsRows writes call contributions inside
// the caller's transaction, in the caller's order. The maintenance fence is
// held until that transaction commits, so a Trace with many observations must
// not spend one statement round trip per row on a high-latency connection.
// Each statement stays bounded independently of the Trace size; the rows,
// their order and the all-or-nothing transaction are unchanged.
func insertCallStatisticsRows(ctx context.Context, tx *sql.Tx, table string, rows [][]any) error {
	const columns = " (org_id,space_id,trace_id,observation_id,kind,start_ns,model,provider,ambiguous,input_tokens,output_tokens,total_tokens,cache_read_input_tokens,cache_write_input_tokens,reasoning_tokens,cost_total,cost_input,cost_output,cost_currency)"
	const tuple = "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
	// A Trace with hundreds of calls must not cost one statement per 64 rows:
	// the fence is held until commit, so statement count is lock time. The
	// byte bound still splits rows that carry large values.
	const maxRows = maxCallStatisticsRows
	const maxBytes = 1 << 20
	for len(rows) > 0 {
		args := make([]any, 0, 19*min(len(rows), maxRows))
		n, size := 0, 0
		for n < len(rows) && n < maxRows {
			rowBytes := 0
			for _, arg := range rows[n] {
				switch v := arg.(type) {
				case string:
					rowBytes += len(v)
				case []byte:
					rowBytes += len(v)
				default:
					rowBytes += 16
				}
			}
			if n > 0 && size+rowBytes > maxBytes {
				break
			}
			size += rowBytes
			args = append(args, rows[n]...)
			n++
		}
		query := "INSERT INTO " + table + columns + " VALUES " + tuple + strings.Repeat(","+tuple, n-1)
		if _, e := tx.ExecContext(ctx, query, args...); e != nil {
			return e
		}
		rows = rows[n:]
	}
	return nil
}

func (s *oceanBaseStore) statisticsRelation(org string, p nativeListParams) (string, []any) {
	relation, args := s.windowCleanRelation(org, p)
	join := " JOIN " + s.readModelTable("trace_statistics") + " t ON t.org_id=p.org_id AND t.space_id=p.space_id AND t.trace_id=p.trace_id AND BINARY t.org_id=BINARY p.org_id AND BINARY t.space_id=BINARY p.space_id AND BINARY t.trace_id=BINARY p.trace_id AND t.source_revision=p.source_revision AND BINARY t.projection_context=BINARY p.projection_context AND BINARY t.receipt=BINARY p.statistics_receipt_v1 AND t.eligible=TRUE AND t.span_count=r.span_count"
	return strings.Replace(relation, " WHERE ", join+" WHERE ", 1), args
}
