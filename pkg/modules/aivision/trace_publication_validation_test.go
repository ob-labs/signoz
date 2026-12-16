package aivision

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Run the same canonical row through the two wire envelopes. The projection
// also has a separate preview column and a typed status used for filtering.
func checkTracePublication(t *testing.T, row, preview map[string]any, status int, valid bool) {
	t.Helper()
	p, r := validProjection(), validPreparedRow()
	row["trace_id"] = p.TraceID
	row["ioPreview"] = preview
	var err error
	p.Row, err = json.Marshal(row)
	require.NoError(t, err)
	p.Preview, err = json.Marshal(preview)
	require.NoError(t, err)
	p.Status = status
	r.TraceID, r.Row = p.TraceID, p.Row
	for name, err := range map[string]error{
		"projection": validateTraceProjection(p),
		"prepared":   validateTraceListPreparedRow(r),
	} {
		if valid {
			require.NoError(t, err, name)
		} else {
			require.Error(t, err, name)
		}
	}
}

func tracePublicationFixture() (map[string]any, map[string]any) {
	row := map[string]any{
		"start_time_unix_nano": "100000000", "end_time_unix_nano": "1800000000000000001",
		"rootObservationId": "root", "status_code": 0,
	}
	preview := map[string]any{
		"version": "native-trace-preview-v1", "format": "message-content-v1",
		"rootObservationId": "root", "complete": true,
		"input": nil, "output": "Answer", "inputTruncated": false, "outputTruncated": false,
	}
	return row, preview
}

func TestTracePublicationVersions(t *testing.T) {
	row, preview := tracePublicationFixture()
	checkTracePublication(t, row, preview, 0, true)
	preview["version"] = "native-trace-preview-v2"
	preview["inputSource"], preview["outputSource"] = nil, nil
	checkTracePublication(t, row, preview, 0, true)
	preview["outputSource"] = map[string]any{"spanId": "agent", "rule": "primary_agent_output_final_assistant"}
	checkTracePublication(t, row, preview, 0, true)
	row["root_status"], row["root_error_marked"], row["root_end_time_unix_nano"] = "unset", true, nil
	checkTracePublication(t, row, preview, 0, true)
	preview["rootSelectionReason"] = "hermes_turn"
	preview["input"] = "Question"
	preview["inputSource"] = map[string]any{"spanId": "turn", "rule": "hermes_turn_input_message"}
	preview["outputSource"] = map[string]any{"spanId": "call", "rule": "hermes_turn_final_assistant"}
	checkTracePublication(t, row, preview, 0, true)
}

func TestTracePublicationRootEvidence(t *testing.T) {
	for name, code := range map[string]int{"unset": 0, "unknown": 0, "ok": 1, "error": 2} {
		t.Run(name, func(t *testing.T) {
			row, preview := tracePublicationFixture()
			row["root_status"], row["status_code"] = name, code
			row["root_error_marked"] = name == "error"
			for _, end := range []any{nil, row["start_time_unix_nano"], row["end_time_unix_nano"]} {
				row["root_end_time_unix_nano"] = end
				checkTracePublication(t, row, preview, code, true)
			}
			row["status_code"] = (code + 1) % 3
			checkTracePublication(t, row, preview, (code+1)%3, false)
		})
	}
	row, preview := tracePublicationFixture()
	row["root_status"], row["root_error_marked"], row["root_end_time_unix_nano"] = "unset", false, nil
	for _, field := range []string{"root_status", "root_error_marked", "root_end_time_unix_nano"} {
		value := row[field]
		delete(row, field)
		checkTracePublication(t, row, preview, 0, false)
		row[field] = value
	}
	for field, invalid := range map[string][]any{
		"root_status":             {"UNSET", 0, nil, "other"},
		"status_code":             {"0", nil, false},
		"root_error_marked":       {"false", 0, nil},
		"root_end_time_unix_nano": {100000001, "-1", "1.0", "99999999", "1800000000000000002", "18446744073709551616", "000000000000100000000"},
	} {
		value := row[field]
		for _, bad := range invalid {
			row[field] = bad
			checkTracePublication(t, row, preview, 0, false)
		}
		row[field] = value
	}
	row["root_end_time_unix_nano"], row["end_time_unix_nano"] = "100000001", nil
	checkTracePublication(t, row, preview, 0, false)
	row["root_status"], row["status_code"], row["root_end_time_unix_nano"] = "error", 2, nil
	checkTracePublication(t, row, preview, 2, false)
}

func TestTracePublicationRejectsInvalidProvenance(t *testing.T) {
	row, preview := tracePublicationFixture()
	preview["version"] = "native-trace-preview-v2"
	preview["inputSource"], preview["outputSource"] = nil, nil
	for _, field := range []string{"inputSource", "outputSource"} {
		delete(preview, field)
		checkTracePublication(t, row, preview, 0, false)
		preview[field] = nil
	}
	preview["inputSource"] = map[string]any{"spanId": "agent", "rule": "primary_agent_input_user_message"}
	checkTracePublication(t, row, preview, 0, false) // Missing input cannot have a source.
	preview["inputSource"] = nil
	for _, bad := range []any{
		"agent", []any{}, map[string]any{"spanId": "id"},
		map[string]any{"spanId": " ", "rule": "r"},
		map[string]any{"spanId": "id", "rule": ""},
		map[string]any{"spanId": "id", "rule": 1},
		map[string]any{"spanId": "id", "rule": "r", "payload": "extra"},
		map[string]any{"spanId": strings.Repeat("a", 256), "rule": "r"},
		map[string]any{"spanId": "id", "rule": strings.Repeat("r", 256)},
	} {
		preview["outputSource"] = bad
		checkTracePublication(t, row, preview, 0, false)
	}
	preview["outputSource"] = nil
	for field, bad := range map[string]any{
		"rootObservationId": "another", "complete": false, "version": "native-trace-preview-v3",
		"rootSelectionReason": "other", "inputTruncated": 0, "outputTruncated": nil,
		"output": strings.Repeat("答", 1025), "format": "other", "payload": "extra",
	} {
		previous, present := preview[field]
		preview[field] = bad
		checkTracePublication(t, row, preview, 0, false)
		if present {
			preview[field] = previous
		} else {
			delete(preview, field)
		}
	}
	preview["output"] = strings.Repeat("答", 1024)
	checkTracePublication(t, row, preview, 0, true)
}

func TestTracePublicationConflictingCopies(t *testing.T) {
	p := validProjection()
	row, preview := tracePublicationFixture()
	row["trace_id"] = p.TraceID
	row["root_status"], row["root_end_time_unix_nano"], row["root_error_marked"] = "unset", nil, false
	preview["version"] = "native-trace-preview-v2"
	preview["inputSource"], preview["outputSource"] = nil, nil
	var err error
	p.Row, err = json.Marshal(row)
	require.NoError(t, err)
	p.Preview, err = json.Marshal(preview)
	require.NoError(t, err)
	require.NoError(t, validateTraceProjection(p)) // No redundant copy is required.
	p.Status = 1
	require.Error(t, validateTraceProjection(p))

	p.Status = 0
	preview["outputSource"] = map[string]any{"spanId": "agent", "rule": "primary_agent_output_final_assistant"}
	row["ioPreview"] = preview
	p.Row, err = json.Marshal(row)
	require.NoError(t, err)
	require.Error(t, validateTraceProjection(p))
	p.Preview = validProjection().Preview
	require.Error(t, validateTraceProjection(p))
}
