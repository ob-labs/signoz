package aivision

import (
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The projection and prepared-list publishers share the same preview contract.
// Keep the v1 shape intact, including rows without a separate root ID.
func validTracePreview(preview map[string]any, rootID any) bool {
	version, _ := preview["version"].(string)
	if (version != "native-trace-preview-v1" && version != "native-trace-preview-v2") || preview["complete"] != true {
		return false
	}
	root, ok := preview["rootObservationId"].(string)
	if !ok || len(root) > 255 {
		return false
	}
	for _, field := range []string{"input", "output"} {
		value, exists := preview[field]
		if !exists {
			return false
		}
		if value != nil {
			text, ok := value.(string)
			if !ok || utf8.RuneCountInString(text) > 1024 {
				return false
			}
		}
		if _, ok := preview[field+"Truncated"].(bool); !ok {
			return false
		}
		if version == "native-trace-preview-v2" {
			source, present := preview[field+"Source"]
			if !present || source != nil && (value == nil || !validTracePreviewSource(source)) {
				return false
			}
		}
	}
	if version == "native-trace-preview-v1" {
		return true
	}
	if strings.TrimSpace(root) == "" || root != rootID {
		return false
	}
	if reason, present := preview["rootSelectionReason"]; present && reason != "hermes_turn" {
		return false
	}
	if format, present := preview["format"]; present && format != "message-content-v1" {
		return false
	}
	// v2 can carry bounded provenance, never an extra payload alongside it.
	for key := range preview {
		switch key {
		case "version", "complete", "format", "rootObservationId", "rootSelectionReason",
			"input", "inputTruncated", "inputSource", "output", "outputTruncated", "outputSource":
		default:
			return false
		}
	}
	return true
}

func validTracePreviewSource(value any) bool {
	source, ok := value.(map[string]any)
	if !ok || len(source) != 2 {
		return false
	}
	for _, key := range []string{"spanId", "rule"} {
		s, ok := source[key].(string)
		if !ok || len(s) > 255 || strings.TrimSpace(s) == "" {
			return false
		}
	}
	return true
}

var traceRootStatusCodes = map[string]json.Number{
	"unset": "0", "unknown": "0", "ok": "1", "error": "2",
}

// An absent group is a legacy summary, while an explicit null end is a
// current summary without evidence of completion. Error-level observations
// may set the marker independently of the root's reported OTel status.
func validTraceRootEvidence(row map[string]any) bool {
	_, hasStatus := row["root_status"]
	rootEnd, hasEnd := row["root_end_time_unix_nano"]
	_, hasMarker := row["root_error_marked"]
	if !hasStatus && !hasEnd && !hasMarker {
		return true
	}
	status, _ := row["root_status"].(string)
	code, known := traceRootStatusCodes[status]
	marked, ok := row["root_error_marked"].(bool)
	if !known || !hasEnd || !ok || row["status_code"] != code || status == "error" && !marked {
		return false
	}
	if rootEnd == nil {
		return true
	}
	start, startOK := tracePublicationTime(row["start_time_unix_nano"])
	end, endOK := tracePublicationTime(row["end_time_unix_nano"])
	root, rootOK := tracePublicationTime(rootEnd)
	return startOK && endOK && rootOK && start <= root && root <= end
}

func tracePublicationTime(value any) (uint64, bool) {
	digits, ok := value.(string)
	if !ok || len(digits) > 20 {
		return 0, false
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	return n, err == nil
}
