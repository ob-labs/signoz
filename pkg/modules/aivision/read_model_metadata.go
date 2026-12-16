package aivision

import (
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/ingest"
)

func withoutPricingInventorySQL(row string) string {
	return "JSON_REMOVE(" + row + ",'$._pricingInventoryV1')"
}

// Retained for projection-equivalence tests. Query paths read the versioned
// STORED columns after capability validation, rather than evaluating this SQL.
func readModelRowJSONSQL(metadataOnly bool) string {
	expression := ingest.TraceProjectionMetadataExpression
	if !metadataOnly {
		expression = withoutPricingInventorySQL(ingest.TraceProjectionContentExpression)
	}
	return strings.ReplaceAll(expression, "row_json", "p.row_json")
}

func readModelStoredRowJSONSQL(metadataOnly bool) string {
	if metadataOnly {
		return "p." + ingest.TraceProjectionMetadataColumn
	}
	return "p." + ingest.TraceProjectionContentColumn
}

// Full rows already carry the original root fields. Compact reads must size
// the stored supplement in the same snapshot before fetching it.
func rootEvidenceSQL(metadataOnly bool) (size, columns string) {
	if !metadataOnly {
		return "", ""
	}
	return "+OCTET_LENGTH(p." + ingest.TraceProjectionRootColumn + ")", ",p." + ingest.TraceProjectionRootColumn
}

func projectionPageRow(document, supplement any) (map[string]any, error) {
	row, err := tracePageJSON(document)
	if err != nil || supplement == nil {
		return row, err
	}
	root, err := tracePageJSON(supplement)
	if err != nil || row == nil || len(root) != 3 {
		return nil, errors.NewInternalf(errors.CodeInternal, "invalid stored root evidence")
	}
	// JSON_OBJECT fills missing keys with null. Older publishers omit the
	// whole group. A current unfinished root has only its end set to null.
	status, hasStatus := root["root_status"]
	end, hasEnd := root["root_end_time_unix_nano"]
	marked, hasMarker := root["root_error_marked"]
	if !hasStatus || !hasEnd || !hasMarker {
		return nil, errors.NewInternalf(errors.CodeInternal, "incomplete stored root evidence")
	}
	if status == nil && end == nil && marked == nil {
		return row, nil
	}
	row["root_status"], row["root_end_time_unix_nano"], row["root_error_marked"] = status, end, marked
	if !validTraceRootEvidence(row) {
		return nil, errors.NewInternalf(errors.CodeInternal, "inconsistent stored root evidence")
	}
	return row, nil
}
